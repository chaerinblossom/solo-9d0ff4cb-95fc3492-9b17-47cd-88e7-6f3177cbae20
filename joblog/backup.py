"""Consistent backup, verification, same-number repair and restore.

Guarantees implemented here
---------------------------
Consistent snapshot
    A backup runs SQLite's online-backup API against a connection holding an
    open read transaction.  That read transaction pins exactly one committed
    state of the WAL database, so concurrent appends either happen entirely
    before it (and are included) or entirely after it (and are not).

Two independent, verified copies
    A new backup publishes the same database file and manifest into two
    independent directories (the primary ``backups/<id>`` tree and a sibling
    replica tree).  Each copy is fully verified from disk -- manifest digests,
    the database digest recorded in the database row, and SQLite
    ``integrity_check`` -- before either directory is renamed into place and
    the row is flipped to ``ready``.  Legacy single-copy backups (``replica_root
    IS NULL``) keep working exactly as before.

Same-number repair
    ``POST /backups/{id}/repair`` can rebuild a missing or corrupt copy from
    the other one.  The donor copy must pass the manifest digests, the digest
    stored in the database row and a SQLite integrity check; the rebuilt copy
    is verified the same way before it is swapped in.  The backup id never
    changes, so downloads and restores keep using the original number.  If both
    copies are bad (or this is a legacy single-copy backup), repair is refused.

Publish / repair interruption and restart safety
    All in-flight work happens in private staging directories; only fully
    verified directories are renamed into place.  While a repair runs the row
    is in state ``repairing``, which makes every API read path return
    not-found, so a half-written file can never be verified, downloaded or
    restored.  Startup ``recover_incomplete()`` removes staging leftovers,
    fails interrupted publishes, and converges interrupted repairs: any still
    healthy copy re-materialises the damaged one, otherwise the backup is
    permanently failed.

Immutability of published backups
    Published files are chmod-ed read-only and are never touched by later
    appends; later source writes cannot change them.  Repair writes new files
    in a staging directory and only swaps the damaged copy after verification.

Verified restore to an independent target
    Restore re-verifies manifest + file hashes + integrity before touching the
    target, materialises a fresh copy in a temporary directory, verifies the
    copy again, and only then swaps it into place.  The previous target is
    moved aside first and restored on failure, so a corrupt backup or a
    restore error leaves the existing target byte-identical.  The source
    database is never opened for writing during restore and remains writable.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import sqlite3
import threading
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from .db import Database

BACKUP_ID_RE = re.compile(r"^bkp-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{12}$")
STAGING_PREFIX = ".staging-"
MANIFEST_NAME = "manifest.json"
DB_NAME = "joblogs.db"
FILE_SUFFIXES = ("-wal", "-shm", "-journal")

# Logical copy labels used in results and logs.
PRIMARY = "primary"
REPLICA = "replica"


class BackupError(Exception):
    """Base class for expected backup/restore failures."""


class BackupNotFound(BackupError):
    pass


class BackupVerificationError(BackupError):
    pass


class RepairError(BackupError):
    """Same-number repair could not be performed (both copies bad, etc.)."""


class RestoreError(BackupError):
    pass


class TargetExistsError(RestoreError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_dir(path: Path) -> None:
    """Best-effort durability for renames inside *path*."""
    try:
        fd = os.open(path.as_posix(), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _remove_sidecars(db_path: Path) -> None:
    for suffix in FILE_SUFFIXES:
        try:
            db_path.with_name(db_path.name + suffix).unlink()
        except FileNotFoundError:
            pass


def integrity_check(db_path: Path) -> str:
    """Run SQLite's integrity check on a static database file."""
    uri = f"file:{db_path.as_posix()}?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as conn:
        row = conn.execute("PRAGMA integrity_check").fetchone()
    return str(row[0]) if row else "unknown"


def _read_manifest(backup_dir: Path) -> dict[str, Any]:
    manifest_path = backup_dir / MANIFEST_NAME
    try:
        raw = manifest_path.read_bytes()
    except FileNotFoundError as exc:
        raise BackupVerificationError("manifest.json missing") from exc
    try:
        manifest = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackupVerificationError("manifest.json is not valid JSON") from exc
    if not isinstance(manifest, dict):
        raise BackupVerificationError("manifest.json is not an object")
    return manifest


def verify_backup(backup_dir: Path) -> dict[str, Any]:
    """Verify a backup directory: file hashes, manifest, SQLite integrity."""
    manifest = _read_manifest(backup_dir)
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise BackupVerificationError("manifest has no file entries")
    seen_db = False
    for entry in files:
        if not isinstance(entry, dict):
            raise BackupVerificationError("manifest file entry malformed")
        name = entry.get("name")
        expected = entry.get("sha256")
        if (
            not isinstance(name, str)
            or "/" in name
            or "\\" in name
            or name in ("", ".", "..")
            or not isinstance(expected, str)
            or not re.fullmatch(r"[0-9a-f]{64}", expected)
        ):
            raise BackupVerificationError("manifest contains an invalid file entry")
        path = backup_dir / name
        if not path.is_file():
            raise BackupVerificationError(f"{name} missing")
        if sha256_file(path) != expected:
            raise BackupVerificationError(f"{name} checksum does not match manifest")
        if name == DB_NAME:
            seen_db = True
            result = integrity_check(path)
            if result != "ok":
                raise BackupVerificationError(
                    f"database integrity check failed: {result}"
                )
    if not seen_db:
        raise BackupVerificationError(f"manifest has no entry for {DB_NAME}")
    return manifest


@dataclass
class BackupResult:
    id: str
    status: str
    created_at: str
    completed_at: str
    sha256: dict[str, str]
    manifest_sha256: str
    snapshot_row_count: int
    snapshot_max_id: int | None


@dataclass
class RepairResult:
    id: str
    status: str
    copies: dict[str, str]
    repaired: list[str] = field(default_factory=list)
    db_sha256: str = ""
    manifest_sha256: str = ""


@dataclass
class RestoreResult:
    backup_id: str
    target_path: str
    verified_files: list[str]
    row_count: int
    max_id: int | None


class BackupManager:
    def __init__(
        self,
        database: Database,
        backups_root: Path,
        replica_root: Path | None = None,
    ):
        self.database = database
        self.root = Path(backups_root)
        self.staging = self.root / ".staging"
        # A second, independent directory tree holding the second verified
        # copy.  Defaults to a sibling of the primary tree so both copies sit
        # in different directories under the data volume.
        self.replica_root = (
            Path(replica_root)
            if replica_root is not None
            else self.root.parent / "backup-replicas"
        )
        self.replica_staging = self.replica_root / ".staging"
        # Serialises publish/repair/restore in this process so a repair can
        # never run against a file being read or replaced.
        self._lock = threading.RLock()

    def ensure_dirs(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.staging.mkdir(parents=True, exist_ok=True)
        self.replica_root.mkdir(parents=True, exist_ok=True)
        self.replica_staging.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------ paths
    def _copy_dir(self, backup_id: str, label: str) -> Path:
        if label == PRIMARY:
            return self.root / backup_id
        if label == REPLICA:
            return self.replica_root / backup_id
        raise BackupError(f"unknown copy label: {label!r}")

    def _staging_dir(self, backup_id: str, label: str) -> Path:
        base = self.staging if label == PRIMARY else self.replica_staging
        return base / f"{STAGING_PREFIX}{backup_id}"

    def _new_id(self) -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return f"bkp-{stamp}-{secrets.token_hex(6)}"

    def _row(self, backup_id: str) -> sqlite3.Row | None:
        if not BACKUP_ID_RE.match(backup_id):
            return None
        with self.database.reader() as conn:
            return conn.execute(
                "SELECT * FROM backups WHERE id = ?", (backup_id,)
            ).fetchone()

    def _has_replica(self, row: sqlite3.Row) -> bool:
        """True for the new dual-copy format; legacy rows have no replica."""
        value = row["replica_root"] if "replica_root" in row.keys() else None
        return value is not None and str(value) != ""

    @staticmethod
    def _make_readonly(directory: Path) -> None:
        for path in directory.iterdir():
            try:
                path.chmod(0o444)
            except OSError:
                pass

    @staticmethod
    def _make_writable(directory: Path) -> None:
        for path in directory.iterdir():
            try:
                path.chmod(0o644)
            except OSError:
                pass

    # --------------------------------------------------------------- recovery
    def recover_incomplete(self) -> dict[str, int]:
        """Re-converge every backup after a restart, before requests are served.

        * Staging leftovers of interrupted publishes/repairs are deleted.
        * Interrupted publishes (non-ready, non-repairing rows) fail hard.
        * Interrupted repairs (``repairing`` rows) are finished when one copy
          is still healthy, otherwise the backup is permanently failed.
        * Ready dual-copy backups missing/damaging a copy are transparently
          re-materialised from the other one; only when no healthy copy
          remains is the backup demoted to ``failed``.
        * Legacy single-copy backups follow the original behaviour.

        Intentionally not safe to run concurrently with an in-flight backup in
        the same process.
        """
        stats = {
            "staging_removed": 0,
            "failed_marked": 0,
            "ready_missing": 0,
            "repaired": 0,
        }
        self.ensure_dirs()
        stats["staging_removed"] += self._purge_staging(self.staging)
        stats["staging_removed"] += self._purge_staging(self.replica_staging)

        with self.database.reader() as conn:
            rows = conn.execute("SELECT * FROM backups").fetchall()

        for row in rows:
            backup_id = row["id"]
            if row["status"] == "ready":
                stats.update(self._recover_ready(row))
            elif row["status"] == "repairing":
                stats.update(self._recover_repairing(row))
            else:
                self._fail_interrupted_publish(backup_id)
                stats["failed_marked"] += 1
        return stats

    @staticmethod
    def _purge_staging(staging_dir: Path) -> int:
        removed = 0
        for entry in staging_dir.iterdir():
            if entry.is_dir() and entry.name.startswith(STAGING_PREFIX):
                shutil.rmtree(entry, ignore_errors=True)
                removed += 1
            elif entry.name.startswith(STAGING_PREFIX):
                entry.unlink(missing_ok=True)
                removed += 1
        return removed

    def _fail_interrupted_publish(self, backup_id: str) -> None:
        shutil.rmtree(self.root / backup_id, ignore_errors=True)
        shutil.rmtree(self.replica_root / backup_id, ignore_errors=True)
        with self.database.writer() as conn:
            conn.execute(
                "UPDATE backups SET status='failed',"
                " failure_reason=COALESCE(failure_reason,'interrupted'),"
                " completed_at=COALESCE(completed_at, ?)"
                " WHERE id = ? AND status NOT IN ('ready','repairing')",
                (utc_now(), backup_id),
            )

    def _demote_ready(self, row: sqlite3.Row, reason: str) -> dict[str, int]:
        backup_id = row["id"]
        shutil.rmtree(self.root / backup_id, ignore_errors=True)
        shutil.rmtree(self.replica_root / backup_id, ignore_errors=True)
        with self.database.writer() as conn:
            conn.execute(
                "UPDATE backups SET status='failed', failure_reason=?,"
                " completed_at=COALESCE(completed_at, ?)"
                " WHERE id = ? AND status = 'ready'",
                (reason, utc_now(), backup_id),
            )
        return {"ready_missing": 1}

    def _recover_ready(self, row: sqlite3.Row) -> dict[str, int]:
        backup_id = row["id"]
        if not self._has_replica(row):
            # Legacy single-copy backup: only the original existence check.
            primary = self.root / backup_id
            if not (primary / MANIFEST_NAME).is_file() or not (
                primary / DB_NAME
            ).is_file():
                return self._demote_ready(row, "published files missing")
            return {}

        if self._copy_healthy(PRIMARY, backup_id, row) and self._copy_healthy(
            REPLICA, backup_id, row
        ):
            return {}
        try:
            repaired = self._converge(row)
        except BackupError as exc:
            return self._demote_ready(
                row, f"published copies unusable at startup: {exc}"
            )
        return {"repaired": len(repaired)} if repaired else {}

    def _recover_repairing(self, row: sqlite3.Row) -> dict[str, int]:
        backup_id = row["id"]
        try:
            repaired = self._converge(row)
        except BackupError as exc:
            with self.database.writer() as conn:
                conn.execute(
                    "UPDATE backups SET status='failed',"
                    " failure_reason=?,"
                    " completed_at=COALESCE(completed_at, ?)"
                    " WHERE id = ? AND status = 'repairing'",
                    (f"repair interrupted, no healthy copy remains: {exc}",
                     utc_now(), backup_id),
                )
            return {"failed_marked": 1}
        with self.database.writer() as conn:
            cur = conn.execute(
                "UPDATE backups SET status='ready', failure_reason=NULL,"
                " completed_at=COALESCE(completed_at, ?)"
                " WHERE id = ? AND status = 'repairing'",
                (utc_now(), backup_id),
            )
            if cur.rowcount != 1:
                return {}
        return {"repaired": len(repaired)} if repaired else {}

    # --------------------------------------------------------------- creation
    def create(
        self,
        *,
        sleep_seconds: float = 0.0,
        after_freeze: Callable[[], None] | None = None,
        before_publish: Callable[[str], None] | None = None,
    ) -> BackupResult:
        """Take a consistent snapshot and publish two verified copies.

        ``after_freeze`` is an internal test hook invoked once the source read
        transaction has been established, i.e. at the moment the snapshot is
        fixed.  ``before_publish`` is invoked with each copy label
        (``"primary"`` then ``"replica"``) immediately before that copy's
        staging directory is renamed into place, to simulate a crash mid
        publish.  Neither hook affects the produced backup when it succeeds.
        """
        backup_id = self._new_id()
        primary_staging = self._staging_dir(backup_id, PRIMARY)
        replica_staging = self._staging_dir(backup_id, REPLICA)
        created_at = utc_now()
        self.ensure_dirs()

        # Serialise against repair/restore in this process.
        with self._lock:
            return self._create_locked(
                backup_id,
                primary_staging,
                replica_staging,
                created_at,
                sleep_seconds=sleep_seconds,
                after_freeze=after_freeze,
                before_publish=before_publish,
            )

    def _create_locked(
        self,
        backup_id: str,
        primary_staging: Path,
        replica_staging: Path,
        created_at: str,
        *,
        sleep_seconds: float,
        after_freeze: Callable[[], None] | None,
        before_publish: Callable[[str], None] | None,
    ) -> BackupResult:
        # Reserve the row before work starts so an interruption leaves a
        # durable trace which startup recovery turns into a hard "failed".
        with self.database.writer() as conn:
            conn.execute(
                "INSERT INTO backups"
                " (id, status, root, replica_root, db_file, db_sha256,"
                "  manifest_sha256, created_at)"
                " VALUES (?, 'staging', ?, NULL, ?, '', '', ?)",
                (backup_id, primary_staging.as_posix(), DB_NAME, created_at),
            )

        try:
            primary_staging.mkdir(parents=True, exist_ok=False)
            snapshot_count, snapshot_max_id = self._copy_snapshot(
                primary_staging / DB_NAME,
                sleep_seconds=sleep_seconds,
                after_freeze=after_freeze,
            )
            self._finalize_snapshot_db(primary_staging / DB_NAME)

            # Cross-check that the copy is exactly the committed state that
            # was frozen before the copy started.
            with closing(
                sqlite3.connect(primary_staging / DB_NAME, timeout=10)
            ) as conn:
                copied_count, copied_max = conn.execute(
                    "SELECT COUNT(*), MAX(id) FROM job_logs"
                ).fetchone()
            if int(copied_count) != snapshot_count or copied_max != snapshot_max_id:
                raise BackupVerificationError(
                    "snapshot copy does not match the frozen committed state"
                )

            result = integrity_check(primary_staging / DB_NAME)
            if result != "ok":
                raise BackupVerificationError(
                    f"snapshot integrity check failed: {result}"
                )

            db_sha = sha256_file(primary_staging / DB_NAME)
            manifest = {
                "format": "joblog-backup/1",
                "backup_id": backup_id,
                "created_at": created_at,
                "database": DB_NAME,
                "snapshot": {
                    "journal_mode": "delete",
                    "integrity_check": "ok",
                    "row_count": snapshot_count,
                    "max_id": snapshot_max_id,
                },
                "files": [
                    {
                        "name": DB_NAME,
                        "sha256": db_sha,
                        "size": (primary_staging / DB_NAME).stat().st_size,
                    }
                ],
            }
            manifest_path = primary_staging / MANIFEST_NAME
            manifest_path.write_text(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            manifest_sha = sha256_file(manifest_path)

            # Verify exactly what will be published, reading it back from disk.
            verify_backup(primary_staging)

            # Build the second, independent copy from the verified primary and
            # verify the replica on its own before anything is published.
            self._materialise_replica(
                backup_id, primary_staging, replica_staging, db_sha, manifest_sha
            )
            verify_backup(replica_staging)

            completed_at = utc_now()
            primary_final = self._copy_dir(backup_id, PRIMARY)
            replica_final = self._copy_dir(backup_id, REPLICA)
            if primary_final.exists() or replica_final.exists():
                raise BackupError(f"backup directory already exists: {backup_id}")

            # Each rename is atomic; a crash between them leaves at most one
            # final directory plus staging leftovers, which startup recovery
            # treats as an interrupted publish (the row never reached ready).
            if before_publish is not None:
                before_publish(PRIMARY)
            os.replace(primary_staging, primary_final)
            _fsync_dir(self.root)
            self._make_readonly(primary_final)

            if before_publish is not None:
                before_publish(REPLICA)
            os.replace(replica_staging, replica_final)
            _fsync_dir(self.replica_root)
            self._make_readonly(replica_final)

            with self.database.writer() as conn:
                cur = conn.execute(
                    "UPDATE backups SET status='ready', root=?, replica_root=?,"
                    " snapshot_count=?, snapshot_max_id=?, db_file=?,"
                    " db_sha256=?, manifest_sha256=?, completed_at=?,"
                    " failure_reason=NULL"
                    " WHERE id=? AND status='staging'",
                    (
                        primary_final.as_posix(),
                        replica_final.as_posix(),
                        snapshot_count,
                        snapshot_max_id,
                        DB_NAME,
                        db_sha,
                        manifest_sha,
                        completed_at,
                        backup_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise BackupError(
                        "backup row was not in staging state at publish time"
                    )
        except BaseException as exc:
            shutil.rmtree(primary_staging, ignore_errors=True)
            shutil.rmtree(replica_staging, ignore_errors=True)
            shutil.rmtree(self.root / backup_id, ignore_errors=True)
            shutil.rmtree(self.replica_root / backup_id, ignore_errors=True)
            reason = f"{type(exc).__name__}: {exc}"[:500]
            try:
                with self.database.writer() as conn:
                    conn.execute(
                        "UPDATE backups SET status='failed', failure_reason=?,"
                        " completed_at=COALESCE(completed_at, ?)"
                        " WHERE id = ? AND status NOT IN ('ready','repairing')",
                        (reason, utc_now(), backup_id),
                    )
            except Exception:
                pass
            raise

        return BackupResult(
            id=backup_id,
            status="ready",
            created_at=created_at,
            completed_at=completed_at,
            sha256={DB_NAME: db_sha},
            manifest_sha256=manifest_sha,
            snapshot_row_count=snapshot_count,
            snapshot_max_id=snapshot_max_id,
        )

    def _materialise_replica(
        self,
        backup_id: str,
        verified_primary: Path,
        replica_staging: Path,
        db_sha: str,
        manifest_sha: str,
    ) -> None:
        replica_staging.mkdir(parents=True, exist_ok=False)
        for name in (DB_NAME, MANIFEST_NAME):
            shutil.copyfile(verified_primary / name, replica_staging / name)
        if sha256_file(replica_staging / DB_NAME) != db_sha:
            raise BackupVerificationError(
                "replica database checksum does not match the verified primary"
            )
        if sha256_file(replica_staging / MANIFEST_NAME) != manifest_sha:
            raise BackupVerificationError(
                "replica manifest checksum does not match the verified primary"
            )

    def _copy_snapshot(
        self,
        dest_path: Path,
        *,
        sleep_seconds: float = 0.0,
        after_freeze: Callable[[], None] | None = None,
    ) -> tuple[int, int | None]:
        source = self.database.connect_readonly_snapshot()
        dest: sqlite3.Connection | None = None
        try:
            dest = sqlite3.connect(
                dest_path.as_posix(), isolation_level=None, timeout=10
            )
            # A standalone .db file must not depend on a -wal sidecar.
            dest.execute("PRAGMA journal_mode=DELETE")
            source.execute("BEGIN")
            # This SELECT starts the read transaction: the snapshot is fixed
            # here.  Every later commit on the source is invisible to it.
            row = source.execute(
                "SELECT COUNT(*), MAX(id) FROM job_logs"
            ).fetchone()
            snapshot_count = int(row[0])
            snapshot_max_id = row[1]
            if after_freeze is not None:
                after_freeze()
            source.backup(dest, pages=256, sleep=sleep_seconds)
            source.execute("ROLLBACK")
        except BaseException:
            if source.in_transaction:
                source.execute("ROLLBACK")
            raise
        finally:
            if dest is not None:
                dest.close()
            source.close()
        return snapshot_count, snapshot_max_id

    @staticmethod
    def _finalize_snapshot_db(db_path: Path) -> None:
        with closing(
            sqlite3.connect(db_path.as_posix(), isolation_level=None, timeout=10)
        ) as conn:
            conn.execute("PRAGMA journal_mode=DELETE")
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        _remove_sidecars(db_path)

    # ---------------------------------------------------------------- repair
    def _copy_healthy(
        self, label: str, backup_id: str, row: sqlite3.Row
    ) -> bool:
        """Full health check of one copy against manifest, row and SQLite."""
        backup_dir = self._copy_dir(backup_id, label)
        try:
            if not (backup_dir / MANIFEST_NAME).is_file() or not (
                backup_dir / DB_NAME
            ).is_file():
                return False
            manifest = verify_backup(backup_dir)
            if manifest.get("backup_id") != backup_id:
                return False
            if sha256_file(backup_dir / DB_NAME) != row["db_sha256"]:
                return False
            if sha256_file(backup_dir / MANIFEST_NAME) != row["manifest_sha256"]:
                return False
        except (OSError, sqlite3.Error, BackupVerificationError):
            return False
        return True

    def _rebuild_copy(
        self,
        label: str,
        donor_dir: Path,
        backup_id: str,
        row: sqlite3.Row,
        *,
        before_swap: Callable[[str], None] | None = None,
    ) -> None:
        """Re-materialise one copy from a verified donor directory.

        Everything happens in a private staging directory; the damaged
        directory is replaced by a single atomic rename only after the new
        copy passes manifest, row-digest and SQLite integrity verification.
        """
        staging_dir = self._staging_dir(backup_id, label)
        final_dir = self._copy_dir(backup_id, label)
        shutil.rmtree(staging_dir, ignore_errors=True)
        try:
            staging_dir.mkdir(parents=True, exist_ok=False)
            for name in (DB_NAME, MANIFEST_NAME):
                shutil.copyfile(donor_dir / name, staging_dir / name)

            verify_backup(staging_dir)
            if sha256_file(staging_dir / DB_NAME) != row["db_sha256"]:
                raise BackupVerificationError(
                    f"rebuilt {label} database hash differs from the recorded hash"
                )
            if sha256_file(staging_dir / MANIFEST_NAME) != row["manifest_sha256"]:
                raise BackupVerificationError(
                    f"rebuilt {label} manifest hash differs from the recorded hash"
                )

            # The damaged directory may contain read-only files; make it
            # removable before the swap.  Its contents are never read as a
            # backup while the row is in 'repairing'.
            if final_dir.exists():
                self._make_writable(final_dir)
            if before_swap is not None:
                before_swap(label)
            if final_dir.exists():
                shutil.rmtree(final_dir)
            os.replace(staging_dir, final_dir)
            _fsync_dir(final_dir.parent)
            self._make_readonly(final_dir)
        except BaseException:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

    def _converge(
        self,
        row: sqlite3.Row,
        *,
        before_swap: Callable[[str], None] | None = None,
    ) -> list[str]:
        """Make every copy of *row* healthy using whichever copy is good.

        Raises ``RepairError`` when no copy passes verification.
        """
        backup_id = row["id"]
        healthy = {
            label: self._copy_healthy(label, backup_id, row)
            for label in (PRIMARY, REPLICA)
        }
        if not any(healthy.values()):
            raise RepairError(
                "both backup copies are missing or corrupt; repair refused"
            )
        repaired: list[str] = []
        for label in (PRIMARY, REPLICA):
            if healthy[label]:
                continue
            donor_label = REPLICA if label == PRIMARY else PRIMARY
            donor_dir = self._copy_dir(backup_id, donor_label)
            # Re-verify the donor immediately before trusting it.
            if not self._copy_healthy(donor_label, backup_id, row):
                raise RepairError(
                    f"donor copy {donor_label} failed re-verification; "
                    "repair refused"
                )
            self._rebuild_copy(
                label, donor_dir, backup_id, row, before_swap=before_swap
            )
            if not self._copy_healthy(label, backup_id, row):
                raise RepairError(
                    f"rebuilt {label} copy failed post-repair verification"
                )
            repaired.append(label)
        return repaired

    def repair(
        self,
        backup_id: str,
        *,
        before_swap: Callable[[str], None] | None = None,
    ) -> RepairResult:
        """Same-number repair of a damaged dual-copy backup.

        The backup id (and therefore its download/restore URLs) never changes.
        Refused for legacy single-copy backups and when both copies are bad.
        """
        with self._lock:
            row = self._row(backup_id)
            if row is None or row["status"] != "ready":
                raise BackupNotFound(f"backup {backup_id!r} not found")
            if not self._has_replica(row):
                raise RepairError(
                    "legacy single-copy backup has no second copy; "
                    "repair is not possible"
                )

            healthy = {
                label: self._copy_healthy(label, backup_id, row)
                for label in (PRIMARY, REPLICA)
            }
            if all(healthy.values()):
                return RepairResult(
                    id=backup_id,
                    status="ready",
                    copies=dict(healthy),
                    repaired=[],
                    db_sha256=row["db_sha256"],
                    manifest_sha256=row["manifest_sha256"],
                )

            # Flip to 'repairing' first: every read path now refuses the
            # backup, so no half-written file can be verified, downloaded or
            # restored while the repair runs.
            with self.database.writer() as conn:
                cur = conn.execute(
                    "UPDATE backups SET status='repairing', failure_reason=?"
                    " WHERE id=? AND status='ready'",
                    (f"repair started at {utc_now()}", backup_id),
                )
                if cur.rowcount != 1:
                    raise BackupError(
                        "backup row was not in ready state at repair time"
                    )

            try:
                row = self._row(backup_id)
                assert row is not None
                try:
                    repaired = self._converge(row, before_swap=before_swap)
                except RepairError:
                    # Both copies unusable: refuse the repair and leave the
                    # original backup in its prior (ready) state on disk.
                    with self.database.writer() as conn:
                        conn.execute(
                            "UPDATE backups SET status='ready', failure_reason=?"
                            " WHERE id=? AND status='repairing'",
                            (
                                "repair refused: no healthy copy available",
                                backup_id,
                            ),
                        )
                    raise
                with self.database.writer() as conn:
                    conn.execute(
                        "UPDATE backups SET status='ready', failure_reason=NULL,"
                        " completed_at=COALESCE(completed_at, ?)"
                        " WHERE id=? AND status='repairing'",
                        (utc_now(), backup_id),
                    )
            except BaseException:
                # Any other interruption leaves the row in 'repairing' so
                # startup recovery finishes or fails the repair deterministically.
                raise

            final_row = self._row(backup_id)
            assert final_row is not None
            return RepairResult(
                id=backup_id,
                status="ready",
                copies={
                    PRIMARY: "healthy",
                    REPLICA: "healthy",
                },
                repaired=repaired,
                db_sha256=final_row["db_sha256"],
                manifest_sha256=final_row["manifest_sha256"],
            )

    # ---------------------------------------------------------------- reading
    def get(self, backup_id: str) -> dict[str, Any]:
        return self._public_view(backup_id)

    def list_ready(self, *, limit: int = 100, offset: int = 0) -> list[dict[str, Any]]:
        with self.database.reader() as conn:
            rows = conn.execute(
                "SELECT id FROM backups WHERE status='ready'"
                " ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        out = []
        for row in rows:
            try:
                out.append(self._public_view(row["id"]))
            except BackupNotFound:
                continue
        return out

    def _public_view(self, backup_id: str) -> dict[str, Any]:
        row = self._row(backup_id)
        if row is None or row["status"] != "ready":
            raise BackupNotFound(f"backup {backup_id!r} not found")
        backup_dir = self.root / backup_id
        if not (backup_dir / MANIFEST_NAME).is_file():
            raise BackupNotFound(f"backup {backup_id!r} not found")
        return {
            "id": row["id"],
            "status": row["status"],
            "created_at": row["created_at"],
            "completed_at": row["completed_at"],
            "sha256": {DB_NAME: row["db_sha256"]},
            "manifest_sha256": row["manifest_sha256"],
            "snapshot_row_count": row["snapshot_count"],
            "snapshot_max_id": row["snapshot_max_id"],
            "download_url": f"/backups/{row['id']}/download",
            "copies": self._copy_states(row),
        }

    def _copy_states(self, row: sqlite3.Row) -> dict[str, str]:
        backup_id = row["id"]
        if not self._has_replica(row):
            return {PRIMARY: "single"}
        return {
            label: (
                "healthy"
                if self._copy_healthy(label, backup_id, row)
                else "corrupt"
            )
            for label in (PRIMARY, REPLICA)
        }

    def _verified_ready_row(self, backup_id: str) -> sqlite3.Row:
        # A row in 'repairing' (or any non-ready state) is invisible: callers
        # never get to read a half-repaired file.
        row = self._row(backup_id)
        if row is None or row["status"] != "ready":
            raise BackupNotFound(f"backup {backup_id!r} not found")
        primary_dir = self.root / backup_id
        if not (primary_dir / MANIFEST_NAME).is_file():
            raise BackupNotFound(f"backup {backup_id!r} not found")
        manifest = verify_backup(primary_dir)
        if manifest.get("backup_id") != backup_id:
            raise BackupVerificationError("manifest backup_id mismatch")
        db_path = primary_dir / DB_NAME
        if sha256_file(db_path) != row["db_sha256"]:
            raise BackupVerificationError(
                "database hash no longer matches recorded hash"
            )
        if sha256_file(primary_dir / MANIFEST_NAME) != row["manifest_sha256"]:
            raise BackupVerificationError(
                "manifest hash no longer matches recorded hash"
            )
        return row

    def verify(self, backup_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._verified_ready_row(backup_id)
            copies = self._copy_states(row)
        return {
            "id": backup_id,
            "verified": True,
            "integrity_check": "ok",
            "sha256": row["db_sha256"],
            "manifest_sha256": row["manifest_sha256"],
            "snapshot_row_count": row["snapshot_count"],
            "snapshot_max_id": row["snapshot_max_id"],
            "copies": copies,
        }

    def backup_file(self, backup_id: str) -> Path:
        """Return the database path of a verified, published backup."""
        with self._lock:
            self._verified_ready_row(backup_id)
            return self.root / backup_id / DB_NAME

    # -------------------------------------------------------------- restoring
    def restore(
        self, backup_id: str, target_path: Path, *, overwrite: bool = False
    ) -> RestoreResult:
        """Restore a published backup into an independent target database."""
        target_path = Path(target_path)
        if not target_path.is_absolute():
            raise RestoreError("target path must be absolute")
        if target_path.exists() and target_path.is_dir():
            raise RestoreError("target path is an existing directory")
        if target_path.exists() and not overwrite:
            raise TargetExistsError(f"target already exists: {target_path}")

        with self._lock:
            row = self._verified_ready_row(backup_id)
            db_path = self.root / backup_id / DB_NAME

            target_path.parent.mkdir(parents=True, exist_ok=True)
            work_dir = target_path.parent / (
                f".restore-{backup_id}-{secrets.token_hex(8)}"
            )
            work_dir.mkdir(parents=True, exist_ok=False)
            new_db = work_dir / "restored.db"
            moved_aside: list[tuple[Path, Path]] = []

            try:
                shutil.copyfile(db_path, new_db)
                if sha256_file(new_db) != row["db_sha256"]:
                    raise RestoreError("copied database hash mismatch")
                integrity = integrity_check(new_db)
                if integrity != "ok":
                    raise RestoreError(
                        f"restored database integrity check failed: {integrity}"
                    )

                # Normalise to a standalone rollback-journal database.
                with closing(
                    sqlite3.connect(
                        new_db.as_posix(), isolation_level=None, timeout=10
                    )
                ) as conn:
                    conn.execute("PRAGMA journal_mode=DELETE")
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                _remove_sidecars(new_db)

                # Final verification of the exact file that will become the target.
                if sha256_file(new_db) != row["db_sha256"]:
                    raise RestoreError("prepared database hash mismatch")

                # Move an existing target (and any sidecars) aside first so that a
                # failure after this point can restore the original exactly.
                targets = [target_path] + [
                    target_path.with_name(target_path.name + suffix)
                    for suffix in FILE_SUFFIXES
                ]
                for existing in targets:
                    if existing.exists():
                        aside = work_dir / f"old-{existing.name}"
                        os.replace(existing, aside)
                        moved_aside.append((aside, existing))

                os.replace(new_db, target_path)
                _fsync_dir(target_path.parent)

                # The old copy is no longer needed once the swap succeeded.
                for aside, _ in moved_aside:
                    try:
                        aside.unlink(missing_ok=True)
                    except OSError:
                        pass
                moved_aside = []
                _remove_sidecars(target_path)
                _fsync_dir(target_path.parent)
            except BaseException:
                # Put the previous target back, bit for bit.
                if target_path.exists() and moved_aside:
                    try:
                        target_path.unlink()
                    except OSError:
                        pass
                restored_old = True
                for aside, original in moved_aside:
                    try:
                        os.replace(aside, original)
                    except OSError:
                        restored_old = False
                if restored_old:
                    _fsync_dir(target_path.parent)
                shutil.rmtree(work_dir, ignore_errors=True)
                raise
            else:
                shutil.rmtree(work_dir, ignore_errors=True)

        with closing(
            sqlite3.connect(f"file:{target_path.as_posix()}?mode=ro", uri=True)
        ) as conn:
            count, max_id = conn.execute(
                "SELECT COUNT(*), MAX(id) FROM job_logs"
            ).fetchone()
        return RestoreResult(
            backup_id=backup_id,
            target_path=target_path.as_posix(),
            verified_files=[DB_NAME, MANIFEST_NAME],
            row_count=int(count),
            max_id=max_id,
        )
