import hashlib
import shutil
import sqlite3
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from joblog.main import create_app


@pytest.fixture()
def env(tmp_path: Path):
    app = create_app(data_dir=tmp_path)
    client = TestClient(app)
    with client:
        yield {
            "app": app,
            "client": client,
            "root": tmp_path,
            "db": app.state.database,
            "manager": app.state.manager,
            "restores": app.state.restore_dir,
        }


def append(client: TestClient, job_id: str, message: str) -> dict:
    response = client.post("/logs", json={"job_id": job_id, "message": message})
    assert response.status_code == 201, response.text
    return response.json()


def make_backup(client: TestClient) -> dict:
    response = client.post("/backups")
    assert response.status_code == 201, response.text
    return response.json()


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_append_and_query(env):
    client = env["client"]
    first = append(client, "job-a", "first")
    second = append(client, "job-b", "second")
    assert second["id"] > first["id"]

    page = client.get("/logs", params={"job_id": "job-a"}).json()
    assert [item["message"] for item in page["items"]] == ["first"]

    after = client.get("/logs", params={"after_id": second["id"]}).json()
    assert after["items"] == []


def test_backup_publishes_verified_manifest_and_download(env):
    client = env["client"]
    append(client, "job-a", "before backup")
    backup = make_backup(client)

    backup_dir = env["root"] / "backups" / backup["id"]
    manifest = backup_dir / "manifest.json"
    database = backup_dir / "joblogs.db"
    assert manifest.is_file() and database.is_file()
    assert sha256(database) == backup["sha256"]["joblogs.db"]
    assert sha256(manifest) == backup["manifest_sha256"]
    # Published files must be read-only.
    assert database.stat().st_mode & 0o222 == 0

    verify = client.get(f"/backups/{backup['id']}/verify").json()
    assert verify["verified"] is True
    assert verify["snapshot_max_id"] == 1

    download = client.get(f"/backups/{backup['id']}/download")
    assert download.status_code == 200
    assert (
        hashlib.sha256(download.content).hexdigest() == backup["sha256"]["joblogs.db"]
    )

    listing = client.get("/backups").json()["items"]
    assert [item["id"] for item in listing] == [backup["id"]]


def test_snapshot_is_frozen_against_concurrent_appends(env):
    """Appends committed after the snapshot point must not enter the backup."""
    client = env["client"]
    manager = env["manager"]
    db = env["db"]
    for i in range(20):
        append(client, "job-a", f"pre-{i}")

    def write_after_freeze():
        # Runs synchronously inside create() after BEGIN fixed the snapshot.
        with db.writer() as conn:
            conn.execute(
                "INSERT INTO job_logs(job_id, message) VALUES ('job-a', 'during-backup')"
            )

    result = manager.create(after_freeze=write_after_freeze)
    assert result.snapshot_row_count == 20
    assert result.snapshot_max_id == 20

    append(client, "job-a", "after-backup")
    assert client.get("/logs").json()["next_after_id"] == 22

    restored = client.post(
        f"/backups/{result.id}/restore", json={"target_name": "frozen.db"}
    )
    assert restored.status_code == 200, restored.text
    assert restored.json()["row_count"] == 20
    logs = client.get("/restores/frozen.db/logs").json()["items"]
    assert len(logs) == 20
    assert all(item["id"] <= 20 for item in logs)
    assert "during-backup" not in {item["message"] for item in logs}
    assert "after-backup" not in {item["message"] for item in logs}


def test_concurrent_appends_do_not_corrupt_backup(env):
    client = env["client"]
    manager = env["manager"]
    db = env["db"]
    append(client, "job-a", "seed")

    stop = threading.Event()
    errors: list[BaseException] = []

    def writer(n: int):
        try:
            while not stop.is_set():
                with db.writer() as conn:
                    conn.execute(
                        "INSERT INTO job_logs(job_id, message) VALUES (?, ?)",
                        ("load", f"w{n}"),
                    )
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    try:
        result = manager.create(sleep_seconds=0.001)
    finally:
        stop.set()
        for t in threads:
            t.join()
    assert not errors, errors
    assert manager.verify(result.id)["verified"] is True

    with sqlite3.connect(env["root"] / "backups" / result.id / "joblogs.db") as conn:
        rows = conn.execute("SELECT COUNT(*), MAX(id) FROM job_logs").fetchone()
    assert rows[0] == result.snapshot_row_count
    assert rows[1] == result.snapshot_max_id
    # Source is still writable after the backup.
    append(client, "job-a", "still-writable")


def test_published_backup_does_not_change_with_source_writes(env):
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "v1")
    backup = make_backup(client)
    db_path = env["root"] / "backups" / backup["id"] / "joblogs.db"
    before = sha256(db_path)

    for i in range(5):
        append(client, "job-a", f"later-{i}")
    assert manager.verify(backup["id"])["verified"] is True
    assert sha256(db_path) == before

    client.post(f"/backups/{backup['id']}/restore", json={"target_name": "old.db"})
    logs = client.get("/restores/old.db/logs").json()["items"]
    assert [item["message"] for item in logs] == ["v1"]


def test_restore_is_independent_and_keeps_source_writable(env):
    client = env["client"]
    append(client, "job-a", "committed-before")
    backup = make_backup(client)
    append(client, "job-a", "committed-after")

    result = client.post(
        f"/backups/{backup['id']}/restore", json={"target_name": "target.db"}
    )
    assert result.status_code == 200, result.text
    body = result.json()
    assert body["row_count"] == 1
    assert body["max_id"] == 1

    # Append after restore: source and restored target must stay independent.
    append(client, "job-a", "source-only")
    target = env["restores"] / "target.db"
    with sqlite3.connect(target) as conn:
        assert conn.execute("SELECT COUNT(*) FROM job_logs").fetchone()[0] == 1
        conn.execute(
            "INSERT INTO job_logs(job_id, message) VALUES ('x', 'target-only')"
        )
        conn.commit()
    source = client.get("/logs").json()["items"]
    assert "target-only" not in {item["message"] for item in source}
    assert client.get("/restores/target.db/logs").json()["row_count"] == 2

    # Existing target is protected unless overwrite is requested.
    conflict = client.post(
        f"/backups/{backup['id']}/restore", json={"target_name": "target.db"}
    )
    assert conflict.status_code == 409
    assert client.get("/restores/target.db/logs").json()["row_count"] == 2


def test_corrupt_backup_cannot_be_restored_and_target_is_preserved(env):
    client = env["client"]
    append(client, "job-a", "good")
    backup = make_backup(client)
    target = env["restores"] / "keep.db"
    target.write_bytes(b"original-target-bytes")
    original = sha256(target)

    db_path = env["root"] / "backups" / backup["id"] / "joblogs.db"
    db_path.chmod(0o644)
    db_path.write_bytes(db_path.read_bytes()[:4096])  # truncate -> corrupt

    verify = client.get(f"/backups/{backup['id']}/verify")
    assert verify.status_code == 409

    restore = client.post(
        f"/backups/{backup['id']}/restore",
        json={"target_name": "keep.db", "overwrite": True},
    )
    assert restore.status_code == 409, restore.text
    assert sha256(target) == original
    # Source keeps accepting writes.
    append(client, "job-a", "after-corruption")


def test_interrupted_backup_is_never_restorable(env):
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")
    backup_id = manager._new_id()
    staging = manager.staging / f".staging-{backup_id}"
    staging.mkdir()
    (staging / "joblogs.db").write_bytes(b"partial")
    with env["db"].writer() as conn:
        conn.execute(
            "INSERT INTO backups (id, status, root, db_file, db_sha256, manifest_sha256)"
            " VALUES (?, 'staging', ?, 'joblogs.db', '', '')",
            (backup_id, staging.as_posix()),
        )

    # Simulated restart.
    stats = manager.recover_incomplete()
    assert stats["failed_marked"] >= 1
    assert not staging.exists()
    assert client.get(f"/backups/{backup_id}").status_code == 404
    assert client.get("/backups").json()["items"] == []
    restore = client.post(
        f"/backups/{backup_id}/restore", json={"target_name": "nope.db"}
    )
    assert restore.status_code == 404

    with env["db"].reader() as conn:
        row = conn.execute(
            "SELECT status FROM backups WHERE id=?", (backup_id,)
        ).fetchone()
    assert row["status"] == "failed"
    append(client, "job-a", "source-still-writable")


def test_ready_row_with_missing_primary_is_repaired_from_replica(env):
    """With two copies, a damaged primary is rebuilt from the replica."""
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")
    backup = make_backup(client)
    backup_dir = env["root"] / "backups" / backup["id"]
    replica_dir = env["root"] / "backup-replicas" / backup["id"]
    for file in backup_dir.iterdir():
        file.chmod(0o644)
    (backup_dir / "manifest.json").unlink()

    stats = manager.recover_incomplete()
    assert stats.get("repaired", 0) >= 1
    # Same backup number, fully usable again.
    assert client.get(f"/backups/{backup['id']}").status_code == 200
    assert client.get(f"/backups/{backup['id']}/verify").json()["verified"] is True
    assert (backup_dir / "manifest.json").is_file()
    assert sha256(backup_dir / "joblogs.db") == sha256(
        replica_dir / "joblogs.db"
    )
    restored = client.post(
        f"/backups/{backup['id']}/restore", json={"target_name": "ok.db"}
    )
    assert restored.status_code == 200
    append(client, "job-a", "writable-after-recovery")


def test_ready_row_with_both_copies_broken_is_demoted(env):
    """When neither copy verifies, startup must demote the backup to failed."""
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")
    backup = make_backup(client)
    backup_dir = env["root"] / "backups" / backup["id"]
    replica_dir = env["root"] / "backup-replicas" / backup["id"]
    for directory in (backup_dir, replica_dir):
        for file in directory.iterdir():
            file.chmod(0o644)
        (directory / "manifest.json").unlink()

    manager.recover_incomplete()
    assert client.get(f"/backups/{backup['id']}").status_code == 404
    assert client.get("/backups").json()["items"] == []
    with env["db"].reader() as conn:
        row = conn.execute(
            "SELECT status FROM backups WHERE id=?", (backup["id"],)
        ).fetchone()
    assert row["status"] == "failed"
    append(client, "job-a", "writable-after-demotion")


def test_backup_failure_leaves_no_published_version(env, monkeypatch):
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")

    def explode(path):
        raise OSError("disk full")

    monkeypatch.setattr(manager, "_finalize_snapshot_db", explode)
    response = client.post("/backups")
    assert response.status_code == 500
    assert client.get("/backups").json()["items"] == []
    assert list(manager.staging.iterdir()) == []
    append(client, "job-a", "still-writable")

    # After the fault is cleared a new backup succeeds and restores cleanly.
    monkeypatch.undo()
    backup = make_backup(client)
    restored = client.post(
        f"/backups/{backup['id']}/restore", json={"target_name": "ok.db"}
    )
    assert restored.status_code == 200
    assert restored.json()["row_count"] == 2


def test_backups_survive_service_restart(env):
    client = env["client"]
    append(client, "job-a", "before-restart")
    backup = make_backup(client)
    root = env["root"]

    restarted = create_app(data_dir=root)
    with TestClient(restarted) as client2:
        assert client2.get(f"/backups/{backup['id']}/verify").json()["verified"] is True
        assert client2.get("/backups").json()["items"][0]["id"] == backup["id"]
        restored = client2.post(
            f"/backups/{backup['id']}/restore", json={"target_name": "after.db"}
        )
        assert restored.status_code == 200
        assert restored.json()["max_id"] == 1
        append(client2, "job-a", "after-restart")


def test_concurrent_repair_and_reads_never_expose_half_files(env):
    """Stress: repairs racing with verify/download never serve a partial file."""
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, _ = _backup_dirs(env, backup_id)
    expected_hash = backup["sha256"]["joblogs.db"]

    stop = threading.Event()
    errors: list[BaseException] = []

    def reader() -> None:
        # Before repair starts every read must verify; once the row flips to
        # 'repairing' reads get 404, and afterwards they verify again.  A 200
        # response must always carry the original, intact hash.
        while not stop.is_set():
            try:
                resp = client.get(f"/backups/{backup_id}/verify")
                if resp.status_code == 200:
                    assert resp.json()["sha256"] == expected_hash
                else:
                    assert resp.status_code in (404, 409)
                dl = client.get(f"/backups/{backup_id}/download")
                if dl.status_code == 200:
                    assert hashlib.sha256(dl.content).hexdigest() == expected_hash
                else:
                    assert dl.status_code in (404, 409)
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)
                return

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    try:
        for round_no in range(5):
            # Damage the primary, repair it from the replica, repeat.
            db_file = primary / "joblogs.db"
            db_file.chmod(0o644)
            db_file.write_bytes(db_file.read_bytes()[: 512 + round_no * 128])
            result = manager.repair(backup_id)
            assert result.status == "ready"
            assert sha256(db_file) == expected_hash
    finally:
        stop.set()
        for t in threads:
            t.join()
    assert not errors, errors
    assert manager.verify(backup_id)["verified"] is True
    append(client, "job-a", "after-stress")


def test_docs_and_openapi_available(env):
    client = env["client"]
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    for path in (
        "/logs",
        "/backups",
        "/backups/{backup_id}",
        "/backups/{backup_id}/repair",
        "/backups/{backup_id}/restore",
    ):
        assert path in schema["paths"]


# --------------------------------------------------------------------- dual copy
def _backup_dirs(env: dict, backup_id: str) -> tuple[Path, Path]:
    return (
        env["root"] / "backups" / backup_id,
        env["root"] / "backup-replicas" / backup_id,
    )


def _writable_truncate(path: Path) -> None:
    path.chmod(0o644)
    path.write_bytes(path.read_bytes()[:4096])


def test_new_backup_publishes_two_verified_independent_copies(env):
    client = env["client"]
    append(client, "job-a", "one")
    append(client, "job-a", "two")
    backup = make_backup(client)
    primary, replica = _backup_dirs(env, backup["id"])

    # Two independent directories, each with the full verified payload.
    assert primary.is_dir() and replica.is_dir()
    for directory in (primary, replica):
        assert (directory / "manifest.json").is_file()
        assert (directory / "joblogs.db").is_file()
        assert (directory / "joblogs.db").stat().st_mode & 0o222 == 0
        assert sha256(directory / "joblogs.db") == backup["sha256"]["joblogs.db"]
        assert sha256(directory / "manifest.json") == backup["manifest_sha256"]

    view = client.get(f"/backups/{backup['id']}").json()
    assert view["copies"] == {"primary": "healthy", "replica": "healthy"}
    verify = client.get(f"/backups/{backup['id']}/verify").json()
    assert verify["copies"] == {"primary": "healthy", "replica": "healthy"}

    with env["db"].reader() as conn:
        row = conn.execute(
            "SELECT replica_root FROM backups WHERE id=?", (backup["id"],)
        ).fetchone()
    assert row["replica_root"].endswith(f"backup-replicas/{backup['id']}")


def test_repair_rebuilds_corrupt_primary_under_same_number(env):
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "good")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, replica = _backup_dirs(env, backup_id)
    expected_hash = backup["sha256"]["joblogs.db"]

    # The incident: the published primary file is truncated/corrupt.
    _writable_truncate(primary / "joblogs.db")
    assert client.get(f"/backups/{backup_id}/verify").status_code == 409
    assert client.get(f"/backups/{backup_id}/download").status_code == 409

    response = client.post(
        f"/backups/{backup_id}/repair", json={"confirm": True}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["id"] == backup_id  # same backup number
    assert body["repaired"] == ["primary"]
    assert body["copies"] == {"primary": "healthy", "replica": "healthy"}
    assert body["db_sha256"] == expected_hash

    # Donor was verified against manifest, database row and SQLite integrity.
    assert sha256(primary / "joblogs.db") == expected_hash
    assert sha256(replica / "joblogs.db") == expected_hash
    assert manager.verify(backup_id)["verified"] is True

    # Same-number download and restore work again.
    download = client.get(f"/backups/{backup_id}/download")
    assert download.status_code == 200
    assert hashlib.sha256(download.content).hexdigest() == expected_hash
    restored = client.post(
        f"/backups/{backup_id}/restore", json={"target_name": "fixed.db"}
    )
    assert restored.status_code == 200
    assert client.get("/restores/fixed.db/logs").json()["row_count"] == 1
    append(client, "job-a", "after-repair")  # source still accepts logs


def test_repair_rebuilds_missing_replica_from_primary(env):
    client = env["client"]
    append(client, "job-a", "good")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, replica = _backup_dirs(env, backup_id)
    for file in replica.iterdir():
        file.chmod(0o644)
    shutil.rmtree(replica)

    response = client.post(
        f"/backups/{backup_id}/repair", json={"confirm": True}
    )
    assert response.status_code == 200, response.text
    assert response.json()["repaired"] == ["replica"]
    assert replica.is_dir()
    assert sha256(replica / "joblogs.db") == backup["sha256"]["joblogs.db"]
    assert sha256(replica / "manifest.json") == backup["manifest_sha256"]
    assert client.get(f"/backups/{backup_id}/verify").json()["verified"] is True


def test_repair_refused_when_both_copies_corrupt(env):
    client = env["client"]
    append(client, "job-a", "good")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, replica = _backup_dirs(env, backup_id)
    _writable_truncate(primary / "joblogs.db")
    _writable_truncate(replica / "joblogs.db")

    refused = client.post(
        f"/backups/{backup_id}/repair", json={"confirm": True}
    )
    assert refused.status_code == 409, refused.text
    assert "both" in refused.json()["detail"].lower()

    # No half file is exposed through any read path.
    assert client.get(f"/backups/{backup_id}/verify").status_code == 409
    assert client.get(f"/backups/{backup_id}/download").status_code == 409
    restore = client.post(
        f"/backups/{backup_id}/restore", json={"target_name": "nope.db"}
    )
    assert restore.status_code == 409
    # A second attempt is still refused and the source keeps accepting logs.
    assert (
        client.post(f"/backups/{backup_id}/repair", json={"confirm": True}).status_code
        == 409
    )
    append(client, "job-a", "source-still-writable")


def test_repair_requires_confirmation(env):
    client = env["client"]
    backup = make_backup(client)
    response = client.post(f"/backups/{backup['id']}/repair", json={})
    assert response.status_code == 400


def test_read_paths_blocked_while_repair_in_progress(env):
    """During repair the row is 'repairing': no API read can touch files."""
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "good")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, _ = _backup_dirs(env, backup_id)
    _writable_truncate(primary / "joblogs.db")

    from joblog.backup import BackupNotFound

    observed: dict[str, str] = {}

    def during_swap(label: str) -> None:
        assert label == "primary"
        with env["db"].reader() as conn:
            observed["status"] = conn.execute(
                "SELECT status FROM backups WHERE id=?", (backup_id,)
            ).fetchone()["status"]
        for action in ("get", "verify", "file", "restore"):
            try:
                if action == "get":
                    manager.get(backup_id)
                elif action == "verify":
                    manager.verify(backup_id)
                elif action == "file":
                    manager.backup_file(backup_id)
                else:
                    manager.restore(
                        backup_id, env["restores"] / "mid.db", overwrite=True
                    )
            except BackupNotFound:
                observed[action] = "blocked"
            else:  # pragma: no cover - assertion makes failures explicit
                observed[action] = "VISIBLE"

    result = manager.repair(backup_id, before_swap=during_swap)
    assert result.repaired == ["primary"]
    assert observed["status"] == "repairing"
    assert all(
        observed.get(action) == "blocked"
        for action in ("get", "verify", "file", "restore")
    )
    # After the repair everything is visible and verified again.
    assert client.get(f"/backups/{backup_id}/verify").json()["verified"] is True


def test_interrupted_repair_is_completed_after_restart(env):
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")
    backup = make_backup(client)
    backup_id = backup["id"]
    primary, replica = _backup_dirs(env, backup_id)
    expected_hash = backup["sha256"]["joblogs.db"]
    _writable_truncate(primary / "joblogs.db")

    # Simulate the process dying in the middle of the repair.
    with pytest.raises(RuntimeError):
        manager.repair(
            backup_id, before_swap=lambda label: (_ for _ in ()).throw(
                RuntimeError("simulated crash")
            )
        )
    with env["db"].reader() as conn:
        assert (
            conn.execute(
                "SELECT status FROM backups WHERE id=?", (backup_id,)
            ).fetchone()["status"]
            == "repairing"
        )
    # The half-repaired backup is invisible while the row is repairing.
    assert client.get(f"/backups/{backup_id}").status_code == 404

    root = env["root"]
    restarted = create_app(data_dir=root)
    with TestClient(restarted) as client2:
        view = client2.get(f"/backups/{backup_id}")
        assert view.status_code == 200
        assert view.json()["copies"] == {
            "primary": "healthy",
            "replica": "healthy",
        }
        assert client2.get(f"/backups/{backup_id}/verify").json()["verified"] is True
        restored = client2.post(
            f"/backups/{backup_id}/restore", json={"target_name": "after.db"}
        )
        assert restored.status_code == 200
        assert sha256(_backup_dirs(env, backup_id)[0] / "joblogs.db") == expected_hash
        append(client2, "job-a", "after-restart")


def test_interrupted_publish_never_exposes_half_copies(env):
    """A crash at either rename point leaves nothing usable after restart."""
    client = env["client"]
    manager = env["manager"]
    append(client, "job-a", "seed")

    # Crash before the primary directory is renamed into place.
    with pytest.raises(RuntimeError):
        manager.create(
            before_publish=lambda label: (_ for _ in ()).throw(
                RuntimeError("simulated crash before primary publish")
            )
        )
    assert client.get("/backups").json()["items"] == []
    assert list(manager.staging.iterdir()) == []
    assert list(manager.replica_staging.iterdir()) == []

    # Crash after the primary rename but before the replica rename: the row is
    # still 'staging', so startup must treat the leftovers as an interrupted
    # publish and fail the whole backup.
    backup_id = manager._new_id()
    primary_final = env["root"] / "backups" / backup_id
    replica_stage = (
        env["root"] / "backup-replicas" / ".staging" / f".staging-{backup_id}"
    )
    primary_final.mkdir(parents=True)
    (primary_final / "joblogs.db").write_bytes(b"half-primary")
    replica_stage.mkdir(parents=True)
    (replica_stage / "joblogs.db").write_bytes(b"half-replica")
    with env["db"].writer() as conn:
        conn.execute(
            "INSERT INTO backups (id, status, root, replica_root, db_file,"
            " db_sha256, manifest_sha256)"
            " VALUES (?, 'staging', ?, NULL, 'joblogs.db', '', '')",
            (backup_id, primary_final.as_posix()),
        )

    manager.recover_incomplete()
    assert client.get(f"/backups/{backup_id}").status_code == 404
    assert not primary_final.exists() and not replica_stage.exists()
    with env["db"].reader() as conn:
        assert (
            conn.execute(
                "SELECT status FROM backups WHERE id=?", (backup_id,)
            ).fetchone()["status"]
            == "failed"
        )
    # A subsequent, complete backup works and is dual-copy.
    backup = make_backup(client)
    primary, replica = _backup_dirs(env, backup["id"])
    assert primary.is_dir() and replica.is_dir()
    append(client, "job-a", "still-writable")


def test_legacy_single_copy_backup_still_works_and_cannot_be_repaired(
    env, tmp_path: Path
):
    """Backups produced by the old single-copy release remain fully usable."""
    # First produce a real verified backup payload with the current code.
    client = env["client"]
    append(client, "job-a", "legacy")
    backup = make_backup(client)
    legacy_root = tmp_path / "legacy-data"
    legacy_db = legacy_root / "joblogs" / "source.db"
    legacy_backup_dir = legacy_root / "backups" / backup["id"]
    legacy_db.parent.mkdir(parents=True)
    shutil.copytree(
        env["root"] / "backups" / backup["id"], legacy_backup_dir
    )

    # Rebuild a source database exactly as the old release would have stored it.
    old_schema_ddl = """
    CREATE TABLE job_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        message TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
    );
    CREATE INDEX ix_job_logs_job_id ON job_logs(job_id, id);
    CREATE TABLE backups (
        id TEXT PRIMARY KEY,
        status TEXT NOT NULL CHECK (status IN ('staging','ready','failed')),
        root TEXT NOT NULL,
        snapshot_count INTEGER,
        snapshot_max_id INTEGER,
        db_file TEXT NOT NULL,
        db_sha256 TEXT NOT NULL,
        manifest_sha256 TEXT NOT NULL,
        failure_reason TEXT,
        created_at TEXT NOT NULL,
        completed_at TEXT
    );
    """
    with sqlite3.connect(legacy_db) as conn:
        conn.executescript(old_schema_ddl)
        conn.execute(
            "INSERT INTO job_logs (id, job_id, message, created_at)"
            " VALUES (1, 'job-a', 'legacy', '2026-01-01T00:00:00.000Z')"
        )
        conn.execute(
            "INSERT INTO backups"
            " (id, status, root, snapshot_count, snapshot_max_id, db_file,"
            "  db_sha256, manifest_sha256, created_at, completed_at)"
            " VALUES (?, 'ready', ?, 1, 1, 'joblogs.db', ?, ?,"
            "  '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
            (
                backup["id"],
                legacy_backup_dir.as_posix(),
                backup["sha256"]["joblogs.db"],
                backup["manifest_sha256"],
            ),
        )
        conn.commit()

    legacy_app = create_app(data_dir=legacy_root)
    with TestClient(legacy_app) as legacy_client:
        # Schema migrated without losing the row.
        view = legacy_client.get(f"/backups/{backup['id']}")
        assert view.status_code == 200
        assert view.json()["copies"] == {"primary": "single"}
        assert (
            legacy_client.get(f"/backups/{backup['id']}/verify").json()["verified"]
            is True
        )
        download = legacy_client.get(f"/backups/{backup['id']}/download")
        assert download.status_code == 200
        assert (
            hashlib.sha256(download.content).hexdigest()
            == backup["sha256"]["joblogs.db"]
        )
        restored = legacy_client.post(
            f"/backups/{backup['id']}/restore",
            json={"target_name": "legacy.db"},
        )
        assert restored.status_code == 200
        assert (
            legacy_client.get("/restores/legacy.db/logs").json()["row_count"] == 1
        )
        # No second copy exists, so repair is honestly refused.
        refused = legacy_client.post(
            f"/backups/{backup['id']}/repair", json={"confirm": True}
        )
        assert refused.status_code == 409
        # The migrated source database keeps accepting logs.
        assert (
            legacy_client.post(
                "/logs", json={"job_id": "job-a", "message": "new"}
            ).status_code
            == 201
        )
        assert legacy_client.get("/logs").json()["next_after_id"] == 2
