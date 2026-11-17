# Job Log Service

FastAPI + SQLite service for an append-only job log with crash-safe,
dual-copy backups, same-number repair and verified restore.  All key flows
are usable from the interactive docs at `/docs`.

## Run

```bash
docker compose up --build
```

The API listens on `http://localhost:8000` (`JOBLOG_PORT` overrides the port),
docs at `http://localhost:8000/docs`.  State lives in the `joblog-data` volume:
source database `/data/joblogs/source.db`, primary backups `/data/backups`,
the second independent copy of every backup `/data/backup-replicas`, restored
targets `/data/restores`.

Without Docker (Python 3.11+):

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
JOBLOG_DATA_DIR=./data uvicorn joblog.main:app --port 8000
```

## API

| Method | Path | Purpose |
| ------ | ---- | ------- |
| `POST` | `/logs` | Append a log entry; returns only after the commit is durable |
| `GET`  | `/logs` | Query committed logs (`job_id`, `after_id`, `limit`) |
| `POST` | `/backups` | Create, verify and publish a backup (two independent copies); returns its backup id |
| `GET`  | `/backups` | List published backups |
| `GET`  | `/backups/{id}` | Get one published backup (id, SHA-256s, snapshot row count, per-copy health) |
| `GET`  | `/backups/{id}/verify` | Re-check manifest, SHA-256 and SQLite integrity of both copies |
| `POST` | `/backups/{id}/repair` | Same-number repair: rebuild a missing/corrupt copy from the verified other copy |
| `GET`  | `/backups/{id}/download` | Download the verified `.db` file |
| `POST` | `/backups/{id}/restore` | Restore into an independent target (`target_name`, `overwrite`) |
| `GET`  | `/restores/{target_name}/logs` | Read logs from a restored target (read-only) |
| `GET`  | `/health` | Liveness/readiness |

### Typical flow (`/docs` order)

1. `POST /logs` a few entries.
2. `POST /backups` — the response contains the published `id`, the database
   SHA-256, the manifest SHA-256 and the health of both copies.
3. `POST /logs` more entries (they must not appear in the backup).
4. `GET /backups/{id}/verify` — confirms the manifest still matches in both
   copy directories.
5. If a copy is later found missing or corrupt (`verify` returns `409` and the
   `copies` field marks it `corrupt`), call
   `POST /backups/{id}/repair` with `{"confirm": true}`.  The backup id never
   changes; once the response reports both copies `healthy`, the original
   download and restore URLs work again.
6. `POST /backups/{id}/restore` with `{"target_name": "incident-2026.db"}`.
7. `GET /restores/incident-2026.db/logs` — shows the logs committed before the
   backup and none appended afterwards.

## Guarantees and how they are achieved

* **Consistent snapshot under concurrent appends.**  A backup opens a
  read-only connection, starts a read transaction (`BEGIN` + a `SELECT`, which
  pins one committed WAL snapshot) and copies with SQLite's online-backup API.
  Writers keep appending on `BEGIN IMMEDIATE` transactions; rows committed
  after the snapshot are excluded, rows committed before are included.  The
  copy's `COUNT(*)`/`MAX(id)` are cross-checked against the frozen snapshot.
* **Two independent, verified copies.**  Every new backup publishes the same
  verified database file and `manifest.json` into two independent directories:
  the primary tree (`backups/<id>`, overridable with `JOBLOG_BACKUPS_DIR`) and
  the replica tree (`backup-replicas/<id>`, overridable with
  `JOBLOG_REPLICAS_DIR`).  Each copy is verified from disk before publishing:
  manifest SHA-256 entries, the database digest, and
  `PRAGMA integrity_check`.  The backup row only flips to `ready` after both
  directories have been atomically renamed into place.
* **Backup id published only after verification.**  The copy is staged under
  `backups/.staging/` (and `backup-replicas/.staging/`), checked with
  `PRAGMA integrity_check`, a `manifest.json` with SHA-256 digests is written,
  and the whole directory is re-verified from disk.  Only then is it
  atomically renamed to its final directory and the database row flipped to
  `ready`.  The API only ever exposes `ready` backups.
* **Same-number repair.**  `POST /backups/{id}/repair` rebuilds a missing or
  corrupt copy from the other one.  The donor must pass three checks — the
  manifest digests, the digests stored in the database row, and SQLite
  integrity — and the rebuilt copy is verified the same way before it is
  swapped in via an atomic rename inside a private staging directory.  The
  backup id is unchanged, so download and restore keep using the original
  number.  Repair is refused with `409` when both copies are bad, and is not
  offered for legacy single-copy backups.
* **No half file is ever readable.**  While a repair runs, the row is in state
  `repairing`; every read path (`get`/`verify`/`download`/`restore`) treats the
  backup as not found until the row returns to `ready`.  All publish and
  repair writes land in staging directories and reach their final location
  only through atomic renames, so an interrupted process can never leave a
  half-written file where a verified file is expected.
* **Interruption / restart safety.**  A backup row is inserted as `staging`
  before any copying.  Startup runs `recover_incomplete()`: staging
  directories are deleted; interrupted publishes (non-`ready`, non-`repairing`
  rows) become `failed`; interrupted repairs (`repairing` rows) and `ready`
  backups with one damaged copy are transparently re-materialised from the
  healthy copy; when no healthy copy remains the backup is demoted to
  `failed` and can never be listed, downloaded or restored.
* **Published backups are immutable.**  Backup files are made read-only
  (`0444`), stored outside the source database, and never touched by later
  appends.  Repair never edits a published file in place — it writes a fresh
  verified copy in staging and swaps the directory.  The source is a normal
  WAL database and stays writable.
* **Verified restore.**  `POST /backups/{id}/restore` re-verifies the manifest
  hash, the database hash and `integrity_check` *before* touching the target.
  The restored copy is prepared and hashed in a private temp directory, then
  renamed into place.  An existing target (when `overwrite=true`) is moved
  aside first and put back on any failure, so the previous target survives
  bit-for-bit.
* **Independent target.**  Restore writes a separate database file under
  `/data/restores`; later appends to the source and later writes to the target
  are isolated from each other.  The restore endpoint never opens the source
  for writing.
* **Legacy single-copy backups keep working.**  A database created by the
  previous release is migrated automatically (the old `backups` table is
  rebuilt with the new columns; row contents and ids are preserved).  Such
  backups report `{"primary": "single"}` and remain verifiable, downloadable
  and restorable; they simply have no second copy to repair from.

## Tests

```bash
pip install -r requirements.txt pytest httpx
python -m pytest
```

The suite covers concurrent appends during a backup, frozen-snapshot
behaviour, immutable published backups, independent restore, corrupt-backup
restore with the target preserved, interrupted backups after restart,
`ready`-row demotion, backup failure, restart persistence and `/docs`, plus
the dual-copy behaviour: two verified copies per backup, primary/replica
repair under the same id, refusal when both copies are corrupt, read blocking
while a repair is in flight, interrupted publish and interrupted repair after
restart, concurrent repair/read stress, and legacy single-copy compatibility.

## Notes / limits

* The service is a single process.  `recover_incomplete()` assumes it is the
  only writer to the backup directories at startup; do not run several API
  instances against the same `/data` volume.
* The two copies live in independent directories but, with the default
  configuration, on the same volume.  Point `JOBLOG_REPLICAS_DIR` at a mount of
  a different physical disk to survive whole-disk failures as well.
* Backup files are hash-checked on every verify/download/restore, which is
  O(backup size).  Fine for job-log volumes; for very large databases this
  should be cached.
* Restore takes an explicit `target_name` (a filename under `/data/restores`);
  absolute host paths are deliberately not accepted through the API.
