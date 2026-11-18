"""Observation materialization: validated whole-day CSV -> SQLite read model.

A materialization job pins one verified package (its SHA-256 is fixed when the
request is accepted) and turns its ``observations.csv`` into queryable rows.

Invariants
----------
* **Pinned package.** The package digest is captured at acceptance time and the
  file is snapshotted under the job's own directory before processing starts.
  A refresh that publishes a new revision can never change what an in-flight
  job reads, and no processing ever waits for another version to download.
* **Whole-day or nothing.** The CSV must carry exactly the 96 fifteen-minute
  slots, every row's station/date must equal the task's, and temperature,
  pressure and wind must be finite numbers.  Rows sharing a slot collapse to
  the last one seen in file order.  Anything else rejects the whole job.
* **Atomic version switch.** Rows are staged, then swapped and the
  ``observation_versions`` pointer is moved in one committed transaction.
  Readers therefore see either the previous whole day or the new whole day —
  never a half day, and never a mixture of two packages.
* **Fenced by sequence.** Each accepted job gets an increasing per
  station/date ``seq``.  A job may publish only while it is still the latest
  accepted job, so a late, superseded job can never overwrite a newer version.
* **Failure keeps the old version.** On any error the job is marked failed (or
  superseded when a newer request already exists) and the previous day stays
  readable with its previous package SHA-256.
* **Restart-safe.** Queued/running jobs found at startup are interrupted and
  resumed as a new attempt; until a job commits, no half-day rows are visible.
"""

from __future__ import annotations

import asyncio
import csv
import gzip
import io
import logging
import math
import os
import shutil
import sqlite3
import tarfile
import tempfile
import uuid
from dataclasses import dataclass, field
from datetime import date as date_type
from pathlib import Path
from typing import Any, Iterable

from .config import Settings
from .models import sha256_file
from .store import Store, utcnow

log = logging.getLogger("collector.materializer")

OBSERVATIONS_CSV = "observations.csv"
OBSERVATIONS_CSV_MAX_BYTES = 64 * 1024 * 1024
REQUIRED_COLUMNS = ("station", "date", "time", "temperature_c", "pressure_hpa", "wind_mps")
METRIC_COLUMNS = ("temperature_c", "pressure_hpa", "wind_mps")
SLOT_COUNT = 96

# Allowed SQLite identifier characters for extra, pass-through columns.
_IDENT_SAFE = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")


class MaterializationError(Exception):
    """The package cannot be turned into a validated whole-day read model."""


class Superseded(Exception):
    """A newer materialization request exists; this job must not publish."""


def expected_slots() -> list[str]:
    return [f"{hour:02d}:{minute:02d}" for hour in range(24) for minute in range(0, 60, 15)]


def _normalize_slot(raw: str) -> str:
    text = (raw or "").strip()
    if not text:
        raise MaterializationError("empty time value")
    parts = text.split(":")
    if len(parts) not in (2, 3):
        raise MaterializationError(f"time must be HH:MM or HH:MM:SS, got {raw!r}")
    try:
        hour, minute = int(parts[0]), int(parts[1])
        second = int(parts[2]) if len(parts) == 3 else 0
    except ValueError as exc:
        raise MaterializationError(f"non-numeric time value {raw!r}") from exc
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise MaterializationError(f"time out of range: {raw!r}")
    if minute % 15 != 0 or second != 0:
        raise MaterializationError(f"time is not a 15-minute slot: {raw!r}")
    return f"{hour:02d}:{minute:02d}"


def _finite(raw: str, column: str) -> float:
    text = (raw or "").strip()
    if text == "":
        raise MaterializationError(f"missing value for {column}")
    try:
        value = float(text)
    except ValueError as exc:
        raise MaterializationError(f"{column} must be numeric, got {raw!r}") from exc
    if not math.isfinite(value):
        raise MaterializationError(f"{column} must be finite, got {raw!r}")
    return value


def _valid_date(raw: str) -> str:
    text = (raw or "").strip()
    try:
        date_type.fromisoformat(text)
    except ValueError as exc:
        raise MaterializationError(f"date must be YYYY-MM-DD, got {raw!r}") from exc
    return text


def _is_unsafe_member(name: str) -> bool:
    return name.startswith(("/", "\\")) or ".." in Path(name).parts


def read_observations_csv(package_path: Path) -> bytes:
    """Stream the archive and return exactly one ``observations.csv`` member.

    Streaming mode (``r|``) never seeks, so a hostile archive cannot trick us
    into reading outside the stream; a second matching member is a contract
    violation and rejects the whole package.
    """
    try:
        with gzip.open(package_path, "rb") as gz:
            with tarfile.open(fileobj=gz, mode="r|") as archive:
                payload: bytes | None = None
                for member in archive:
                    if not member.isfile() or Path(member.name).name != OBSERVATIONS_CSV:
                        continue
                    if _is_unsafe_member(member.name):
                        raise MaterializationError(f"unsafe path in archive: {member.name!r}")
                    if payload is not None:
                        raise MaterializationError(
                            f"archive contains multiple {OBSERVATIONS_CSV} files"
                        )
                    handle = archive.extractfile(member)
                    if handle is None:  # pragma: no cover - regular files always yield a handle
                        raise MaterializationError(f"cannot read {OBSERVATIONS_CSV}")
                    chunks: list[bytes] = []
                    total = 0
                    while True:
                        chunk = handle.read(1024 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > OBSERVATIONS_CSV_MAX_BYTES:
                            raise MaterializationError(
                                f"{OBSERVATIONS_CSV} exceeds {OBSERVATIONS_CSV_MAX_BYTES} bytes"
                            )
                        chunks.append(chunk)
                    payload = b"".join(chunks)
                if payload is None:
                    raise MaterializationError(f"archive contains no {OBSERVATIONS_CSV}")
                return payload
    except MaterializationError:
        raise
    except (OSError, tarfile.TarError, gzip.BadGzipFile, EOFError) as exc:
        raise MaterializationError(f"cannot read archive: {type(exc).__name__}: {exc}") from exc


def _sql_identifier(name: str) -> str:
    if not name or any(ch not in _IDENT_SAFE for ch in name):
        raise MaterializationError(f"unsupported column name for storage: {name!r}")
    if name.lower() in {"station", "date", "time"}:
        # A duplicate (differing only by case) would collide with the key columns.
        raise MaterializationError(f"duplicate key column: {name!r}")
    return name


def build_observation_rows(package_path: Path, station: str, date: str) -> tuple[list[str], list[dict[str, Any]]]:
    """Validate one pinned package and return (columns, 96 rows).

    Column names are taken verbatim from the CSV header.  Duplicate slots keep
    the final row in file order.  Raises :class:`MaterializationError` on any
    contract violation; callers keep serving the previous version.
    """
    raw = read_observations_csv(package_path)

    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise MaterializationError(f"{OBSERVATIONS_CSV} is not UTF-8 text") from exc

    reader = csv.DictReader(io.StringIO(text))
    header = reader.fieldnames
    if not header:
        raise MaterializationError(f"{OBSERVATIONS_CSV} has no header row")
    header = [name.strip() for name in header]
    missing = [name for name in REQUIRED_COLUMNS if name not in header]
    if missing:
        raise MaterializationError(f"missing required column(s): {', '.join(missing)}")
    if len(set(header)) != len(header):
        raise MaterializationError("duplicate column names in CSV header")

    columns = list(REQUIRED_COLUMNS)
    for name in header:
        if name not in columns:
            columns.append(_sql_identifier(name))

    slots = set(expected_slots())
    by_slot: dict[str, dict[str, Any]] = {}
    row_number = 1  # header is row 1
    for raw_row in reader:
        row_number += 1
        if raw_row is None:
            continue
        # DictReader fills short rows with None.
        if None in raw_row:
            raise MaterializationError(f"row {row_number}: wrong number of columns")
        row_station = (raw_row.get("station") or "").strip()
        if row_station != station:
            raise MaterializationError(
                f"row {row_number}: station {row_station!r} does not match task station {station!r}"
            )
        row_date = _valid_date(raw_row.get("date", ""))
        if row_date != date:
            raise MaterializationError(
                f"row {row_number}: date {row_date!r} does not match task date {date!r}"
            )
        slot = _normalize_slot(raw_row.get("time", ""))
        if slot not in slots:
            raise MaterializationError(f"row {row_number}: slot {slot} is not a 15-minute slot")

        values: dict[str, Any] = {
            "station": row_station,
            "date": row_date,
            "time": slot,
        }
        for column in METRIC_COLUMNS:
            values[column] = _finite(raw_row.get(column, ""), column)
        for name in header:
            if name not in REQUIRED_COLUMNS:
                values[name] = (raw_row.get(name) or "").strip()
        # Last row for a slot wins.
        by_slot[slot] = values

    if len(by_slot) != SLOT_COUNT:
        missing_slots = sorted(slots - set(by_slot))
        raise MaterializationError(
            f"expected {SLOT_COUNT} complete 15-minute slots, got {len(by_slot)}; "
            f"first missing: {', '.join(missing_slots[:5])}"
        )
    rows = [by_slot[slot] for slot in expected_slots()]
    return columns, rows


@dataclass
class RunningMaterialization:
    job_id: str
    generation: int
    task: asyncio.Task | None = None
    cancel: asyncio.Event = field(default_factory=asyncio.Event)


class Materializer:
    """Owns the materialization worker pool and the observation read model."""

    def __init__(self, settings: Settings, store: Store):
        self.settings = settings
        self.store = store
        settings.materializations_dir.mkdir(parents=True, exist_ok=True)
        self._runs: dict[str, RunningMaterialization] = {}
        self._tasks: set[asyncio.Task] = set()
        self._notify_lock = asyncio.Lock()

    # -- lifecycle -------------------------------------------------------
    async def startup(self) -> None:
        """Interrupt unfinished jobs, then resume the newest per station/date."""
        for row in self.store.list_materialization_jobs_by_state("running"):
            self.store.cas_materialization_state(
                row["id"],
                "running",
                "interrupted",
                expected_generation=row["generation"],
                generation=row["generation"] + 1,
                error="interrupted by process restart",
            )
        for row in self.store.list_materialization_jobs_by_state("queued"):
            self.store.cas_materialization_state(
                row["id"], "queued", "interrupted", error="interrupted by process restart"
            )
        # At most one live job per station/date: the latest interrupted one.
        seen: set[tuple[str, str]] = set()
        for row in self.store.list_materialization_jobs(state="interrupted"):
            key = (row["station"], row["date"])
            if key in seen:
                continue
            seen.add(key)
            if row["snapshot_path"] and Path(row["snapshot_path"]).is_file():
                await self._requeue(row["id"])

    async def shutdown(self) -> None:
        for run in list(self._runs.values()):
            run.cancel.set()
        if self._tasks:
            _, pending = await asyncio.wait(self._tasks, timeout=10)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        # Anything still queued/running after the wait is restart-resumable.
        for row in self.store.list_materialization_jobs_by_state("running"):
            self.store.cas_materialization_state(
                row["id"], "running", "interrupted", error="interrupted by shutdown"
            )
        for row in self.store.list_materialization_jobs_by_state("queued"):
            self.store.cas_materialization_state(
                row["id"], "queued", "interrupted", error="interrupted by shutdown"
            )

    # -- intake ----------------------------------------------------------
    async def notify_package_published(self, task_id: str) -> None:
        """Collector hook: a verified package was (re)published for a task.

        Re-materialize only station/days that already have an accepted
        materialization, so a plain first-time collection has no side effects.
        """
        task = self.store.get(task_id)
        if task is None or task["state"] != "completed":
            return
        async with self._notify_lock:
            prior = self.store.latest_materialization_job(task["station"], task["date"])
            if prior is None:
                return
            await self._accept(task_id, auto=True)

    async def materialize_for_task(self, task_id: str) -> dict[str, Any]:
        """Accept a materialization request for a completed, verified task."""
        task = self.store.get(task_id)
        if task is None:
            raise KeyError(task_id)
        if task["state"] != "completed":
            return {"ok": False, "status": 409, "detail": f"task is {task['state']}; materialization requires a completed, verified task"}
        package_path = Path(task["package_path"]) if task["package_path"] else None
        if (
            not package_path
            or not package_path.is_file()
            or task["verified_sha256"] != task["expected_sha256"]
            or task["verified_size"] != task["expected_size"]
        ):
            return {"ok": False, "status": 409, "detail": "package missing or failed verification; refresh the task first"}
        async with self._notify_lock:
            active = self.store.latest_materialization_job(task["station"], task["date"])
            if active is not None and active["state"] in {"queued", "running"}:
                return {
                    "ok": False,
                    "status": 409,
                    "detail": f"a materialization is already {active['state']} (job {active['id']})",
                    "job_id": active["id"],
                }
            job = await self._accept(task_id, auto=False)
        return {"ok": True, "status": 202, "job": job}

    async def _accept(self, task_id: str, *, auto: bool) -> dict[str, Any]:
        """Pin the current package and enqueue a job.  Caller holds the lock."""
        task = self.store.get(task_id)
        station, date = task["station"], task["date"]
        digest = task["verified_sha256"]
        size = task["verified_size"]
        source = Path(task["package_path"])

        job_id = uuid.uuid4().hex
        snapshot = self.settings.materializations_dir / f"{station}-{date}-{job_id}.tar.gz"
        # Pin the bytes first; the digest was verified at collection time, but
        # re-check the copy so a vanished/corrupted on-disk package fails intake
        # instead of starting a job that can never validate.
        try:
            fd, tmp_name = tempfile.mkstemp(prefix=".pin-", dir=self.settings.materializations_dir)
            tmp = Path(tmp_name)
            with os.fdopen(fd, "wb") as dst, open(source, "rb") as src:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
                dst.flush()
                os.fsync(dst.fileno())
            if sha256_file(tmp) != digest or tmp.stat().st_size != size:
                tmp.unlink(missing_ok=True)
                raise MaterializationError("pinned copy failed size/SHA-256 verification")
            os.replace(tmp, snapshot)
        except (OSError, MaterializationError) as exc:
            raise MaterializationError(f"could not pin package: {exc}") from exc

        now = utcnow()
        with self.store.transaction() as conn:
            seq = self.store.next_materialization_seq(conn, station, date)
            conn.execute(
                "INSERT INTO materialization_jobs "
                "(id, task_id, station, date, seq, state, package_sha256, package_size, "
                "package_path, snapshot_path, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)",
                (
                    job_id, task_id, station, date, seq, digest, size,
                    str(source), str(snapshot), now, now,
                ),
            )
        self.store.event(
            task_id,
            "materialization_queued" + ("_auto" if auto else ""),
            f"job={job_id} seq={seq} sha256={digest}",
        )
        run = self._spawn(job_id, generation=1)
        return self._view_dict(self.store.get_materialization_job(job_id), run)

    # -- worker ----------------------------------------------------------
    def _spawn(self, job_id: str, generation: int) -> RunningMaterialization:
        run = RunningMaterialization(job_id=job_id, generation=generation)
        self._runs[job_id] = run
        task = asyncio.create_task(self._run(run), name=f"materialize:{job_id}")
        run.task = task
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return run

    async def _requeue(self, job_id: str) -> None:
        row = self.store.get_materialization_job(job_id)
        if row is None or row["state"] != "interrupted":
            return
        generation = row["generation"] + 1
        moved = self.store.cas_materialization_state(
            job_id, "interrupted", "queued",
            expected_generation=row["generation"],
            generation=generation,
            error=None,
        )
        if moved:
            self._spawn(job_id, generation)

    async def _run(self, run: RunningMaterialization) -> None:
        try:
            await asyncio.to_thread(self._process, run)
        except asyncio.CancelledError:
            raise
        except Superseded as exc:
            self._mark_superseded(run, str(exc))
        except MaterializationError as exc:
            self._mark_failed(run, str(exc))
        except Exception as exc:  # noqa: BLE001 - a worker must never vanish silently
            log.exception("unexpected materialization failure for %s", run.job_id)
            self._mark_failed(run, f"unexpected error: {type(exc).__name__}: {exc}")
        finally:
            if self._runs.get(run.job_id) is run:
                self._runs.pop(run.job_id, None)

    def _is_latest(self, row) -> bool:
        latest = self.store.latest_materialization_job(row["station"], row["date"])
        return latest is not None and latest["id"] == row["id"]

    def _process(self, run: RunningMaterialization) -> None:
        row = self.store.get_materialization_job(run.job_id)
        if row is None:
            return
        if run.cancel.is_set():
            raise Superseded("cancelled")
        if not self._is_latest(row):
            raise Superseded(f"newer materialization request (seq {row['seq']}) accepted")

        moved = self.store.cas_materialization_state(
            run.job_id, "queued", "running",
            expected_generation=run.generation,
        )
        if not moved:
            current = self.store.get_materialization_job(run.job_id)
            if current and current["state"] in {"succeeded", "failed", "superseded"}:
                return
            raise Superseded("job no longer startable")

        row = self.store.get_materialization_job(run.job_id)
        snapshot = Path(row["snapshot_path"])
        snapshot_ok = snapshot.is_file() and sha256_file(snapshot) == row["package_sha256"]
        if not snapshot_ok:
            # A newer, already-published job prunes superseded snapshots; that is
            # an orderly supersession, not a failure of this job's own package.
            if not self._is_latest(row):
                raise Superseded(
                    f"newer materialization request (seq {row['seq']}) already published"
                )
            raise MaterializationError("pinned package snapshot is gone or changed")

        try:
            columns, rows = build_observation_rows(snapshot, row["station"], row["date"])
        except MaterializationError:
            # The snapshot may have been pruned by a newer publish mid-parse.
            if run.cancel.is_set() or not self._is_latest(row):
                raise Superseded("superseded while processing")
            raise
        if run.cancel.is_set() or not self._is_latest(row):
            raise Superseded("superseded while processing")
        self._publish(run, row, columns, rows)

    def _publish(
        self,
        run: RunningMaterialization,
        row,
        columns: list[str],
        rows: list[dict[str, Any]],
    ) -> None:
        # Re-check the fence inside the write transaction: a newer job accepted
        # concurrently makes this commit impossible, so it can never overwrite.
        with self.store.transaction() as conn:
            latest = conn.execute(
                "SELECT id FROM materialization_jobs WHERE station=? AND date=? "
                "ORDER BY seq DESC LIMIT 1",
                (row["station"], row["date"]),
            ).fetchone()
            if latest is None or latest["id"] != run.job_id:
                raise Superseded("a newer materialization was accepted")
            current = conn.execute(
                "SELECT generation, state FROM materialization_jobs WHERE id=?",
                (run.job_id,),
            ).fetchone()
            if current is None or current["state"] != "running" or current["generation"] != run.generation:
                raise Superseded("job generation moved")

            self._ensure_observation_table(conn, columns)
            conn.execute(
                "DELETE FROM observations WHERE station=? AND date=?",
                (row["station"], row["date"]),
            )
            placeholders = ", ".join("?" for _ in columns)
            quoted = ", ".join(f'"{name}"' for name in columns)
            insert_sql = f'INSERT INTO observations ({quoted}) VALUES ({placeholders})'
            conn.executemany(insert_sql, [[record[name] for name in columns] for record in rows])

            now = utcnow()
            conn.execute(
                "INSERT INTO observation_versions "
                "(station, date, job_id, seq, package_sha256, published_at) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(station, date) DO UPDATE SET "
                "job_id=excluded.job_id, seq=excluded.seq, "
                "package_sha256=excluded.package_sha256, published_at=excluded.published_at",
                (
                    row["station"], row["date"], run.job_id, row["seq"],
                    row["package_sha256"], now,
                ),
            )
            self.store.update_materialization_job(
                conn,
                run.job_id,
                state="succeeded",
                error=None,
                completed_at=now,
            )

        self.store.event(
            row["task_id"],
            "materialized",
            f"job={run.job_id} seq={row['seq']} slots={len(rows)} sha256={row['package_sha256']}",
        )
        self._prune_snapshots(row)
        log.info("published %s observation rows for %s/%s", len(rows), row["station"], row["date"])

    def _ensure_observation_table(self, conn, columns: Iterable[str]) -> None:
        conn.execute(
            'CREATE TABLE IF NOT EXISTS observations ('
            'station TEXT NOT NULL, date TEXT NOT NULL, time TEXT NOT NULL, '
            'temperature_c REAL NOT NULL, pressure_hpa REAL NOT NULL, wind_mps REAL NOT NULL, '
            'PRIMARY KEY (station, date, time))'
        )
        existing = {r["name"] for r in conn.execute('PRAGMA table_info(observations)').fetchall()}
        for name in columns:
            if name not in existing:
                # Extra CSV columns are stored as text; keys and metrics already exist.
                conn.execute(f'ALTER TABLE observations ADD COLUMN "{name}" TEXT')

    def _mark_failed(self, run: RunningMaterialization, message: str) -> None:
        row = self.store.get_materialization_job(run.job_id)
        if row is None:
            return
        moved = self.store.cas_materialization_state(
            run.job_id, ("queued", "running"), "failed",
            expected_generation=run.generation,
            error=message,
            completed_at=utcnow(),
        )
        if moved:
            self.store.event(row["task_id"], "materialization_failed", f"job={run.job_id}: {message}")
            self._remove_snapshot(row)

    def _mark_superseded(self, run: RunningMaterialization, message: str) -> None:
        row = self.store.get_materialization_job(run.job_id)
        if row is None:
            return
        moved = self.store.cas_materialization_state(
            run.job_id, ("queued", "running"), "superseded",
            expected_generation=run.generation,
            error=message,
            completed_at=utcnow(),
        )
        if moved:
            self.store.event(row["task_id"], "materialization_superseded", f"job={run.job_id}: {message}")
            self._remove_snapshot(row)

    def _remove_snapshot(self, row) -> None:
        snapshot = Path(row["snapshot_path"]) if row["snapshot_path"] else None
        if snapshot:
            snapshot.unlink(missing_ok=True)

    def _prune_snapshots(self, published_row) -> None:
        """Keep only the snapshot backing the current version per station/date."""
        keep = Path(published_row["snapshot_path"])
        for stale in self.settings.materializations_dir.glob(
            f"{published_row['station']}-{published_row['date']}-*.tar.gz"
        ):
            if stale != keep:
                stale.unlink(missing_ok=True)

    # -- reads -----------------------------------------------------------
    def read_day(self, station: str, date: str) -> dict[str, Any] | None:
        version = self.store.get_observation_version(station, date)
        if version is None:
            return None
        rows = self.store.connection().execute(
            "SELECT * FROM observations WHERE station=? AND date=? ORDER BY time",
            (station, date),
        ).fetchall()
        if len(rows) != SLOT_COUNT:
            # The pointer only moves with the whole-day transaction, so this
            # would indicate external tampering: refuse rather than serve half.
            log.error("observation version pointer exists but row count is %d for %s/%s",
                      len(rows), station, date)
            return None
        return {
            "station": station,
            "date": date,
            "slot_count": len(rows),
            "package_sha256": version["package_sha256"],
            "job_id": version["job_id"],
            "published_at": version["published_at"],
            "observations": [dict(r) for r in rows],
        }

    # -- views -----------------------------------------------------------
    @staticmethod
    def _view_dict(row: sqlite3.Row | None, run: RunningMaterialization | None = None) -> dict[str, Any]:
        if row is None:
            raise KeyError("materialization job not found")
        return {
            "id": row["id"],
            "task_id": row["task_id"],
            "station": row["station"],
            "date": row["date"],
            "seq": row["seq"],
            "state": row["state"],
            "package_sha256": row["package_sha256"],
            "package_size": row["package_size"],
            "error": row["error"],
            "generation": row["generation"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "completed_at": row["completed_at"],
            "in_flight": run is not None,
        }

    def view(self, job_id: str) -> dict[str, Any]:
        return self._view_dict(
            self.store.get_materialization_job(job_id), self._runs.get(job_id)
        )

    def list_views(self, station: str | None = None, date: str | None = None, state: str | None = None) -> list[dict[str, Any]]:
        return [
            self._view_dict(row, self._runs.get(row["id"]))
            for row in self.store.list_materialization_jobs(station, date, state)
        ]
