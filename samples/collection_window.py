"""Durable, bounded collection of already enabled sources.

The source listing is retained before any job decision. Each canonical write
and its cursor advance commit together; a failed transaction leaves the same
raw record available for a later, explicitly reviewed continuation. Preview
runs this exact path on a private SQLite copy and never writes its source DB.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Callable

from job_search.app.adapters.base import AdapterError, FetchBudgetExceeded, HttpBudget, bounded_transport
from job_search.app.adapters.registry import get_adapter
from job_search.app.db.database import SCHEMA_PATH
from job_search.app.db.repository import sync_configured_sources
from job_search.app.models.collection_window import CollectionLimits, WindowReport, current_window_key
from job_search.app.models.source import MonitoredSource, SourceKind
from job_search.app.models.source_verification import (
    AtsFeedResponse, CanonicalJobIdentity, SourceVerificationOutcome, VerificationSource,
)
from job_search.app.services.persistence import persist_normalized_job
from job_search.app.services.source_verification import _ats_fetch_limits, verify_source
from job_search.app.settings import AppSettings


ROOT = Path(__file__).resolve().parents[3]
MANIFEST = ROOT / "automation/tasks/sprint107-fresh-collection-quality-20261019/sources/enabled-source-manifest.json"
MANIFEST_SHA256 = "bbbc0f463f388127162604fc2536d1bb3a4a5cd69d1ac749bd42e39558423c4e"
PRIORITY_ORIGIN_RETRY_SOURCE_KEY = "272c066017c417075482567610809b8ff4402106605c8d2017a7de064302d38f"


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _source_key(source: MonitoredSource) -> str:
    return _sha(_canonical([source.ats, source.identifier, source.company_name]))


def _utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _read_manifest(raw: bytes, expected_sha256: str) -> list[dict]:
    if _sha(raw) != expected_sha256:
        raise ValueError("SOURCE_MANIFEST_CHANGED")
    data = json.loads(raw)
    active = data.get("active_sources")
    disabled = data.get("disabled_sources_not_authorized")
    if not isinstance(active, list) or len(active) != 34 or not isinstance(disabled, list) or len(disabled) != 13:
        raise ValueError("SOURCE_MANIFEST_SHAPE_CHANGED")
    return active


def _selected(sources: list[MonitoredSource], manifest: list[dict]) -> list[tuple[int, MonitoredSource]]:
    entries = {
        (item["ats"], item["identifier"], item["company_name"]): item
        for item in manifest if item.get("active") is True
    }
    selected: list[tuple[int, MonitoredSource]] = []
    seen: set[str] = set()
    for source in sources:
        key = (source.ats, source.identifier, source.company_name)
        item = entries.get(key)
        if (not source.active or item is None or source.source_kind.value != item["source_kind"]
                or source.source_name != item["source_name"] or source.careers_url != item["careers_url"]):
            raise ValueError("SOURCE_NOT_IN_ENABLED_MANIFEST")
        source_key = _source_key(source)
        if source_key in seen:
            raise ValueError("DUPLICATE_SELECTED_SOURCE")
        seen.add(source_key)
        selected.append((int(item["config_order"]), source))
    if not selected:
        raise ValueError("NO_ENABLED_SOURCE_SELECTED")
    return sorted(selected, key=lambda item: item[0])


_DISPOSITIONS = (
    "FETCHED", "DEFERRED_SIZE", "DEFERRED_TIME", "FAILED", "NOT_ATTEMPTED",
    "UNRESOLVED_TERMINAL", "UNKNOWN_HISTORY",
)
_LEGACY_WINDOW = "2026-10-17T01:00:00-05:00:ea3cbb9f493f"


def _prepare_lifecycle(connection: sqlite3.Connection, current_key: str,
                       ordered: list[tuple[int, MonitoredSource]], now_utc: str,
                       manifest_sha256: str, selection_sha: str) -> None:
    """Materialize named obligations and retire only real prior windows."""

    with connection:
        for row in connection.execute(
            "SELECT window_key FROM fresh_collection_windows "
            "WHERE (manifest_sha256=? AND selected_sha256=?) OR window_key=?",
            (manifest_sha256, selection_sha, _LEGACY_WINDOW),
        ).fetchall():
            key = row["window_key"]
            legacy = key == _LEGACY_WINDOW
            lifecycle = connection.execute(
                "SELECT 1 FROM fresh_collection_window_lifecycle WHERE window_key=?", (key,),
            ).fetchone()
            if not legacy and lifecycle is None and connection.execute(
                "SELECT 1 FROM fresh_collection_sources WHERE window_key=? "
                "AND (fetch_attempts>0 OR raw_jobs_json IS NOT NULL) LIMIT 1", (key,),
            ).fetchone():
                raise ValueError("UNMAPPED_NONLEGACY_WINDOW")
            connection.execute(
                "INSERT OR IGNORE INTO fresh_collection_window_lifecycle"
                "(window_key,lifecycle,legacy_note) VALUES (?,?,?)",
                (key, "TERMINAL" if legacy else "OPEN",
                 "Historical attempts cannot be mapped to named source outcomes"
                 if legacy else None),
            )
            for _, source in ordered:
                source_key = _source_key(source)
                existing = connection.execute(
                    "SELECT 1 FROM fresh_collection_sources WHERE window_key=? AND source_key=?",
                    (key, source_key),
                ).fetchone()
                if not existing:
                    connection.execute(
                        "INSERT INTO fresh_collection_sources"
                        "(window_key,source_key,source_order) VALUES (?,?,?)",
                        (key, source_key, next(i for i, s in ordered if s == source)),
                    )
                connection.execute(
                    "INSERT OR IGNORE INTO fresh_collection_dispositions"
                    "(window_key,source_key,disposition) VALUES (?,?,?)",
                    (key, source_key, "UNKNOWN_HISTORY" if legacy else "NOT_ATTEMPTED"),
                )
            if legacy:
                connection.execute(
                    "UPDATE fresh_collection_dispositions SET disposition='UNKNOWN_HISTORY',"
                    "interrupted_first=0 WHERE window_key=?", (key,),
                )
        # A schedule boundary terminates prior windows without changing their
        # source dispositions. Origin-keyed retries remain independently eligible.
        connection.execute(
            "UPDATE fresh_collection_window_lifecycle SET lifecycle='TERMINAL' "
            "WHERE lifecycle='OPEN' AND window_key<>? AND "
            "substr(window_key,1,25)<substr(?,1,25)",
            (current_key, current_key),
        )
        _refresh_lifecycle(connection, current_key)


def _close_interrupted(connection: sqlite3.Connection, now_utc: str) -> None:
    """At restart, retain a reservation's charge and unknown outcome."""

    with connection:
        connection.execute(
            "UPDATE fresh_collection_passes SET outcome='UNKNOWN',finished_at=? "
            "WHERE outcome='IN_PROGRESS'", (now_utc,),
        )
        rows = connection.execute(
            "SELECT id,source_key,origin_window_key,kind FROM fresh_collection_reservations "
            "WHERE state='IN_FLIGHT' ORDER BY id"
        ).fetchall()
        for row in rows:
            key, source = row["origin_window_key"], row["source_key"]
            connection.execute(
                "UPDATE fresh_collection_reservations SET state='INTERRUPTED',closed_at=?,"
                "outcome='UNKNOWN' WHERE id=? AND state='IN_FLIGHT'", (now_utc, row["id"]),
            )
            if row["kind"] == "FIRST":
                connection.execute(
                    "UPDATE fresh_collection_dispositions SET interrupted_first=1 "
                    "WHERE window_key=? AND source_key=? AND disposition='NOT_ATTEMPTED'",
                    (key, source),
                )
            else:
                ledger = connection.execute(
                    "SELECT retry_count FROM fresh_collection_retry_ledger "
                    "WHERE source_key=? AND origin_window_key=?", (source, key),
                ).fetchone()
                if ledger and ledger["retry_count"] >= 2:
                    connection.execute(
                        "UPDATE fresh_collection_dispositions SET disposition='UNRESOLVED_TERMINAL' "
                        "WHERE window_key=? AND source_key=? AND disposition<>'FETCHED'",
                        (key, source),
                    )
            _refresh_lifecycle(connection, key)


def _refresh_lifecycle(connection: sqlite3.Connection, key: str) -> None:
    counts = connection.execute(
        "SELECT COUNT(*) AS total,"
        "SUM(disposition='FETCHED') AS fetched,"
        "SUM(disposition='NOT_ATTEMPTED') AS unattempted "
        "FROM fresh_collection_dispositions WHERE window_key=?", (key,),
    ).fetchone()
    if counts["total"] and (counts["fetched"] == counts["total"] or not counts["unattempted"]):
        connection.execute(
            "UPDATE fresh_collection_window_lifecycle SET lifecycle='TERMINAL' "
            "WHERE window_key=?", (key,),
        )


def _select_work(connection: sqlite3.Connection, current_key: str, now_utc: str,
                 limit: int, priority_origin_retry_source_key: str | None = None,
                 ) -> list[tuple[str, str, str]]:
    """Apply ordinary fairness, except for one eligible explicit origin retry."""

    candidates: list[tuple[tuple, str, str, str]] = []
    if getattr(connection, "backend", None) == "postgresql":
        with connection._cursor() as cursor:
            cursor.execute("""
                WITH candidates AS (
                    SELECT s.owner_id, s.window_key, s.source_key, s.source_order,
                           s.last_served_at, s.raw_jobs_json, s.cursor, r.next_retry_at,
                           CASE
                               WHEN s.window_key = %s AND l.lifecycle = 'OPEN'
                                    AND d.disposition = 'NOT_ATTEMPTED' THEN 'FIRST'
                               WHEN r.retry_count < 2
                                    AND d.disposition IN ('DEFERRED_SIZE','DEFERRED_TIME','FAILED') THEN 'RETRY'
                               WHEN d.disposition = 'FETCHED' AND s.state = 'fetched'
                                    AND s.raw_jobs_json IS NOT NULL THEN 'PROCESS'
                           END AS kind
                    FROM job_search.fresh_collection_sources s
                    JOIN job_search.fresh_collection_dispositions d
                      ON d.owner_id = s.owner_id AND d.window_key = s.window_key AND d.source_key = s.source_key
                    LEFT JOIN job_search.fresh_collection_window_lifecycle l
                      ON l.owner_id = s.owner_id AND l.window_key = s.window_key
                    LEFT JOIN job_search.fresh_collection_retry_ledger r
                      ON r.owner_id = s.owner_id AND r.origin_window_key = s.window_key AND r.source_key = s.source_key
                    WHERE s.owner_id = %s
                )
                SELECT c.window_key, c.source_key, c.source_order, c.last_served_at, c.kind, c.next_retry_at,
                       CASE WHEN c.kind = 'PROCESS' THEN c.raw_jobs_json END AS raw_jobs_json, c.cursor
                FROM candidates c
                WHERE c.kind = 'PROCESS' OR (
                    c.kind IN ('FIRST', 'RETRY') AND NOT EXISTS (
                        SELECT 1 FROM job_search.fresh_collection_reservations r
                        WHERE r.owner_id = c.owner_id AND r.origin_window_key = c.window_key
                          AND r.source_key = c.source_key AND r.state = 'IN_FLIGHT'
                    )
                )
            """, (current_key, connection.owner))
            for row in cursor:
                kind = row["kind"]
                due = row["next_retry_at"]
                served = row["last_served_at"]
                # The retained writer uses _utc for both timestamps. Preserve
                # its lexical comparisons, including whole-second boundaries.
                if kind == "RETRY" and due is not None and _utc(due) > now_utc:
                    continue
                if kind == "PROCESS" and row["cursor"] >= len(json.loads(row["raw_jobs_json"])):
                    continue
                rank = (0 if kind == "FIRST" and served is None else 1,
                        _utc(served) if served is not None else "", row["source_order"])
                candidates.append((rank, row["window_key"], row["source_key"], kind))
    else:
        first = connection.execute(
            "SELECT s.window_key,s.source_key,s.source_order,s.last_served_at "
            "FROM fresh_collection_sources s JOIN fresh_collection_dispositions d "
            "ON d.window_key=s.window_key AND d.source_key=s.source_key "
            "JOIN fresh_collection_window_lifecycle l ON l.window_key=s.window_key "
            "WHERE s.window_key=? AND l.lifecycle='OPEN' AND d.disposition='NOT_ATTEMPTED' "
            "AND NOT EXISTS(SELECT 1 FROM fresh_collection_reservations r "
            "WHERE r.source_key=s.source_key AND r.origin_window_key=s.window_key "
            "AND r.state='IN_FLIGHT')", (current_key,),
        ).fetchall()
        for row in first:
            served = row["last_served_at"]
            candidates.append(((0 if served is None else 1, served or "", row["source_order"]),
                               row["window_key"], row["source_key"], "FIRST"))
        retries = connection.execute(
            "SELECT s.window_key,s.source_key,s.source_order,s.last_served_at "
            "FROM fresh_collection_retry_ledger r JOIN fresh_collection_sources s "
            "ON s.window_key=r.origin_window_key AND s.source_key=r.source_key "
            "JOIN fresh_collection_dispositions d ON d.window_key=s.window_key "
            "AND d.source_key=s.source_key "
            "WHERE r.retry_count<2 AND (r.next_retry_at IS NULL OR r.next_retry_at<=?) "
            "AND d.disposition IN ('DEFERRED_SIZE','DEFERRED_TIME','FAILED') "
            "AND NOT EXISTS(SELECT 1 FROM fresh_collection_reservations a "
            "WHERE a.source_key=r.source_key AND a.origin_window_key=r.origin_window_key "
            "AND a.state='IN_FLIGHT')", (now_utc,),
        ).fetchall()
        for row in retries:
            candidates.append(((1, row["last_served_at"] or "", row["source_order"]),
                               row["window_key"], row["source_key"], "RETRY"))
        # A fetched listing with a remaining decision cursor needs no provider
        # reservation; its retained bytes and cursor remain available after a boundary.
        processing = connection.execute(
            "SELECT s.window_key,s.source_key,s.source_order,s.last_served_at,"
            "s.raw_jobs_json,s.cursor FROM fresh_collection_sources s "
            "JOIN fresh_collection_dispositions d ON d.window_key=s.window_key "
            "AND d.source_key=s.source_key WHERE d.disposition='FETCHED' "
            "AND s.state='fetched' AND s.raw_jobs_json IS NOT NULL"
        ).fetchall()
        for row in processing:
            if row["cursor"] < len(json.loads(row["raw_jobs_json"])):
                candidates.append(((1, row["last_served_at"] or "", row["source_order"]),
                                   row["window_key"], row["source_key"], "PROCESS"))
    ranked = sorted(candidates)
    if priority_origin_retry_source_key == PRIORITY_ORIGIN_RETRY_SOURCE_KEY:
        priority = next((item for item in ranked
                         if item[2] == priority_origin_retry_source_key and item[3] == "RETRY"), None)
        if priority is not None:
            ranked.remove(priority)
            ranked.insert(0, priority)
    chosen: list[tuple[str, str, str]] = []
    seen: set[str] = set()
    for _, key, source, kind in ranked:
        if source not in seen:
            chosen.append((key, source, kind))
            seen.add(source)
            if len(chosen) == limit:
                break
    return chosen


def _reserve_source(connection: sqlite3.Connection, key: str, source: str,
                    kind: str, now_utc: str, pass_id: int) -> int:
    """Commit one pair reservation and retry charge before external dispatch."""

    with connection:
        if kind == "FIRST":
            eligible = connection.execute(
                "SELECT 1 FROM fresh_collection_dispositions d "
                "JOIN fresh_collection_window_lifecycle l ON l.window_key=d.window_key "
                "WHERE d.window_key=? AND d.source_key=? "
                "AND d.disposition='NOT_ATTEMPTED' AND l.lifecycle='OPEN'", (key, source),
            ).fetchone()
            if not eligible:
                raise ValueError("FIRST_ATTEMPT_NO_LONGER_ELIGIBLE")
        elif kind == "RETRY":
            connection.execute(
                "UPDATE fresh_collection_retry_ledger SET retry_count=retry_count+1 "
                "WHERE source_key=? AND origin_window_key=? AND retry_count<2 "
                "AND (next_retry_at IS NULL OR next_retry_at<=?)",
                (source, key, now_utc),
            )
            if connection.execute("SELECT changes()").fetchone()[0] != 1:
                raise ValueError("RETRY_BUDGET_EXHAUSTED")
        else:
            raise ValueError("INVALID_ATTEMPT_KIND")
        cursor = connection.execute(
            "INSERT INTO fresh_collection_reservations"
            "(pass_id,source_key,origin_window_key,kind,state,reserved_at) "
            "VALUES (?,?,?,?,'IN_FLIGHT',?)", (pass_id, source, key, kind, now_utc),
        )
        connection.execute(
            "UPDATE fresh_collection_sources SET fetch_attempts=fetch_attempts+1,"
            "last_attempt_at=?,last_served_at=? WHERE window_key=? AND source_key=?",
            (now_utc, now_utc, key, source),
        )
        return int(cursor.lastrowid)


def _mark_dispatched(connection: sqlite3.Connection, reservation_id: int,
                     now_utc: str) -> None:
    with connection:
        connection.execute(
            "UPDATE fresh_collection_reservations SET dispatched_at=? "
            "WHERE id=? AND state='IN_FLIGHT' AND dispatched_at IS NULL",
            (now_utc, reservation_id),
        )
        if connection.execute("SELECT changes()").fetchone()[0] != 1:
            raise sqlite3.IntegrityError("DISPATCH_WITHOUT_RESERVATION")


def _finish_pass(connection: sqlite3.Connection, pass_id: int, outcome: str,
                 resolved: int, unresolved: int, now_utc: str) -> None:
    with connection:
        connection.execute(
            "UPDATE fresh_collection_passes SET outcome=?,resolved=?,unresolved=?,"
            "finished_at=? WHERE id=? AND outcome='IN_PROGRESS'",
            (outcome, resolved, unresolved, now_utc, pass_id),
        )
        if connection.execute("SELECT changes()").fetchone()[0] != 1:
            raise sqlite3.IntegrityError("PASS_ALREADY_SETTLED")


def _finish_source(connection: sqlite3.Connection, reservation_id: int, key: str,
                   source: str, kind: str, disposition: str, now_utc: str,
                   next_retry_at: str | None = None) -> None:
    if disposition not in {"FETCHED", "DEFERRED_SIZE", "DEFERRED_TIME", "FAILED",
                           "UNRESOLVED_TERMINAL"}:
        raise ValueError("INVALID_ATTEMPT_OUTCOME")
    connection.execute(
        "UPDATE fresh_collection_reservations SET state='RESOLVED',closed_at=?,outcome=? "
        "WHERE id=? AND state='IN_FLIGHT'", (now_utc, disposition, reservation_id),
    )
    if connection.execute("SELECT changes()").fetchone()[0] != 1:
        raise sqlite3.IntegrityError("RESERVATION_NOT_IN_FLIGHT")
    if kind == "FIRST" and disposition in {"DEFERRED_SIZE", "DEFERRED_TIME", "FAILED"}:
        connection.execute(
            "INSERT INTO fresh_collection_retry_ledger"
            "(source_key,origin_window_key,retry_count,next_retry_at) VALUES (?,?,0,?)",
            (source, key, next_retry_at),
        )
    elif kind == "RETRY":
        connection.execute(
            "UPDATE fresh_collection_retry_ledger SET next_retry_at=? "
            "WHERE source_key=? AND origin_window_key=?",
            (next_retry_at, source, key),
        )
    if disposition != "FETCHED":
        row = connection.execute(
            "SELECT retry_count FROM fresh_collection_retry_ledger "
            "WHERE source_key=? AND origin_window_key=?", (source, key),
        ).fetchone()
        if row and row["retry_count"] >= 2:
            disposition = "UNRESOLVED_TERMINAL"
    connection.execute(
        "UPDATE fresh_collection_dispositions SET disposition=?,interrupted_first=0 "
        "WHERE window_key=? AND source_key=?", (disposition, key, source),
    )
    _refresh_lifecycle(connection, key)


def _window_summary(connection: sqlite3.Connection, key: str, now_utc: str) -> dict:
    rows = connection.execute(
        "SELECT d.source_key,d.disposition,d.interrupted_first,l.lifecycle "
        "FROM fresh_collection_dispositions d JOIN fresh_collection_window_lifecycle l "
        "ON l.window_key=d.window_key WHERE d.window_key=?", (key,),
    ).fetchall()
    counts = {name: sum(row["disposition"] == name for row in rows) for name in _DISPOSITIONS}
    lifecycle = rows[0]["lifecycle"] if rows else "OPEN"
    fetched = counts["FETCHED"]
    coverage = "COVERAGE_COMPLETE" if rows and fetched == len(rows) else (
        "COVERAGE_PARTIAL" if fetched else "COVERAGE_NONE")
    terminal = counts["NOT_ATTEMPTED"] if lifecycle == "TERMINAL" else 0
    interrupted = (sum(row["disposition"] == "NOT_ATTEMPTED" and row["interrupted_first"]
                       for row in rows) if lifecycle == "OPEN" else 0)
    other = counts["NOT_ATTEMPTED"] - terminal - interrupted
    first_eligible = other + interrupted if lifecycle == "OPEN" else 0
    retry_eligible = connection.execute(
        "SELECT COUNT(*) FROM fresh_collection_retry_ledger r "
        "JOIN fresh_collection_dispositions d ON d.window_key=r.origin_window_key "
        "AND d.source_key=r.source_key WHERE r.origin_window_key=? AND r.retry_count<2 "
        "AND d.disposition IN ('DEFERRED_SIZE','DEFERRED_TIME','FAILED') "
        "AND (r.next_retry_at IS NULL OR r.next_retry_at<=?) "
        "AND NOT EXISTS(SELECT 1 FROM fresh_collection_reservations a "
        "WHERE a.source_key=r.source_key AND a.origin_window_key=r.origin_window_key "
        "AND a.state='IN_FLIGHT')", (key, now_utc),
    ).fetchone()[0]
    return {"lifecycle": lifecycle, "coverage": coverage, "disposition_counts": counts,
            "not_attempted_terminal": terminal,
            "not_attempted_interrupted_first": interrupted,
            "not_attempted_other": other, "first_eligible": first_eligible,
            "retry_eligible": retry_eligible,
            "disposition_total": len(rows)}


def run_fresh_window(
    connection: sqlite3.Connection,
    sources: list[MonitoredSource],
    settings: AppSettings,
    *,
    now: datetime,
    preview: bool = False,
    limits: CollectionLimits = CollectionLimits(),
    adapter_loader: Callable = get_adapter,
    manifest_raw: bytes | None = None,
    manifest_sha256: str = MANIFEST_SHA256,
    invocation_deadline: float | None = None,
    priority_origin_retry_source_key: str | None = None,
) -> WindowReport:
    """Run one bounded serial slice; retained cursors own later continuation."""

    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("timezone-aware clock required")
    if preview:
        copy = sqlite3.connect(":memory:")
        copy.row_factory = sqlite3.Row
        copy.execute("PRAGMA foreign_keys=ON")
        try:
            connection.backup(copy)
            # Preview may inspect a pre-install schema; this changes only copy.
            copy.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
            report = run_fresh_window(
                copy, sources, settings, now=now, limits=limits,
                adapter_loader=adapter_loader, manifest_raw=manifest_raw,
                manifest_sha256=manifest_sha256,
                invocation_deadline=invocation_deadline,
                priority_origin_retry_source_key=priority_origin_retry_source_key,
            )
            report.preview = True
            return report
        finally:
            copy.close()

    raw = manifest_raw if manifest_raw is not None else MANIFEST.read_bytes()
    ordered = _selected(sources, _read_manifest(raw, manifest_sha256))
    if (priority_origin_retry_source_key == PRIORITY_ORIGIN_RETRY_SOURCE_KEY
            and len(ordered) != 34):
        raise ValueError("PRIORITY_REQUIRES_FULL_ENABLED_SET")
    selection_sha = _sha(_canonical([_source_key(source) for _, source in ordered]))
    current_key = f"{current_window_key(now)}:{selection_sha[:12]}"
    selected_by_key = {_source_key(source): source for _, source in ordered}
    started = time.monotonic()
    outer_deadline = min(started + limits.seconds, invocation_deadline or float("inf"))
    cleanup_margin = min(0.5, max(0.1, limits.seconds * 0.1))
    work_deadline = outer_deadline - cleanup_margin
    now_utc = _utc(now)
    with connection:
        source_ids = sync_configured_sources(connection, [source for _, source in ordered])
        connection.execute(
            "INSERT OR IGNORE INTO fresh_collection_windows(window_key,manifest_sha256,selected_sha256) VALUES (?,?,?)",
            (current_key, manifest_sha256, selection_sha),
        )
        row = connection.execute(
            "SELECT manifest_sha256,selected_sha256 FROM fresh_collection_windows WHERE window_key=?", (current_key,),
        ).fetchone()
        if (row["manifest_sha256"], row["selected_sha256"]) != (manifest_sha256, selection_sha):
            raise ValueError("WINDOW_IDENTITY_CONFLICT")
        for order, source in ordered:
            connection.execute(
                "INSERT OR IGNORE INTO fresh_collection_sources(window_key,source_key,source_order,monitored_source_id) "
                "VALUES (?,?,?,?)",
                (current_key, _source_key(source), order, source_ids[source]),
            )

    _prepare_lifecycle(connection, current_key, ordered, now_utc,
                       manifest_sha256, selection_sha)
    _close_interrupted(connection, now_utc)
    work = _select_work(connection, current_key, now_utc, limits.sources,
                        priority_origin_retry_source_key)
    if work and time.monotonic() >= work_deadline:
        raise TimeoutError("FRESH_COLLECTION_PRE_WORK_DEADLINE")
    with connection:
        pass_id = connection.execute(
            "INSERT INTO fresh_collection_passes(current_window_key,started_at,outcome) "
            "VALUES (?,?,'IN_PROGRESS')", (current_key, now_utc),
        ).lastrowid
    report = WindowReport(current_key, manifest_sha256, False)
    rows = [
        (connection.execute(
            "SELECT * FROM fresh_collection_sources WHERE window_key=? AND source_key=?",
            (key, source_key),
        ).fetchone(), kind)
        for key, source_key, kind in work
    ]
    remaining = limits.decisions
    current_source_key = ""
    last_request_started: float | None = None
    pass_resolved = 0
    pass_unresolved = 0

    def reserve_attempt() -> None:
        with connection:
            connection.execute(
                "INSERT INTO fresh_collection_http_attempts(window_key,source_key) VALUES (?,?)",
                (key, current_source_key),
            )

    for position, (row, kind) in enumerate(rows):
        if time.monotonic() >= work_deadline or remaining <= 0:
            if report.sources == 0 and work:
                raise TimeoutError("FRESH_COLLECTION_PRE_WORK_DEADLINE")
            break
        key = row["window_key"]
        source_key = row["source_key"]
        current_source_key = source_key
        source = selected_by_key[source_key]
        report.sources += 1
        adapter = adapter_loader(source.ats)
        raw_jobs_json = row["raw_jobs_json"]
        fetched_complete = bool(row["fetch_complete"])
        fetch_metadata = json.loads(row["counters_json"])
        page_count = int(fetch_metadata.get("pages", 0))
        response_bytes = int(fetch_metadata.get("response_bytes", 0))
        source_http_attempts = int(fetch_metadata.get("http_attempts", 0))
        previous_raw_count = len(json.loads(raw_jobs_json)) if raw_jobs_json is not None else 0
        paged = source.ats == "smartrecruiters" and hasattr(adapter, "fetch_page")
        if kind in {"FIRST", "RETRY"}:
            reservation_id = _reserve_source(connection, key, source_key, kind, now_utc,
                                             int(pass_id))
            verification_limits = _ats_fetch_limits(source)
            budget = HttpBudget(
                max_attempts=min(limits.http_attempts - report.http_attempts,
                                 verification_limits.max_http_attempts),
                deadline=work_deadline,
                max_response_bytes=min(limits.response_bytes, verification_limits.max_response_bytes),
                max_pages=verification_limits.max_pages,
                timeout_seconds=limits.request_seconds,
                gap_seconds=limits.request_gap_seconds,
                reserve_attempt=reserve_attempt,
                last_started=last_request_started,
            )
            try:
                with bounded_transport(budget):
                    if paged:
                        retained = json.loads(raw_jobs_json) if raw_jobs_json is not None else []
                        offset = int(fetch_metadata.get("page_offset", 0))
                        total = fetch_metadata.get("expected_total")
                        prior_pages = page_count
                        prior_bytes = response_bytes
                        prior_attempts = source_http_attempts
                        listing_incomplete = False
                        dispatched = False
                        while True:
                            if not dispatched:
                                _mark_dispatched(connection, reservation_id, now_utc)
                                dispatched = True
                            page, observed_total, _, _ = adapter.fetch_page(source, offset)
                            if time.monotonic() >= budget.deadline:
                                raise FetchBudgetExceeded("Collection time ceiling reached", error_type="time_budget_exhausted")
                            if not isinstance(page, list) or any(not isinstance(job, dict) for job in page):
                                raise ValueError("INVALID_FETCH_RESULT")
                            if total is not None and total != observed_total:
                                raise ValueError("SOURCE_TOTAL_CHANGED")
                            total = observed_total
                            if not page and offset < total:
                                raise ValueError("EMPTY_NONTERMINAL_PAGE")
                            retained.extend(page)
                            offset += 100
                            raw_jobs_json = _canonical(retained).decode("utf-8")
                            terminal_page = offset >= total
                            listing_incomplete = terminal_page and len(retained) != total
                            fetched_complete = terminal_page and not listing_incomplete
                            page_count = prior_pages + budget.successful_pages
                            response_bytes = prior_bytes + budget.response_bytes
                            source_http_attempts = prior_attempts + budget.attempts
                            fetch_metadata.update({
                                "paged": True, "page_offset": offset, "expected_total": total,
                                "pages": page_count, "response_bytes": response_bytes,
                                "http_attempts": source_http_attempts,
                            })
                            if time.monotonic() >= budget.deadline:
                                raise FetchBudgetExceeded("Collection time ceiling reached", error_type="time_budget_exhausted")
                            with connection:
                                connection.execute(
                                    "UPDATE fresh_collection_sources SET raw_jobs_json=?,raw_sha256=?,fetch_complete=?,"
                                    "state=?,next_retry_at=NULL,reason_code=?,counters_json=? "
                                    "WHERE window_key=? AND source_key=?",
                                    (raw_jobs_json, _sha(raw_jobs_json.encode()), int(fetched_complete),
                                     "review" if listing_incomplete else "fetched" if fetched_complete else "pending",
                                     "incomplete_listing" if listing_incomplete else None,
                                     json.dumps(fetch_metadata),
                                     key, source_key),
                                )
                            report.fetched += len(page)
                            if terminal_page:
                                break
                    else:
                        _mark_dispatched(connection, reservation_id, now_utc)
                        fetched = adapter.fetch_raw_jobs(source)
                        if time.monotonic() >= budget.deadline:
                            raise FetchBudgetExceeded("Collection time ceiling reached", error_type="time_budget_exhausted")
                        if not isinstance(fetched.raw_jobs, list) or any(not isinstance(job, dict) for job in fetched.raw_jobs):
                            raise ValueError("INVALID_FETCH_RESULT")
                        raw_jobs_json = _canonical(fetched.raw_jobs).decode("utf-8")
                        fetched_complete = bool(fetched.complete)
                        page_count = budget.successful_pages
                        response_bytes = budget.response_bytes
                        source_http_attempts = budget.attempts
                if not paged and time.monotonic() >= budget.deadline:
                    raise FetchBudgetExceeded("Collection time ceiling reached", error_type="time_budget_exhausted")
                with connection:
                    connection.execute(
                        "UPDATE fresh_collection_sources SET raw_jobs_json=?,raw_sha256=?,fetch_complete=?,"
                        "state=?,next_retry_at=NULL,reason_code=?,counters_json=? "
                        "WHERE window_key=? AND source_key=?",
                        (raw_jobs_json, _sha(raw_jobs_json.encode()), int(fetched_complete),
                         "review" if paged and listing_incomplete else "fetched",
                         "incomplete_listing" if paged and listing_incomplete else None,
                         json.dumps(fetch_metadata if paged else {
                             "pages": page_count, "response_bytes": response_bytes,
                             "http_attempts": source_http_attempts}), key, source_key),
                    )
                    _finish_source(connection, reservation_id, key, source_key, kind,
                                   "FETCHED" if fetched_complete else "UNRESOLVED_TERMINAL",
                                   now_utc)
                if fetched_complete:
                    pass_resolved += 1
                else:
                    pass_unresolved += 1
                if paged and listing_incomplete:
                    report.reason_codes.append("incomplete_listing")
                if not paged:
                    report.fetched += len(json.loads(raw_jobs_json)) - previous_raw_count
            except Exception as exc:
                last_request_started = budget.last_started
                report.http_attempts += budget.attempts
                reason = exc.error_type if isinstance(exc, AdapterError) else "fetch_or_shape_failed"
                latest = connection.execute(
                    "SELECT counters_json FROM fresh_collection_sources WHERE window_key=? AND source_key=?",
                    (key, source_key),
                ).fetchone()
                failure_meta = json.loads(latest["counters_json"])
                failures = int(failure_meta.get("failures", 0))
                if isinstance(exc, FetchBudgetExceeded):
                    next_retry, state = None, "pending"
                elif failures == 0:
                    next_retry, state = _utc(now + timedelta(hours=1)), "pending"
                else:
                    next_retry, state = None, "review"
                if not isinstance(exc, FetchBudgetExceeded):
                    failure_meta["failures"] = failures + 1
                    failure_meta.setdefault("first_failure_at", now_utc)
                disposition = (
                    "DEFERRED_SIZE" if isinstance(exc, FetchBudgetExceeded)
                    and reason in {"response_too_large", "page_budget_exhausted"} else
                    "DEFERRED_TIME" if isinstance(exc, FetchBudgetExceeded) else "FAILED"
                )
                with connection:
                    connection.execute(
                        "UPDATE fresh_collection_sources SET state=?,next_retry_at=?,reason_code=?,counters_json=? "
                        "WHERE window_key=? AND source_key=?",
                        (state, next_retry, reason, json.dumps(failure_meta), key, source_key),
                    )
                    _finish_source(connection, reservation_id, key, source_key, kind,
                                   disposition, now_utc, next_retry)
                pass_unresolved += 1
                if not isinstance(exc, FetchBudgetExceeded):
                    report.failed += 1
                report.reason_codes.append(reason)
                continue
            last_request_started = budget.last_started
            report.http_attempts += budget.attempts
        else:
            with connection:
                connection.execute(
                    "UPDATE fresh_collection_sources SET last_served_at=? WHERE window_key=? AND source_key=?",
                    (now_utc, key, source_key),
                )
        raw_jobs = json.loads(raw_jobs_json)
        cursor = int(row["cursor"])
        quota = min(remaining, math.ceil(limits.decisions / len(rows)))
        stop = min(len(raw_jobs), cursor + quota)
        for index in range(cursor, stop):
            if time.monotonic() >= work_deadline:
                break
            raw_job = raw_jobs[index]
            report.candidates += 1
            remaining -= 1
            try:
                job = adapter.normalize_job(raw_job, source)
            except (AdapterError, ValueError, TypeError):
                with connection:
                    _advance(connection, key, source_key, index + 1, "normalization_review")
                report.review += 1
                continue
            extraction = job.posting_extraction
            if (not job.source_job_id or not job.description_text or extraction is None
                    or not extraction.valid_for(job.raw_source_json)
                    or "description_unavailable" in extraction.review_reasons):
                with connection:
                    _advance(connection, key, source_key, index + 1, "quality_review")
                report.review += 1
                continue
            report.eligible += 1
            try:
                verified = _retained_verification(
                    source, job, raw_jobs, adapter, fetched_complete, page_count,
                    response_bytes, source_http_attempts, now,
                )
            except (ValueError, TypeError, AttributeError):
                verified = False
            try:
                with connection:
                    outcome = persist_normalized_job(
                        connection, job, source, int(row["monitored_source_id"]), None, settings,
                    )
                    decision = (
                        "verified_new" if verified else
                        "unsupported_new" if source.source_kind is SourceKind.AGGREGATOR else "new_review"
                    ) if outcome.canonical_jobs_created else "deduped"
                    _advance(connection, key, source_key, index + 1, decision,
                             outcome.internal_job_id, outcome.job_source_id)
            except sqlite3.Error:
                with connection:
                    connection.execute(
                        "UPDATE fresh_collection_sources SET state='review',reason_code='persistence_failed' "
                        "WHERE window_key=? AND source_key=?",
                        (key, source_key),
                    )
                report.failed += 1
                report.reason_codes.append("persistence_failed")
                break
            report.canonical_decisions += 1
            if outcome.canonical_jobs_created:
                if verified:
                    report.verified_new_unique += 1
                elif source.source_kind is SourceKind.AGGREGATOR:
                    report.unsupported += 1
                else:
                    report.review += 1
            else:
                report.deduped += 1
        current = connection.execute(
            "SELECT cursor,state FROM fresh_collection_sources WHERE window_key=? AND source_key=?",
            (key, source_key),
        ).fetchone()
        if kind == "PROCESS" and current["cursor"] > cursor:
            # Retained decision work is a successful pass attempt even though it
            # requires no new provider fetch or retry reservation.
            pass_resolved += 1
        if current["state"] == "fetched" and current["cursor"] >= len(raw_jobs):
            with connection:
                connection.execute(
                    "UPDATE fresh_collection_sources SET state=?,reason_code=? WHERE window_key=? AND source_key=?",
                    ("complete" if fetched_complete else "review",
                     None if fetched_complete else "incomplete_listing", key, source_key),
                )
        if remaining <= 0:
            break

    final = connection.execute(
        "SELECT state,raw_jobs_json,cursor FROM fresh_collection_sources WHERE window_key=?", (current_key,),
    ).fetchall()
    report.deferred_sources = sum(item["state"] == "pending" for item in final)
    report.deferred_candidates = sum(
        max(0, len(json.loads(item["raw_jobs_json"])) - int(item["cursor"]))
        for item in final if item["raw_jobs_json"] is not None
    )
    with connection:
        _refresh_lifecycle(connection, current_key)
    summary = _window_summary(connection, current_key, now_utc)
    report.lifecycle = summary["lifecycle"]
    report.coverage = summary["coverage"]
    report.disposition_counts = summary["disposition_counts"]
    report.not_attempted_terminal = summary["not_attempted_terminal"]
    report.not_attempted_interrupted_first = summary["not_attempted_interrupted_first"]
    report.not_attempted_other = summary["not_attempted_other"]
    report.first_eligible = summary["first_eligible"]
    report.retry_eligible = summary["retry_eligible"]
    report.complete = report.coverage == "COVERAGE_COMPLETE" and bool(final) and all(
        item["state"] == "complete" for item in final)
    report.pass_outcome = (
        "PASS_COMPLETE" if pass_resolved and not pass_unresolved else
        "PASS_PARTIAL" if pass_resolved and pass_unresolved else
        "TOTAL_FAILURE" if pass_unresolved else "NO_WORK"
    )
    _finish_pass(connection, int(pass_id), report.pass_outcome,
                 pass_resolved, pass_unresolved, now_utc)
    report.window_summaries = {
        row["window_key"]: _window_summary(connection, row["window_key"], now_utc)
        for row in connection.execute(
            "SELECT window_key FROM fresh_collection_window_lifecycle ORDER BY window_key"
        ).fetchall()
    }
    with connection:
        connection.execute(
            "UPDATE fresh_collection_windows SET status=? WHERE window_key=?",
            ("complete" if report.complete else "review" if any(item["state"] == "review" for item in final)
             else "pending", current_key),
        )
    return report


def _advance(connection: sqlite3.Connection, window_key: str, source_key: str,
             cursor: int, decision: str, canonical_job_id: int | None = None,
             job_source_id: int | None = None) -> None:
    connection.execute(
        "INSERT INTO fresh_collection_decisions(window_key,source_key,raw_index,outcome,reason_code,"
        "canonical_job_id,job_source_id) VALUES (?,?,?,?,?,?,?)",
        (window_key, source_key, cursor - 1, decision,
         decision if decision.endswith("review") else None, canonical_job_id, job_source_id),
    )
    connection.execute(
        "UPDATE fresh_collection_sources SET cursor=?,reason_code="
        "CASE WHEN reason_code='incomplete_listing' THEN reason_code ELSE COALESCE(?,reason_code) END "
        "WHERE window_key=? AND source_key=? AND cursor=?",
        (cursor, decision if decision.endswith("review") else None,
         window_key, source_key, cursor - 1),
    )
    if connection.execute("SELECT changes()").fetchone()[0] != 1:
        raise sqlite3.IntegrityError("COLLECTION_CURSOR_CONFLICT")


def _retained_verification(source: MonitoredSource, job, raw_jobs: list[dict], adapter,
                           complete: bool, page_count: int, response_bytes: int,
                           http_attempts: int, now: datetime) -> bool:
    if source.source_kind not in {SourceKind.ATS_API, SourceKind.ATS_PUBLIC_FEED}:
        return False
    if not complete or not http_attempts or not response_bytes:
        return False
    limits = _ats_fetch_limits(source)
    response = AtsFeedResponse(
        ats_name=source.ats or "", source_identifier=source.identifier,
        raw_jobs=tuple(raw_jobs), successful=True, complete=True, truncated=False,
        limits_applied=limits, page_count=page_count,
        response_bytes=response_bytes, http_request_count=http_attempts,
    )
    observed = verify_source(
        CanonicalJobIdentity("candidate", source.company_name, job.job_title),
        VerificationSource(f"{source.identifier}:{job.source_job_id}", source, job.source_job_id),
        job.description_text,
        adapter_loader=lambda _ats: adapter,
        ats_fetcher=lambda _source, _limits: response,
        clock=lambda: now,
    )
    return observed.outcome in {
        SourceVerificationOutcome.MATCHING_UNCHANGED,
        SourceVerificationOutcome.MATCHING_CHANGED,
    }
