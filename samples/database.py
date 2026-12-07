"""SQLite initialization and low-level connection helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from job_search.app.db.operations import resolve_database_path


DEFAULT_DB_PATH = resolve_database_path()
SCHEMA_PATH = Path(__file__).with_name("schema.sql")


class NativeConnection:
    """One scoped lease from an explicitly supplied store, never a new pool.

    Entering returns the native session; leaving settles its transaction.
    Closing an entered handle rolls it back. The supplying caller owns the pool.
    """

    backend = "postgresql"

    def __init__(self, store):
        self.store, self._scope, self._closed = store, None, False

    def __enter__(self):
        if self._closed or self._scope is not None:
            raise RuntimeError("NATIVE_CONNECTION_SCOPE_INVALID")
        scope = self.store.transaction()
        session = scope.__enter__()
        self._scope = scope
        return session

    def __exit__(self, kind, value, traceback):
        if self._scope is None:
            raise RuntimeError("NATIVE_CONNECTION_SCOPE_INVALID")
        scope, self._scope = self._scope, None
        return scope.__exit__(kind, value, traceback)

    def close(self):
        scope, self._scope = self._scope, None
        self._closed = True
        if scope is not None:
            error = RuntimeError("NATIVE_CONNECTION_CLOSED_BEFORE_COMMIT")
            scope.__exit__(type(error), error, None)


def _native_store(value):
    if isinstance(value, (str, Path)):
        return None
    from .pg_store import PgStore
    if not isinstance(value, PgStore):
        raise ValueError("EXPLICIT_NATIVE_STORE_OR_SQLITE_PATH_REQUIRED")
    return value


def connect(db_path: Path | str = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """Open a SQLite connection with foreign keys enabled."""
    store = _native_store(db_path)
    if store is not None:
        return NativeConnection(store)
    if isinstance(db_path, str) and db_path.lower().startswith(("postgresql:", "postgres:")):
        raise ValueError("EXPLICIT_NATIVE_STORE_REQUIRED")
    import sqlite3

    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
    except BaseException as error:
        _close_after_error(connection, error)
        raise
    return connection


def _close_after_error(connection: sqlite3.Connection, error: BaseException) -> None:
    try:
        connection.close()
    except BaseException as close_error:
        backend = "PostgreSQL" if getattr(connection, "backend", None) == "postgresql" else "SQLite"
        error.add_note(f"{backend} connection close also failed: {type(close_error).__name__}")


@contextmanager
def owned_connection(db_path: Path | str = DEFAULT_DB_PATH) -> Iterator[sqlite3.Connection]:
    """Keep transaction handling and connection ownership in one scope."""

    connection = connect(db_path)
    try:
        with connection as active_connection:
            yield active_connection
    except BaseException as error:
        _close_after_error(connection, error)
        raise
    else:
        connection.close()


def init_db(db_path: Path | str = DEFAULT_DB_PATH) -> None:
    """Create all Phase A tables if they do not already exist."""

    store = _native_store(db_path)
    if store is not None:
        with store.transaction(snapshot=True) as session:
            session.require_schema()
        return
    schema = SCHEMA_PATH.read_text(encoding="utf-8")
    with owned_connection(db_path) as connection:
        _sync_current_baseline(connection)
        connection.executescript(schema)
        _sync_current_baseline(connection)


def _sync_current_baseline(connection: sqlite3.Connection) -> None:
    """Apply tiny dev-baseline additions without introducing a migration framework."""
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return

    _sync_resume_selection_baseline(connection)
    table = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'job_analyses'").fetchone()
    if table is None:
        return
    columns = {row["name"] for row in connection.execute("PRAGMA table_info(job_analyses)")}
    if "application_action" not in columns:
        connection.execute("ALTER TABLE job_analyses ADD COLUMN application_action TEXT NOT NULL DEFAULT 'CONSIDER'")
    _sync_compensation_baseline(connection)
    _sync_enrichment_baseline(connection)
    _sync_application_document_baseline(connection)
    _sync_email_job_message_baseline(connection)
    _sync_gmail_intake_backlog_baseline(connection)


def _sync_resume_selection_baseline(connection: sqlite3.Connection) -> None:
    """Add the accepted binding schema identity to legacy selection stores."""
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return
    import sqlite3

    table = connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'resume_selection_evidence_bindings'"
    ).fetchone()
    if table is None:
        return
    columns = {row["name"] for row in connection.execute("PRAGMA table_info(resume_selection_evidence_bindings)")}
    if "binding_schema_version" in columns:
        return

    from job_search.app.models.resume_selection import EVIDENCE_SCHEMA_VERSION, EvidenceBindingEnvelope
    from job_search.app.services.resume_selection_validation import validate_binding_envelope

    rows = connection.execute(
        """
        SELECT canonical_job_id, interpretation_id, posting_identity_hash, job_source_id,
               source_binding_hash, source_verification_id, job_analysis_id, analysis_input_hash,
               binding_envelope_sha256, bound_at,
               interpretation.interpretation_content_sha256
        FROM resume_selection_evidence_bindings AS binding
        LEFT JOIN resume_selection_interpretations AS interpretation ON interpretation.id = binding.interpretation_id
        ORDER BY binding.id
        """
    ).fetchall()
    try:
        for row in rows:
            validate_binding_envelope(
                EvidenceBindingEnvelope(
                    EVIDENCE_SCHEMA_VERSION,
                    int(row["canonical_job_id"]),
                    row["interpretation_content_sha256"],
                    row["posting_identity_hash"],
                    int(row["job_source_id"]),
                    row["source_binding_hash"],
                    int(row["source_verification_id"]),
                    int(row["job_analysis_id"]) if row["job_analysis_id"] is not None else None,
                    row["analysis_input_hash"],
                    row["bound_at"],
                    row["binding_envelope_sha256"],
                )
            )
    except (KeyError, TypeError, ValueError):
        raise sqlite3.IntegrityError("RESUME_SELECTION_BINDING_SCHEMA_MIGRATION_UNSAFE") from None

    connection.execute(
        "ALTER TABLE resume_selection_evidence_bindings "
        f"ADD COLUMN binding_schema_version TEXT NOT NULL DEFAULT '{EVIDENCE_SCHEMA_VERSION}'"
    )


def _sync_compensation_baseline(connection: sqlite3.Connection) -> None:
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS compensation_overrides (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            canonical_job_id INTEGER NOT NULL,
            compensation_min REAL,
            compensation_max REAL,
            currency TEXT NOT NULL DEFAULT 'USD',
            compensation_basis TEXT NOT NULL DEFAULT 'annual' CHECK (compensation_basis IN ('base', 'OTE', 'hourly', 'annual', 'unknown')),
            source_type TEXT NOT NULL CHECK (source_type IN ('POSTED_VERIFIED')),
            source_url TEXT NOT NULL,
            source_note TEXT NOT NULL,
            confidence TEXT CHECK (confidence IN ('HIGH', 'MEDIUM', 'LOW') OR confidence IS NULL),
            active INTEGER NOT NULL DEFAULT 1,
            verified_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (canonical_job_id) REFERENCES canonical_jobs (internal_job_id)
        )
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS idx_compensation_overrides_job ON compensation_overrides (canonical_job_id, active, source_type)")
    connection.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_compensation_overrides_active_verified_job ON compensation_overrides (canonical_job_id, source_type) WHERE active = 1")


def _sync_enrichment_baseline(connection: sqlite3.Connection) -> None:
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS data_conflicts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_type TEXT NOT NULL,
            entity_id INTEGER NOT NULL,
            field_name TEXT NOT NULL,
            current_value TEXT,
            conflicting_value TEXT,
            accepted_source TEXT,
            conflicting_source TEXT,
            detected_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            resolution_status TEXT NOT NULL DEFAULT 'OPEN' CHECK (resolution_status IN ('OPEN', 'ACCEPTED_CURRENT', 'ACCEPTED_CONFLICT', 'IGNORED', 'RESOLVED')),
            note TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            UNIQUE (entity_type, entity_id, field_name, conflicting_source, conflicting_value)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS company_aliases (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_id INTEGER NOT NULL,
            alias TEXT NOT NULL,
            source_type TEXT NOT NULL DEFAULT 'manual',
            source_note TEXT,
            active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (company_id) REFERENCES companies (id),
            UNIQUE (company_id, alias)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS company_industries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_id INTEGER NOT NULL,
            primary_industry TEXT NOT NULL,
            secondary_industry TEXT,
            source_type TEXT NOT NULL,
            source_url TEXT,
            source_note TEXT,
            confidence TEXT CHECK (confidence IN ('HIGH', 'MEDIUM', 'LOW') OR confidence IS NULL),
            active INTEGER NOT NULL DEFAULT 1,
            verified_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (company_id) REFERENCES companies (id)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS job_relationships (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            canonical_job_id_a INTEGER NOT NULL,
            canonical_job_id_b INTEGER NOT NULL,
            relationship_type TEXT NOT NULL CHECK (relationship_type IN ('SAME_POSTING', 'REPOST', 'RELATED_OPENING', 'POSSIBLE_DUPLICATE', 'DISTINCT_CONFIRMED')),
            confidence TEXT NOT NULL CHECK (confidence IN ('HIGH', 'MEDIUM', 'LOW')),
            evidence_summary TEXT NOT NULL,
            active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            resolved_at TEXT,
            CHECK (canonical_job_id_a <> canonical_job_id_b),
            FOREIGN KEY (canonical_job_id_a) REFERENCES canonical_jobs (internal_job_id),
            FOREIGN KEY (canonical_job_id_b) REFERENCES canonical_jobs (internal_job_id),
            UNIQUE (canonical_job_id_a, canonical_job_id_b, relationship_type)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS foundrole_enrichments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            canonical_job_id INTEGER,
            provider_job_id TEXT NOT NULL,
            provider_url TEXT,
            raw_company_name TEXT,
            normalized_company_name TEXT,
            title TEXT,
            location TEXT,
            work_arrangement TEXT,
            salary_min REAL,
            salary_max REAL,
            estimated_salary_min REAL,
            estimated_salary_max REAL,
            industry TEXT,
            company_size TEXT,
            company_rating REAL,
            ghost_grade TEXT,
            captured_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            raw_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (canonical_job_id) REFERENCES canonical_jobs (internal_job_id),
            UNIQUE (provider_job_id)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS document_sync_manifest (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            relative_path TEXT NOT NULL UNIQUE,
            drive_path TEXT NOT NULL,
            onedrive_path TEXT NOT NULL,
            file_size INTEGER,
            sha256 TEXT,
            drive_modified_at TEXT,
            onedrive_modified_at TEXT,
            last_successful_sync_at TEXT,
            last_direction TEXT,
            sync_state TEXT NOT NULL CHECK (sync_state IN ('SYNCED', 'NEW_ON_DRIVE', 'CHANGED_ON_DRIVE', 'CONFLICT', 'MISSING_DRIVE', 'MISSING_ONEDRIVE', 'ERROR')),
            document_role TEXT CHECK (document_role IN ('RESUME', 'COVER_LETTER', 'APPLICATION_ANSWERS', 'INTERVIEW_NOTES', 'OTHER') OR document_role IS NULL),
            error_summary TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        )
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS idx_company_aliases_alias ON company_aliases (alias, active)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_company_industries_company ON company_industries (company_id, active)")
    connection.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_company_industries_active_company ON company_industries (company_id) WHERE active = 1")
    rel_cols = {row["name"] for row in connection.execute("PRAGMA table_info(job_relationships)")}
    if "updated_at" not in rel_cols:
        connection.execute("ALTER TABLE job_relationships ADD COLUMN updated_at TEXT")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_job_relationships_a ON job_relationships (canonical_job_id_a, active, relationship_type)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_job_relationships_b ON job_relationships (canonical_job_id_b, active, relationship_type)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_data_conflicts_entity ON data_conflicts (entity_type, entity_id, resolution_status)")


def _sync_application_document_baseline(connection: sqlite3.Connection) -> None:
    """Add document provenance and bridge-run observability to existing databases."""
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return

    table = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'applications'").fetchone()
    if table is None:
        return
    columns = {row["name"] for row in connection.execute("PRAGMA table_info(applications)")}
    additions = {
        "resume_sha256": "TEXT",
        "resume_verified_at": "TEXT",
        "cover_letter_draft_path": "TEXT",
        "cover_letter_final_path": "TEXT",
        "cover_letter_final_sha256": "TEXT",
        "cover_letter_final_detected_at": "TEXT",
        "cover_letter_state": "TEXT NOT NULL DEFAULT 'UNKNOWN' CHECK (cover_letter_state IN ('UNKNOWN', 'DRAFT', 'FINAL_PDF', 'NOT_REQUESTED', 'NOT_ACCEPTED'))",
        "cover_letter_state_source": "TEXT",
        "cover_letter_state_updated_at": "TEXT",
        "verified_company_website_url": "TEXT",
        "verified_company_website_source": "TEXT",
        "verified_company_website_at": "TEXT",
        "verified_careers_page_url": "TEXT",
        "verified_careers_page_source": "TEXT",
        "verified_careers_page_at": "TEXT",
        "application_confirmation_source": "TEXT",
        "current_copy_state": "TEXT NOT NULL DEFAULT 'UNKNOWN' CHECK (current_copy_state IN ('UNKNOWN', 'DRAFT', 'GENERATED', 'TECHNICALLY_READY', 'APPROVED', 'FAILED'))",
    }
    for name, column_type in additions.items():
        if name not in columns:
            connection.execute(f"ALTER TABLE applications ADD COLUMN {name} {column_type}")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS document_bridge_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL UNIQUE,
            started_at TEXT NOT NULL,
            completed_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'BLOCKED', 'FAILED')),
            files_discovered INTEGER NOT NULL DEFAULT 0,
            files_copied INTEGER NOT NULL DEFAULT 0,
            already_current INTEGER NOT NULL DEFAULT 0,
            registrations_added INTEGER NOT NULL DEFAULT 0,
            applications_marked_applied INTEGER NOT NULL DEFAULT 0,
            unmatched INTEGER NOT NULL DEFAULT 0,
            conflicts INTEGER NOT NULL DEFAULT 0,
            errors INTEGER NOT NULL DEFAULT 0,
            oldest_pending_modified_at TEXT,
            summary_json TEXT NOT NULL DEFAULT '{}'
        )
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS idx_document_bridge_runs_completed ON document_bridge_runs (completed_at)")


def _sync_email_job_message_baseline(connection: sqlite3.Connection) -> None:
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS email_job_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            provider TEXT NOT NULL DEFAULT 'unknown',
            transport TEXT NOT NULL DEFAULT 'unknown',
            mailbox_scope TEXT,
            stable_message_id TEXT NOT NULL UNIQUE,
            internet_message_id TEXT,
            received_at TEXT,
            sender_email TEXT,
            sender_name TEXT,
            subject TEXT,
            message_classification TEXT NOT NULL CHECK (message_classification IN ('AUTOMATED_JOB_ALERT', 'RECRUITER_OUTREACH', 'MULTI_JOB_DIGEST', 'OTHER', 'UNKNOWN')),
            processed_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            processing_status TEXT NOT NULL CHECK (processing_status IN ('PROCESSED', 'NO_JOB_FOUND', 'NEEDS_REVIEW', 'ERROR')),
            extraction_result_json TEXT NOT NULL DEFAULT '{}',
            error_summary TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        )
        """
    )
    legacy = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'outlook_job_messages'").fetchone()
    if legacy is not None:
        connection.execute(
            """
            INSERT OR IGNORE INTO email_job_messages (
                id, provider, transport, mailbox_scope, stable_message_id, internet_message_id, received_at, sender_email, sender_name, subject,
                message_classification, processed_at, processing_status, extraction_result_json, error_summary, created_at, updated_at
            )
            SELECT id, 'outlook', 'graph', 'Job Leads', outlook_message_id, internet_message_id, received_at, sender_email, sender_name, subject,
                message_classification, processed_at, processing_status, extraction_result_json, error_summary, created_at, updated_at
            FROM outlook_job_messages
            """
        )
    provenance = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'job_email_provenance'").fetchone()
    if provenance is not None:
        cols = {row["name"] for row in connection.execute("PRAGMA table_info(job_email_provenance)")}
        if "outlook_job_message_id" in cols:
            _rebuild_job_email_provenance(connection)
            cols = {row["name"] for row in connection.execute("PRAGMA table_info(job_email_provenance)")}
        elif "email_job_message_id" not in cols:
            connection.execute("ALTER TABLE job_email_provenance ADD COLUMN email_job_message_id INTEGER")
        for column in (
            "unwrapped_source_url",
            "resolved_destination_url",
            "canonical_destination_url",
            "destination_domain",
            "resolution_status",
            "resolution_reason",
        ):
            if column not in cols:
                connection.execute(f"ALTER TABLE job_email_provenance ADD COLUMN {column} TEXT")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_email_job_messages_status ON email_job_messages (processing_status, message_classification)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_email_job_messages_received ON email_job_messages (received_at)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_job_email_provenance_destination ON job_email_provenance (canonical_destination_url)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_job_email_provenance_domain ON job_email_provenance (destination_domain)")


def _sync_gmail_intake_backlog_baseline(connection: sqlite3.Connection) -> None:
    if getattr(connection, "backend", None) == "postgresql":
        connection.require_schema()
        return
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS gmail_intake_analysis_backlog (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            canonical_job_id INTEGER NOT NULL,
            input_hash TEXT NOT NULL,
            profile_hash TEXT NOT NULL,
            analysis_version TEXT NOT NULL,
            prompt_schema_version TEXT NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'COMPLETED')),
            first_eligible_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            last_eligible_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            completed_at TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_attempted_at TEXT,
            last_error_summary TEXT,
            source TEXT NOT NULL DEFAULT 'gmail_morning_intake',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (canonical_job_id) REFERENCES canonical_jobs (internal_job_id),
            UNIQUE (canonical_job_id, input_hash, provider, model)
        )
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS idx_gmail_intake_analysis_backlog_pending ON gmail_intake_analysis_backlog (status, first_eligible_at, id)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_gmail_intake_analysis_backlog_job ON gmail_intake_analysis_backlog (canonical_job_id, status)")


def _rebuild_job_email_provenance(connection: sqlite3.Connection) -> None:
    """Replace the Outlook-specific provenance FK with provider-neutral storage."""

    connection.execute("ALTER TABLE job_email_provenance RENAME TO job_email_provenance_legacy")
    connection.execute(
        """
        CREATE TABLE job_email_provenance (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            canonical_job_id INTEGER NOT NULL,
            email_job_message_id INTEGER NOT NULL,
            source_type TEXT NOT NULL,
            source_name TEXT,
            source_url TEXT,
            normalized_source_url TEXT,
            unwrapped_source_url TEXT,
            resolved_destination_url TEXT,
            canonical_destination_url TEXT,
            destination_domain TEXT,
            resolution_status TEXT,
            resolution_reason TEXT,
            first_seen_at TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY (canonical_job_id) REFERENCES canonical_jobs (internal_job_id) ON DELETE CASCADE,
            FOREIGN KEY (email_job_message_id) REFERENCES email_job_messages (id) ON DELETE CASCADE,
            UNIQUE (canonical_job_id, email_job_message_id, normalized_source_url)
        )
        """
    )
    legacy_cols = {row["name"] for row in connection.execute("PRAGMA table_info(job_email_provenance_legacy)")}
    message_id_expr = "email_job_message_id" if "email_job_message_id" in legacy_cols else "outlook_job_message_id"
    def expr(column: str) -> str:
        return column if column in legacy_cols else "NULL"

    connection.execute(
        f"""
        INSERT OR IGNORE INTO job_email_provenance (
            id, canonical_job_id, email_job_message_id, source_type, source_name, source_url,
            normalized_source_url, unwrapped_source_url, resolved_destination_url, canonical_destination_url,
            destination_domain, resolution_status, resolution_reason, first_seen_at, created_at, updated_at
        )
        SELECT id, canonical_job_id, {message_id_expr}, source_type, source_name, source_url,
            normalized_source_url,
            {expr('unwrapped_source_url')}, {expr('resolved_destination_url')}, {expr('canonical_destination_url')},
            {expr('destination_domain')}, {expr('resolution_status')}, {expr('resolution_reason')},
            first_seen_at, created_at, updated_at
        FROM job_email_provenance_legacy
        WHERE {message_id_expr} IS NOT NULL
        """
    )
    connection.execute("DROP TABLE job_email_provenance_legacy")
