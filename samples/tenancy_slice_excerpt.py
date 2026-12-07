 owner_id text NOT NULL, operation_id uuid NOT NULL, payload_hash text NOT NULL,
 result jsonb NOT NULL, status text NOT NULL DEFAULT 'DONE',
 attempts integer NOT NULL DEFAULT 1 CHECK(attempts>0),
 retry_limit integer NOT NULL DEFAULT 3 CHECK(retry_limit BETWEEN 1 AND 10),
 PRIMARY KEY(owner_id,operation_id)
);
ALTER TABLE demo_schema.operation ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'DONE';
ALTER TABLE demo_schema.operation ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 1 CHECK(attempts>0);
ALTER TABLE demo_schema.operation ADD COLUMN IF NOT EXISTS retry_limit integer NOT NULL DEFAULT 3 CHECK(retry_limit BETWEEN 1 AND 10);
CREATE TABLE IF NOT EXISTS demo_schema.operation_effect (
 owner_id text NOT NULL, operation_id uuid NOT NULL, payload_hash text NOT NULL,
 effect jsonb NOT NULL, PRIMARY KEY(owner_id,operation_id),
 FOREIGN KEY(owner_id,operation_id) REFERENCES demo_schema.operation(owner_id,operation_id)
);
CREATE TABLE IF NOT EXISTS demo_schema.work (
 owner_id text NOT NULL, id uuid NOT NULL, posting_id uuid NOT NULL REFERENCES demo_schema.posting(id),
 fence bigint NOT NULL DEFAULT 0 CHECK(fence>=0), claim_token uuid,
 claim_operation uuid,
 lease_until timestamptz, result jsonb,
 PRIMARY KEY(owner_id,id)
);
ALTER TABLE demo_schema.work ADD COLUMN IF NOT EXISTS claim_operation uuid;
CREATE TABLE IF NOT EXISTS demo_schema.work_effect (
 owner_id text NOT NULL, work_id uuid NOT NULL, fence bigint NOT NULL,
 claim_token uuid NOT NULL, payload_hash text NOT NULL, result jsonb NOT NULL,
 PRIMARY KEY(owner_id,work_id),
 FOREIGN KEY(owner_id,work_id) REFERENCES demo_schema.work(owner_id,id)
);
CREATE TABLE IF NOT EXISTS demo_schema.approval (
 owner_id text NOT NULL, application_id uuid NOT NULL, document_id uuid NOT NULL,
 sha256 text NOT NULL, application_version integer NOT NULL,
 PRIMARY KEY(owner_id,application_id),
 FOREIGN KEY(owner_id,application_id) REFERENCES demo_schema.application(owner_id,id),
 FOREIGN KEY(owner_id,document_id) REFERENCES demo_schema.document(owner_id,id)
);
REVOKE ALL ON SCHEMA demo_schema FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA demo_schema FROM PUBLIC, demo_runtime;
GRANT USAGE ON SCHEMA demo_schema TO demo_runtime;
GRANT SELECT ON demo_schema.posting TO demo_runtime;
GRANT SELECT,INSERT,UPDATE ON demo_schema.analysis,demo_schema.application TO demo_runtime;
GRANT SELECT,INSERT ON demo_schema.document,demo_schema.operation,demo_schema.operation_effect TO demo_runtime;
GRANT UPDATE ON demo_schema.operation TO demo_runtime;
GRANT SELECT,INSERT,UPDATE ON demo_schema.work,demo_schema.approval TO demo_runtime;
GRANT DELETE ON demo_schema.approval TO demo_runtime;
GRANT SELECT,INSERT ON demo_schema.work_effect TO demo_runtime;
"""


def install_schema(admin: psycopg.Connection) -> None:
    """Migration owner: task-only admin, never the request pool."""
    if admin.info.user != "demo_admin" or admin.info.dbname != "demo_synthetic":
        raise UnsafeTarget("wrong migration owner")
    with admin.transaction():
        for statement in SCHEMA.split(";"):
            if statement.strip():
                admin.execute(statement)


def seed_public(admin: psycopg.Connection, rows: list[tuple]) -> None:
    if admin.info.user != "demo_admin":
        raise UnsafeTarget("seed requires migration owner")
    with admin.transaction():
        for posting_id, title, posted_at in rows:
            admin.execute("INSERT INTO demo_schema.posting VALUES (%s,%s,%s,true)",
                          (posting_id, title, posted_at))


class Store:
    """One Psycopg transaction owner per method; no network/rendering in it."""

    def __init__(self, root: Path, *, password: str, tokens: Mapping[str, str],
                 pool_limit: int = 2, admitted: Mapping[str, bool] | None = None,
                 enabled: Mapping[str, bool] | None = None, clock=None):
        self.root = validate_target(root, host="127.0.0.1", port=55463,
                                    dbname="demo_synthetic")
        if set(tokens) != {"A", "B"} or any(not v for v in tokens.values()) or tokens["A"] == tokens["B"]:
            raise UnsafeTarget("two distinct synthetic backend identities required")
        if pool_limit not in (1,2):
            raise UnsafeTarget("fixture pool limit must be one or two")
        self._tokens = dict(tokens)
        self._admitted = dict(admitted if admitted is not None else {"A": True, "B": True})
        self._enabled = dict(enabled if enabled is not None else {"A": True, "B": True})
        if (set(self._admitted) != {"A", "B"} or set(self._enabled) != {"A", "B"}
                or any(type(value) is not bool for value in (*self._admitted.values(), *self._enabled.values()))):
            raise UnsafeTarget("explicit two-owner admission state required")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.pool = ConnectionPool(conninfo=psycopg.conninfo.make_conninfo(
            **connect_kwargs(root, user="demo_runtime", password=password)),
            min_size=0, max_size=pool_limit, timeout=2, open=False)

    def open(self) -> None:
        self.pool.open()
        self.pool.wait(timeout=2)

    def close(self) -> None:
        self.pool.close()

    def _owner(self, token: str) -> str:
        for owner, expected in self._tokens.items():
            if isinstance(token, str) and hmac.compare_digest(token, expected):
                if not self._admitted[owner] or not self._enabled[owner]:
                    raise Unauthorized("synthetic identity not active")
                return owner
        raise Unauthorized("invalid backend identity")

    @contextmanager
    def _request(self, owner: str):
        """Bind a transaction-local owner and return a clean pooled connection."""
        with self.pool.connection() as con:
            con.execute("SELECT set_config('demo_schema.owner_id', %s, true)", (owner,))
            yield con

    @staticmethod
    def _id(value: UUID) -> UUID:
        if not isinstance(value, UUID):
            raise ValueError("UUID required")
        return value

    def list_postings(self, token: str, *, limit: int = 20, offset: int = 0) -> list[dict]:
        owner = self._owner(token)
        if not 1 <= limit <= 100 or not 0 <= offset <= 10000:
            raise ValueError("bounded pagination required")
        with self._request(owner) as con:
            rows = con.execute("""SELECT p.id,p.title,p.posted_at,a.body,a.score
                FROM demo_schema.posting p LEFT JOIN demo_schema.analysis a
                  ON a.posting_id=p.id AND a.owner_id=%s
                ORDER BY p.posted_at DESC,p.id ASC LIMIT %s OFFSET %s""",
                (owner,limit,offset)).fetchall()
            return [dict(id=r[0],title=r[1],posted_at=r[2],body=r[3],score=r[4]) for r in rows]

    def detail(self, token: str, posting_id: UUID) -> dict | None:
        owner = self._owner(token)
        with self._request(owner) as con:
            row = con.execute("""SELECT p.id,p.title,a.body,a.score FROM demo_schema.posting p
                LEFT JOIN demo_schema.analysis a ON a.posting_id=p.id AND a.owner_id=%s
                WHERE p.id=%s""", (owner,self._id(posting_id))).fetchone()
            return dict(id=row[0],title=row[1],body=row[2],score=row[3]) if row else None

    def put_analysis(self, token: str, analysis_id: UUID, posting_id: UUID,
                     body: str | None, score: int | None) -> None:
        owner = self._owner(token)
        with self._request(owner) as con:
            con.execute("""INSERT INTO demo_schema.analysis(owner_id,id,posting_id,body,score)
                VALUES (%s,%s,%s,%s,%s)""",
                (owner,self._id(analysis_id),self._id(posting_id),body,score))

    def create_application(self, token: str, app_id: UUID, posting_id: UUID,
                           status: str = "draft") -> None:
        owner = self._owner(token)
        with self._request(owner) as con:
            con.execute("""INSERT INTO demo_schema.application(owner_id,id,posting_id,status)
                VALUES (%s,%s,%s,%s)""", (owner,self._id(app_id),self._id(posting_id),status))

    def application(self, token: str, app_id: UUID) -> dict | None:
        owner = self._owner(token)
        with self._request(owner) as con:
            row=con.execute("""SELECT id,posting_id,status,version,active_document
                FROM demo_schema.application WHERE owner_id=%s AND id=%s""",
                (owner,self._id(app_id))).fetchone()
            return dict(zip(("id","posting_id","status","version","active_document"),row)) if row else None

    def update_application(self, token: str, app_id: UUID, version: int,
                           status: str) -> dict:
        owner = self._owner(token)
        if not isinstance(version,int) or version < 1 or not status:
            raise ValueError("version and status required")
        with self._request(owner) as con:
            row=con.execute("""UPDATE demo_schema.application SET status=%s,version=version+1
                WHERE owner_id=%s AND id=%s AND version=%s RETURNING version,status""",
                (status,owner,self._id(app_id),version)).fetchone()
            if row is None:
                raise Conflict("missing, foreign, or stale application")
            con.execute("DELETE FROM demo_schema.approval WHERE owner_id=%s AND application_id=%s",
                        (owner,app_id))
            return dict(version=row[0],status=row[1])

