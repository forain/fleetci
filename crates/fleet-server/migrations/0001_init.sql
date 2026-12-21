-- FleetCI server schema (design section 6).
-- P0 uses machines, snapshots, events, worker_seq and idempotency. The other
-- tables are created now so later phases need no destructive migration.

-- One row per configured machine. Config-owned columns (arch, tags, policy)
-- are rewritten from the config at every server start; the rest is runtime
-- state that must survive a restart.
CREATE TABLE machines (
    name              TEXT PRIMARY KEY,
    arch              TEXT NOT NULL,
    tags              TEXT NOT NULL DEFAULT '[]',   -- JSON [MachineTag]
    policy            TEXT NOT NULL,                -- JSON MachinePolicy
    info              TEXT,                         -- JSON MachineInfo of the last good Hello
    last_seen         INTEGER,                      -- server clock, unix seconds
    online            INTEGER NOT NULL DEFAULT 0,
    offline_since     INTEGER,
    offline_alerted   INTEGER NOT NULL DEFAULT 0,
    drained           INTEGER NOT NULL DEFAULT 0,
    drain_reason      TEXT,
    quarantined       INTEGER NOT NULL DEFAULT 0,
    quarantine_reason TEXT,
    needs_upgrade     INTEGER NOT NULL DEFAULT 0,
    away_reason       TEXT,                         -- non-NULL while away on purpose
    speed_factors     TEXT NOT NULL DEFAULT '{}'    -- JSON, per task class (design 7.4)
);

-- Heartbeat samples. `ts` is the server's receive time, so retention does not
-- depend on worker clocks. Full resolution for 24 h, then one per minute for
-- 30 days (see Db::downsample_snapshots).
CREATE TABLE snapshots (
    machine TEXT NOT NULL,
    ts      INTEGER NOT NULL,
    data    TEXT NOT NULL,                          -- JSON Snapshot
    PRIMARY KEY (machine, ts)
) WITHOUT ROWID;

-- The audit log. Append-only: the triggers below make that a property of the
-- database, not only of the code.
CREATE TABLE events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      INTEGER NOT NULL,
    type    TEXT NOT NULL,
    machine TEXT,
    job     TEXT,
    task    TEXT,
    actor   TEXT NOT NULL,
    detail  TEXT NOT NULL DEFAULT 'null'            -- JSON
);
CREATE INDEX events_ts ON events (ts);
CREATE INDEX events_type ON events (type, id);
CREATE INDEX events_machine ON events (machine, id);

CREATE TRIGGER events_no_update BEFORE UPDATE ON events
BEGIN
    SELECT RAISE(ABORT, 'events is append-only');
END;
CREATE TRIGGER events_no_delete BEFORE DELETE ON events
BEGIN
    SELECT RAISE(ABORT, 'events is append-only');
END;

-- Every seq-carrying worker message, stored before it is acknowledged.
-- (machine, seq) is the dedupe key: a resend is ignored.
CREATE TABLE worker_seq (
    machine  TEXT NOT NULL,
    seq      INTEGER NOT NULL,
    received INTEGER NOT NULL,
    kind     TEXT NOT NULL,
    msg      TEXT NOT NULL,                         -- JSON WorkerMsg
    PRIMARY KEY (machine, seq)
) WITHOUT ROWID;

-- Stored answers of mutating API calls, by Idempotency-Key.
CREATE TABLE idempotency (
    key     TEXT PRIMARY KEY,
    method  TEXT NOT NULL,
    path    TEXT NOT NULL,
    actor   TEXT NOT NULL,
    status  INTEGER NOT NULL,
    body    TEXT NOT NULL,
    created INTEGER NOT NULL
) WITHOUT ROWID;

-- ---------------------------------------------------------------------------
-- Later phases (P1+). Created now, unused in P0.
-- ---------------------------------------------------------------------------

CREATE TABLE build_keys (
    key     TEXT PRIMARY KEY,                       -- hex sha256 (design 8.1)
    inputs  TEXT NOT NULL,                          -- JSON list of pinned inputs
    created INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE jobs (
    id           TEXT PRIMARY KEY,                  -- j-000123
    kind         TEXT NOT NULL,
    sha          TEXT NOT NULL,
    spec         TEXT NOT NULL,                     -- JSON JobSpec
    state        TEXT NOT NULL,
    verdict      TEXT,
    requested_by TEXT NOT NULL,
    card_key     TEXT,
    lane         TEXT,
    priority     INTEGER NOT NULL DEFAULT 0,
    keep         INTEGER NOT NULL DEFAULT 0,
    created      INTEGER NOT NULL,
    started      INTEGER,
    finished     INTEGER,
    note         TEXT
);
CREATE INDEX jobs_state ON jobs (state, priority, created);
CREATE INDEX jobs_sha ON jobs (sha);

CREATE TABLE tasks (
    id            TEXT PRIMARY KEY,                 -- j-000123.t7
    job_id        TEXT NOT NULL REFERENCES jobs (id),
    kind          TEXT NOT NULL,
    arch          TEXT NOT NULL,
    spec          TEXT NOT NULL,                    -- JSON TaskSpec
    depends_on    TEXT NOT NULL DEFAULT '[]',       -- JSON [TaskId]
    state         TEXT NOT NULL,
    machine       TEXT REFERENCES machines (name),
    attempt       INTEGER NOT NULL DEFAULT 1,
    lease_expires INTEGER,
    result        TEXT,                             -- JSON TaskResult
    build_key     TEXT REFERENCES build_keys (key),
    created       INTEGER NOT NULL,
    started       INTEGER,
    finished      INTEGER
);
CREATE INDEX tasks_job ON tasks (job_id);
CREATE INDEX tasks_state ON tasks (state);
CREATE INDEX tasks_machine ON tasks (machine, state);

-- The per-command ledger used for set equality (design 8.4).
CREATE TABLE commands (
    task_id      TEXT NOT NULL REFERENCES tasks (id),
    idx          INTEGER NOT NULL,
    attempt      INTEGER NOT NULL DEFAULT 1,
    name         TEXT NOT NULL,
    suite        TEXT,
    planned_host TEXT,
    ran_host     TEXT,
    accel        TEXT,
    rc           INTEGER,
    status       TEXT NOT NULL DEFAULT 'not-run',
    seconds      REAL,
    flaky        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id, idx, attempt)
) WITHOUT ROWID;
CREATE INDEX commands_name ON commands (name);

CREATE TABLE leases (
    resource TEXT PRIMARY KEY,                      -- machine-exclusive:<m>, device:<m>, quiet:<m>, ...
    holder   TEXT NOT NULL REFERENCES tasks (id),
    machine  TEXT REFERENCES machines (name),
    expires  INTEGER NOT NULL,
    renewals INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE artifacts (
    key       TEXT NOT NULL REFERENCES build_keys (key),
    arch      TEXT NOT NULL,
    board     TEXT NOT NULL DEFAULT '',
    kind      TEXT NOT NULL,                        -- image-set | kernel | manifest | tree-snapshot
    size      INTEGER NOT NULL DEFAULT 0,
    built_on  TEXT,
    files     TEXT NOT NULL DEFAULT '{}',           -- JSON {path: sha256}
    gc_state  TEXT NOT NULL DEFAULT 'live',
    created   INTEGER NOT NULL,
    last_used INTEGER,
    PRIMARY KEY (key, arch, board, kind)
) WITHOUT ROWID;

CREATE TABLE queue_entries (
    lane     TEXT PRIMARY KEY,
    sha      TEXT NOT NULL,
    descr    TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    strikes  INTEGER NOT NULL DEFAULT 0,
    state    TEXT NOT NULL,
    added_by TEXT NOT NULL,
    added    INTEGER NOT NULL,
    card_key TEXT,
    reason   TEXT
) WITHOUT ROWID;

CREATE TABLE trains (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    base    TEXT NOT NULL,
    stages  TEXT NOT NULL,                          -- JSON [TrainStage]
    state   TEXT NOT NULL,
    created INTEGER NOT NULL
);

-- Small key/value state of the merge queue (paused, batch size, engine blob).
CREATE TABLE queue_state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;

-- Index of the scrubbed log files in the log store (the bytes live on disk).
CREATE TABLE logs (
    task_id TEXT NOT NULL REFERENCES tasks (id),
    attempt INTEGER NOT NULL DEFAULT 1,
    path    TEXT NOT NULL,                          -- relative to the log store root
    bytes   INTEGER NOT NULL DEFAULT 0,             -- scrubbed bytes stored so far
    lines   INTEGER NOT NULL DEFAULT 0,
    updated INTEGER NOT NULL,
    closed  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id, attempt)
) WITHOUT ROWID;
