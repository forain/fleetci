-- The job engine (phases P1 to P3): extra columns and tables.

ALTER TABLE jobs ADD COLUMN meta TEXT NOT NULL DEFAULT '{}';      -- JSON JobMeta
ALTER TABLE tasks ADD COLUMN meta TEXT NOT NULL DEFAULT '{}';     -- JSON TaskMeta
ALTER TABLE tasks ADD COLUMN leg TEXT NOT NULL DEFAULT '';

-- One row per leg of a job: an architecture or an extra gate leg.
CREATE TABLE job_legs (
    job_id TEXT NOT NULL REFERENCES jobs (id),
    leg    TEXT NOT NULL,
    data   TEXT NOT NULL,                           -- JSON Leg
    PRIMARY KEY (job_id, leg)
) WITHOUT ROWID;

-- Image sets a host reported complete on its own disk (built or fetched).
CREATE TABLE host_artifacts (
    machine TEXT NOT NULL,
    key     TEXT NOT NULL,
    arch    TEXT NOT NULL,
    board   TEXT NOT NULL DEFAULT '',
    record  TEXT,                                   -- JSON ArtifactRecord as reported
    ts      INTEGER NOT NULL,
    PRIMARY KEY (machine, key, arch, board)
) WITHOUT ROWID;

-- Duration history (design 7.4), oldest first by id.
CREATE TABLE durations (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    name    TEXT NOT NULL,
    class   TEXT NOT NULL,
    accel   TEXT,
    seconds REAL NOT NULL,
    ts      INTEGER NOT NULL
);
CREATE INDEX durations_name ON durations (name, class);

-- The flake ledger (design 8.6): one row per flaky-ok command of a job.
CREATE TABLE flakes (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      INTEGER NOT NULL,
    job_id  TEXT NOT NULL,
    command TEXT NOT NULL,
    arch    TEXT NOT NULL,
    machine TEXT
);
CREATE INDEX flakes_command ON flakes (command, ts);

-- Build keys of main, newest last (design 10.5: the store keeps the last N).
CREATE TABLE main_keys (
    id   INTEGER PRIMARY KEY AUTOINCREMENT,
    key  TEXT NOT NULL,
    arch TEXT NOT NULL,
    sha  TEXT NOT NULL,
    ts   INTEGER NOT NULL
);

-- Small engine state: counters, speed factors, the last recorded push.
CREATE TABLE kv (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
