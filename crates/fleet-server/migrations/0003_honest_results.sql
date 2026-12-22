-- Why a command was skipped or did not run, the failures the harness
-- retried away inside one run, and the tries behind a flaky-ok result.
-- Rows from before have none of it.
ALTER TABLE commands ADD COLUMN prior_failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE commands ADD COLUMN detail TEXT;
ALTER TABLE flakes ADD COLUMN failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE flakes ADD COLUMN tries INTEGER NOT NULL DEFAULT 0;
