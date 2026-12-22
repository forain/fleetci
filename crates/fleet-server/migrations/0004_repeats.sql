-- Runs of a command one row stands for: a suite may list a command more
-- than once.
ALTER TABLE commands ADD COLUMN runs INTEGER NOT NULL DEFAULT 1;
