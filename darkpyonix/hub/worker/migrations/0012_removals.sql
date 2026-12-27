-- FR-H11: which account removed which key. A row of its own per account, because a removed key may
-- join another account (its `devices` row moves there) and the account that removed it still
-- decides about its return.
CREATE TABLE removals (
    account_id    TEXT NOT NULL REFERENCES accounts(account_id),
    endpoint_id   TEXT NOT NULL,
    name          TEXT NOT NULL,                  -- as it was when removed
    role          TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    removed_at    INTEGER NOT NULL,
    -- Until when the owner lets the key join this account again (unix seconds); NULL = not re-admitted.
    readmit_until INTEGER,
    PRIMARY KEY (account_id, endpoint_id)
);
INSERT INTO removals (account_id, endpoint_id, name, role, created_at, removed_at, readmit_until)
SELECT account_id, endpoint_id, name, role, created_at, revoked_at, readmit_until FROM devices
WHERE revoked_at IS NOT NULL;
ALTER TABLE devices DROP COLUMN readmit_until;
