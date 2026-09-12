CREATE TABLE idempotency_records (
    key             TEXT    NOT NULL CHECK (length(key) BETWEEN 8 AND 128),
    operation       TEXT    NOT NULL,
    job_id          TEXT    NOT NULL,
    fingerprint     BLOB    NOT NULL CHECK (length(fingerprint) = 32),
    response_status INTEGER NOT NULL CHECK (response_status BETWEEN 100 AND 599),
    response_body   BLOB    NOT NULL,
    created_at      INTEGER NOT NULL,
    PRIMARY KEY (key, operation)
);
