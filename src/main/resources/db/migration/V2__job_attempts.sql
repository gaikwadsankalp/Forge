CREATE TABLE job_attempts (
    id          bigserial PRIMARY KEY,

    job_id      uuid NOT NULL
                REFERENCES jobs(id)
                ON DELETE CASCADE,

    attempt_no  bigint NOT NULL
                CHECK (attempt_no >= 1),

    worker_id   text,
    started_at  timestamptz,

    finished_at timestamptz NOT NULL DEFAULT now(),

    outcome     text NOT NULL
                CHECK (outcome IN (
                    'succeeded',
                    'failed_retry',
                    'failed_dead',
                    'lease_expired'
                )),

    error       text,

    UNIQUE (job_id, attempt_no)
);
