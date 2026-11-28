CREATE TABLE jobs (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    queue           text NOT NULL DEFAULT 'default',
    kind            text NOT NULL,
    payload         jsonb NOT NULL DEFAULT '{}'::jsonb,

    status          text NOT NULL DEFAULT 'ready'
                    CHECK (status IN (
                        'ready',
                        'running',
                        'succeeded',
                        'dead'
                    )),

    priority        int NOT NULL DEFAULT 0,
    run_at          timestamptz NOT NULL DEFAULT now(),

    attempts        int NOT NULL DEFAULT 0
                    CHECK (attempts >= 0),

    total_attempts  bigint NOT NULL DEFAULT 0
                    CHECK (total_attempts >= attempts),

    max_attempts    int NOT NULL DEFAULT 5
                    CHECK (max_attempts >= 1),

    lease_id        uuid,
    locked_by       text,
    locked_until    timestamptz,
    started_at      timestamptz,

    idempotency_key text,
    last_error      text,

    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,

    CONSTRAINT running_has_lease CHECK (
        (
            status = 'running'
            AND lease_id IS NOT NULL
            AND locked_until IS NOT NULL
            AND locked_by IS NOT NULL
        )
        OR
        (
            status IN ('ready', 'succeeded', 'dead')
            AND lease_id IS NULL
            AND locked_until IS NULL
            AND locked_by IS NULL
        )
    )
);

CREATE UNIQUE INDEX jobs_idem
    ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX jobs_ready
    ON jobs (queue, priority DESC, run_at, id)
    WHERE status = 'ready';

CREATE INDEX jobs_running_expiry
    ON jobs (locked_until)
    WHERE status = 'running';
