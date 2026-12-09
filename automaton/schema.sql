CREATE TABLE IF NOT EXISTS kernel_runs (
    run_id TEXT PRIMARY KEY,
    template_id TEXT NOT NULL,
    template_version TEXT NOT NULL,
    status TEXT NOT NULL,
    current_node TEXT NOT NULL,
    state_payload JSONB NOT NULL,
    outputs JSONB NOT NULL DEFAULT '{}'::jsonb,
    attempts JSONB NOT NULL DEFAULT '{}'::jsonb,
    version INT NOT NULL,
    worker_id TEXT,
    next_run_at TIMESTAMPTZ NOT NULL,
    heartbeat_at TIMESTAMPTZ,
    last_error TEXT,
    revisions JSONB NOT NULL DEFAULT '[]'::jsonb,
    approvals JSONB NOT NULL DEFAULT '[]'::jsonb
);

ALTER TABLE kernel_runs ADD COLUMN IF NOT EXISTS revisions JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE kernel_runs ADD COLUMN IF NOT EXISTS approvals JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE kernel_runs ADD COLUMN IF NOT EXISTS steps JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS kernel_artifacts (
    artifact_id TEXT PRIMARY KEY,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kernel_runs_claim
ON kernel_runs (next_run_at, run_id)
WHERE status IN ('pending', 'retry_scheduled', 'running');
