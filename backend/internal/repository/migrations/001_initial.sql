CREATE TABLE import_jobs (
    id text PRIMARY KEY,
    filename text NOT NULL,
    format text NOT NULL CHECK (format IN ('json', 'jsonl')),
    raw_file bytea NOT NULL CHECK (octet_length(raw_file) BETWEEN 1 AND 10485760),
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'processing', 'done', 'failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    error text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    event_id text PRIMARY KEY,
    job_id text NOT NULL REFERENCES import_jobs(id),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox(created_at, event_id) WHERE published_at IS NULL;

CREATE TABLE traces (
    id text PRIMARY KEY,
    job_id text NOT NULL REFERENCES import_jobs(id),
    position integer NOT NULL,
    name text NOT NULL,
    start_time double precision NOT NULL,
    end_time double precision,
    raw_json jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(job_id, position)
);

CREATE TABLE spans (
    trace_id text NOT NULL REFERENCES traces(id),
    id text NOT NULL,
    parent_id text,
    kind text NOT NULL CHECK (kind IN ('agent','llm_call','tool_call','retrieval','generating','event','span')),
    status text NOT NULL CHECK (status IN ('ok','error','warning','running','awaiting_approval','cancelled')),
    position integer NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY(trace_id, id),
    UNIQUE(trace_id, position)
);
-- No parent FK: broken links and cycles must remain available for diagnosis.

CREATE TABLE parse_issues (
    trace_id text NOT NULL REFERENCES traces(id),
    position integer NOT NULL,
    span_id text,
    code text NOT NULL,
    severity text NOT NULL CHECK (severity IN ('warn','error')),
    detail text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY(trace_id, position)
);

CREATE TABLE approval_requests (
    id text PRIMARY KEY,
    trace_id text NOT NULL,
    span_id text NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','decided')),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(trace_id, span_id),
    FOREIGN KEY(trace_id, span_id) REFERENCES spans(trace_id, id)
);
CREATE INDEX approvals_queue ON approval_requests(state, created_at, id);

CREATE TABLE human_decisions (
    trace_id text NOT NULL REFERENCES traces(id),
    id text NOT NULL,
    request_id text UNIQUE REFERENCES approval_requests(id),
    span_id text NOT NULL,
    verdict text NOT NULL CHECK (verdict IN ('approve','deny','edit')),
    edited_arguments jsonb,
    rationale text NOT NULL DEFAULT '',
    issue_tags jsonb NOT NULL DEFAULT '[]',
    severity text CHECK (severity IN ('low','medium','high')),
    decided_at bigint NOT NULL,
    decided_by text NOT NULL,
    position integer NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY(trace_id, id),
    CHECK (verdict <> 'edit' OR edited_arguments IS NOT NULL)
);
-- Historical orphan decisions are retained without a span/request FK.

CREATE TABLE audit_events (
    id text PRIMARY KEY,
    trace_id text NOT NULL REFERENCES traces(id),
    decision_id text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY(trace_id, decision_id) REFERENCES human_decisions(trace_id, id),
    UNIQUE(trace_id, decision_id)
);
