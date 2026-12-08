CREATE TABLE public.ready_plan_protocol (
    id integer PRIMARY KEY CHECK (id = 1),
    cutover_at timestamptz NOT NULL
);
CREATE TRIGGER keep_ready_plan_cutover BEFORE UPDATE OR DELETE ON public.ready_plan_protocol
    FOR EACH ROW EXECUTE FUNCTION public.keep_command_decision();
CREATE TRIGGER keep_ready_plan_protocol_no_truncate BEFORE TRUNCATE ON public.ready_plan_protocol
    FOR EACH STATEMENT EXECUTE FUNCTION public.keep_command_decision();

CREATE TABLE public.ready_plan_attempts (
    repository_id bigint NOT NULL CHECK (repository_id > 0),
    ready_event_id bigint NOT NULL CHECK (ready_event_id > 0),
    PRIMARY KEY (repository_id, ready_event_id),
    organisation_id bigint NOT NULL CHECK (organisation_id > 0),
    repo_id bigint NOT NULL CHECK (repo_id > 0),
    repo_full_name text NOT NULL CHECK (length(repo_full_name) BETWEEN 1 AND 256),
    app_id bigint NOT NULL CHECK (app_id > 0),
    installation_id bigint NOT NULL CHECK (installation_id > 0),
    delivery_id uuid NOT NULL,
    UNIQUE (app_id, installation_id, delivery_id),
    pr_id bigint NOT NULL CHECK (pr_id > 0),
    pr_number integer NOT NULL CHECK (pr_number > 0),
    sender_id bigint NOT NULL CHECK (sender_id > 0),
    ready_at timestamptz NOT NULL,
    head_sha text NOT NULL CHECK (head_sha ~ '^[a-f0-9]{40}$'),
    base_sha text NOT NULL CHECK (base_sha ~ '^[a-f0-9]{40}$'),
    base_ref text NOT NULL CHECK (length(base_ref) BETWEEN 1 AND 256),
    config_sha text CHECK (config_sha = head_sha),
    config_digest text CHECK (config_digest ~ '^[a-f0-9]{64}$'),
    projects jsonb CHECK (jsonb_typeof(projects) = 'array'),
    lock_holder_pr integer CHECK (lock_holder_pr > 0 AND lock_holder_pr <> pr_number),
    conflicting_project text,
    batch_id uuid UNIQUE,
    state text NOT NULL CHECK (state IN ('pending', 'rejected_lock', 'batch_recorded')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (state = 'pending' AND lock_holder_pr IS NULL AND conflicting_project IS NULL
            AND (batch_id IS NULL OR (projects IS NOT NULL AND config_sha IS NOT NULL AND config_digest IS NOT NULL)))
        OR (state = 'rejected_lock' AND lock_holder_pr IS NOT NULL AND conflicting_project IS NOT NULL
            AND projects IS NOT NULL AND projects ? conflicting_project
            AND config_sha IS NOT NULL AND config_digest IS NOT NULL AND batch_id IS NULL)
        OR (state = 'batch_recorded' AND batch_id IS NOT NULL AND projects IS NOT NULL
            AND config_sha IS NOT NULL AND config_digest IS NOT NULL
            AND lock_holder_pr IS NULL AND conflicting_project IS NULL)
    )
);

CREATE INDEX idx_ready_plan_attempt_read ON public.ready_plan_attempts(repo_id, pr_number, ready_event_id);

CREATE FUNCTION public.keep_ready_plan_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'UPDATE' THEN
        RAISE EXCEPTION 'Ready plan ownership is permanent';
    END IF;
    IF OLD.state <> 'pending'
        OR (OLD.batch_id IS NOT NULL AND NEW.batch_id IS DISTINCT FROM OLD.batch_id)
        OR (to_jsonb(NEW) - ARRAY['config_sha','config_digest','projects','lock_holder_pr','conflicting_project','batch_id','state','updated_at'])
           IS DISTINCT FROM
           (to_jsonb(OLD) - ARRAY['config_sha','config_digest','projects','lock_holder_pr','conflicting_project','batch_id','state','updated_at'])
        OR (OLD.projects IS NOT NULL AND
            (NEW.projects, NEW.config_sha, NEW.config_digest) IS DISTINCT FROM
            (OLD.projects, OLD.config_sha, OLD.config_digest)) THEN
        RAISE EXCEPTION 'Ready plan source or outcome is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER keep_ready_plan_attempt BEFORE UPDATE OR DELETE ON public.ready_plan_attempts
    FOR EACH ROW EXECUTE FUNCTION public.keep_ready_plan_attempt();
CREATE TRIGGER keep_ready_plan_attempts_no_truncate BEFORE TRUNCATE ON public.ready_plan_attempts
    FOR EACH STATEMENT EXECUTE FUNCTION public.keep_ready_plan_attempt();

CREATE TABLE public.ready_historical_drains (
    repository_id bigint NOT NULL CHECK (repository_id > 0),
    app_id bigint NOT NULL CHECK (app_id > 0),
    installation_id bigint NOT NULL CHECK (installation_id > 0),
    full_name text NOT NULL CHECK (length(full_name) BETWEEN 1 AND 256),
    writer_revision text NOT NULL CHECK (writer_revision ~ '^[a-f0-9]{40}$'),
    drained_at timestamptz NOT NULL,
    sha256 text NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (repository_id, app_id, installation_id),
    UNIQUE (full_name, app_id, installation_id)
);
CREATE TRIGGER keep_ready_historical_drain BEFORE UPDATE OR DELETE ON public.ready_historical_drains
    FOR EACH ROW EXECUTE FUNCTION public.keep_command_decision();
CREATE TRIGGER keep_ready_historical_drains_no_truncate BEFORE TRUNCATE ON public.ready_historical_drains
    FOR EACH STATEMENT EXECUTE FUNCTION public.keep_command_decision();
