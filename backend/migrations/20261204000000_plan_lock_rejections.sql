-- The existing epoch and decision triggers protect these fields on rollback.
ALTER TABLE public.command_rejection_epoch
    ADD COLUMN plan_installed_at timestamptz NOT NULL DEFAULT clock_timestamp();

ALTER TABLE public.command_decisions
    ADD COLUMN project text,
    ADD COLUMN lock_holder_pr bigint,
    ADD COLUMN proposed_job_count integer,
    ADD COLUMN source_created_at timestamptz,
    DROP CONSTRAINT command_decisions_check,
    ADD CHECK (version = 0 OR (version IN (1, 2) AND
        organisation_id IS NOT NULL AND repo_id IS NOT NULL AND
        repo_full_name IS NOT NULL AND pr_number IS NOT NULL AND pr_number > 0 AND
        body_sha256 IS NOT NULL AND body_sha256 ~ '^[a-f0-9]{64}$' AND
        commit_sha IS NOT NULL AND commit_sha ~ '^[a-f0-9]{40}$' AND
        app_id IS NOT NULL AND app_id > 0 AND installation_id IS NOT NULL AND installation_id > 0)),
    ADD CHECK (version <> 2 OR (
        project IS NOT NULL AND project <> '' AND lock_holder_pr IS NOT NULL AND
        lock_holder_pr > 0 AND lock_holder_pr <> pr_number AND proposed_job_count IS NOT NULL AND
        proposed_job_count > 0 AND source_created_at IS NOT NULL));

-- The API takes Digger's repo_id. The primary key uses GitHub's repository_id.
CREATE INDEX idx_plan_lock_rejection_read
    ON public.command_decisions(repo_id, pr_number, source_comment_id) WHERE version = 2;
