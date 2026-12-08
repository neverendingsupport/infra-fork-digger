-- Version 3 fences future deliveries. The merged PR head is an observation
-- made at retirement, not the original (unknown) head of the command.
ALTER TABLE public.command_decisions
    ADD COLUMN merged_head_sha text,
    ADD COLUMN merge_commit_sha text,
    ADD COLUMN retired_at timestamptz,
    ADD COLUMN retired_by text,
    ADD COLUMN prior_work jsonb,
    DROP CONSTRAINT command_decisions_check,
    ADD CHECK (version = 0 OR (version IN (1, 2, 3) AND
        organisation_id IS NOT NULL AND repo_id IS NOT NULL AND
        repo_full_name IS NOT NULL AND pr_number IS NOT NULL AND pr_number > 0 AND
        body_sha256 IS NOT NULL AND body_sha256 ~ '^[a-f0-9]{64}$' AND
        (version = 3 OR (commit_sha IS NOT NULL AND commit_sha ~ '^[a-f0-9]{40}$')) AND
        app_id IS NOT NULL AND app_id > 0 AND installation_id IS NOT NULL AND installation_id > 0)),
    ADD CHECK (version <> 3 OR (
        commit_sha IS NULL AND source_created_at IS NOT NULL AND
        prior_work IS NOT NULL AND jsonb_typeof(prior_work) = 'object' AND
        prior_work ?& ARRAY['batch_ids', 'inventory_complete', 'project_lock_held'] AND
        jsonb_typeof(prior_work->'batch_ids') = 'array' AND
        jsonb_typeof(prior_work->'inventory_complete') = 'boolean' AND
        jsonb_typeof(prior_work->'project_lock_held') = 'boolean' AND
        merged_head_sha IS NOT NULL AND merged_head_sha ~ '^[a-f0-9]{40}$' AND
        merge_commit_sha IS NOT NULL AND merge_commit_sha ~ '^[a-f0-9]{40}$' AND
        retired_at IS NOT NULL AND retired_at > source_created_at AND
        retired_by IS NOT NULL AND length(retired_by) BETWEEN 1 AND 128));
CREATE INDEX idx_merged_plan_retirement_read
    ON public.command_decisions(repo_id, pr_number, source_comment_id) WHERE version = 3;
