ALTER TABLE public.digger_jobs
    ADD COLUMN protected_workflow_commit text NOT NULL DEFAULT '',
    ADD COLUMN protected_workflow_blob text NOT NULL DEFAULT '',
    ADD COLUMN protected_workflow_spec_digest text NOT NULL DEFAULT '',
    ADD COLUMN protected_workflow_run_id bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT protected_workflow_dispatch_binding CHECK (
        (protected_workflow_commit = '' AND protected_workflow_blob = ''
            AND protected_workflow_spec_digest = '' AND protected_workflow_run_id = 0)
        OR (protected_workflow_commit ~ '^[a-f0-9]{40}$' AND protected_workflow_blob ~ '^[a-f0-9]{40}$'
            AND protected_workflow_spec_digest ~ '^[a-f0-9]{64}$'
            AND protected_workflow_run_id >= 0));
