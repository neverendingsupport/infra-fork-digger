-- atlas:txmode none

-- Observe exact current resources without scanning soft-deleted lock history.
CREATE INDEX CONCURRENTLY idx_digger_active_lock_resource
    ON public.digger_locks (resource) WHERE deleted_at IS NULL;
