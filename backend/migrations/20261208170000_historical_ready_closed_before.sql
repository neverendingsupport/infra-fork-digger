-- Require evidence for the eligible close boundary rather than deriving it from drain time.
ALTER TABLE public.ready_historical_drains
    ADD COLUMN closed_before timestamptz NOT NULL,
    ADD CONSTRAINT ready_historical_drain_boundaries CHECK (
        isfinite(closed_before) AND isfinite(drained_at)
        AND closed_before <= drained_at
        AND date_trunc('second', closed_before) = closed_before
        AND date_trunc('second', drained_at) = drained_at
    );
