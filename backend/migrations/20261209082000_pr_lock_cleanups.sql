CREATE TABLE "public"."pr_lock_cleanups" (
  "key" text NOT NULL,
  "organisation_id" bigint,
  "installation_id" bigint,
  "repository_id" bigint,
  "source_comment_id" bigint,
  "repo" text,
  "default_branch" text,
  "number" bigint,
  "head_sha" text,
  "merge_sha" text,
  "closed_at" timestamptz,
  "lock_ids" bytea,
  "projects" bytea,
  "attempt" bigint,
  "due_at" timestamptz,
  "completed_at" timestamptz,
  PRIMARY KEY ("key")
);
CREATE INDEX "idx_pr_lock_cleanups_due_at" ON "public"."pr_lock_cleanups" ("due_at");
