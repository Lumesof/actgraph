-- Modify "tab_flow_jobs" table
ALTER TABLE "public"."tab_flow_jobs" ADD CONSTRAINT "chk__tab_flow_jobs__graph_hash_len" CHECK ((graph_hash IS NULL) OR (length(graph_hash) = 32)), ADD CONSTRAINT "chk__tab_flow_jobs__token_requires_hash" CHECK ((capability_token_id IS NULL) OR (graph_hash IS NOT NULL)), ADD COLUMN "capability_token_id" uuid NULL, ADD COLUMN "graph_hash" bytea NULL;
-- Create index "tab_flow_jobs_capability_token_id_uk" to table: "tab_flow_jobs"
CREATE UNIQUE INDEX "tab_flow_jobs_capability_token_id_uk" ON "public"."tab_flow_jobs" ("capability_token_id") WHERE (capability_token_id IS NOT NULL);
-- Set comment to column: "capability_token_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."capability_token_id" IS 'The jti of the job capability token the Security Controller admitted for this job. Nullable only because rows predating the column exist in staging and the create loop must not choke on them; the application requires it on every new submission.';
-- Set comment to column: "graph_hash" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."graph_hash" IS 'SHA-256 (32 bytes) over the exact submitted DAG bytes, computed by jobGraphHash in lumecode/iam/job_capability_tokens/contract.py as SHA-256 of the domain prefix b''lumesof-job-graph-v1\0'' (trailing NUL included) followed by the DAG bytes. Nullable only for rows predating the column; the application requires it on every new submission.';
