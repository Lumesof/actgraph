-- Modify "tab_flow_jobs" table
ALTER TABLE "public"."tab_flow_jobs" DROP COLUMN "node_pool";
-- Set comment to column: "graph_hash" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."graph_hash" IS 'The job submission hash: SHA-256 (32 bytes) computed by jobSubmissionHash in lumecode/iam/job_capability_tokens/contract.py over the domain prefix b''lumesof-job-submission-v1\0'' (trailing NUL included), the exact serialized_dag bytes, a NUL separator b''\x00'', and the operator init-arg overrides as canonical JSON (sorted keys, no whitespace, UTF-8). Flow Server writes it at SubmitJob. Nullable only for rows predating the column; the application requires it on every new submission.';
