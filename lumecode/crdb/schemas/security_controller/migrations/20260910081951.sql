-- Modify "tab_admitted_capability_tokens" table
ALTER TABLE "public"."tab_admitted_capability_tokens" DROP COLUMN "job_id";
-- Drop "tab_job_identity_references" table
DROP TABLE "public"."tab_job_identity_references";
