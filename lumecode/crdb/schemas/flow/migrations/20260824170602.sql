-- Modify "tab_flow_jobs" table
ALTER TABLE "public"."tab_flow_jobs" ADD COLUMN "debug_enabled" boolean NOT NULL DEFAULT false;
-- Set comment to column: "debug_enabled" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."debug_enabled" IS 'Whether debug mode was requested for this job at StartJob, so cleanup paths without the StartJob call frame can honor the choice.';
