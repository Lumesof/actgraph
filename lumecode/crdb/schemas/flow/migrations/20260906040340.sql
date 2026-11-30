-- Modify "tab_flow_jobs" table
ALTER TABLE "public"."tab_flow_jobs" ADD COLUMN "node_pool" character varying(63) NOT NULL DEFAULT '';
-- Set comment to column: "node_pool" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."node_pool" IS 'Operator node pool captured at SubmitJob; empty means the cluster default pool';
