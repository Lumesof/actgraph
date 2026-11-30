-- Modify "tab_nodes" table
ALTER TABLE "public"."tab_nodes" ADD COLUMN "kv_stores" text[] NOT NULL DEFAULT '{}';
-- Set comment to column: "kv_stores" on table: "tab_nodes"
COMMENT ON COLUMN "public"."tab_nodes"."kv_stores" IS 'Declared KV store names of the node''s operator (dataflow model §6.1); returned by Connect.';
