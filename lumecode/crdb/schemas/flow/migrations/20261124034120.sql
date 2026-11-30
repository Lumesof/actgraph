-- Create "tab_node_latest_heartbeats" table
CREATE TABLE "public"."tab_node_latest_heartbeats" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "node_id" uuid NOT NULL,
  "ts" timestamptz NOT NULL DEFAULT now(),
  "heartbeat" bytea NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_node_latest_heartbeats_node_id_uk" UNIQUE ("node_id"),
  CONSTRAINT "tab_node_latest_heartbeats_node_id_fkey" FOREIGN KEY ("node_id") REFERENCES "public"."tab_nodes" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Set comment to table: "tab_node_latest_heartbeats"
COMMENT ON TABLE "public"."tab_node_latest_heartbeats" IS 'Latest heartbeat per node; health reads this row. History stays in tab_node_heartbeats.';
-- Set comment to column: "ts" on table: "tab_node_latest_heartbeats"
COMMENT ON COLUMN "public"."tab_node_latest_heartbeats"."ts" IS 'Database time of the last heartbeat write; writers set it to database time.';
-- Set comment to column: "heartbeat" on table: "tab_node_latest_heartbeats"
COMMENT ON COLUMN "public"."tab_node_latest_heartbeats"."heartbeat" IS 'Serialized OpNetNodeToCtlHeartbeat.';
