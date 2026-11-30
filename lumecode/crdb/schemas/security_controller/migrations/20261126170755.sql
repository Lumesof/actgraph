-- Modify "tab_workload_identities" table
ALTER TABLE "public"."tab_workload_identities" ADD CONSTRAINT "chk__workload_identities__ended_is_pinned" CHECK ((incarnation_ended_at IS NULL) OR (identity_uuid IS NOT NULL)), ADD COLUMN "identity_uuid" uuid NULL, ADD COLUMN "incarnation_ended_at" timestamptz NULL;
-- Create "tab_released_identity_namespaces" table
CREATE TABLE "public"."tab_released_identity_namespaces" (
  "namespace_name" character varying(63) NOT NULL,
  "principal" character varying(256) NOT NULL,
  "identity_uuid" uuid NOT NULL,
  "released_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("namespace_name")
);
-- Set comment to table: "tab_released_identity_namespaces"
COMMENT ON TABLE "public"."tab_released_identity_namespaces" IS 'One row per namespace an ended workload identity released (SC design §8.3 Release): written in the transaction that deletes the ended tab_workload_identities row, and deleted by the removal pass once the namespace and its ServiceAccount are gone.';
