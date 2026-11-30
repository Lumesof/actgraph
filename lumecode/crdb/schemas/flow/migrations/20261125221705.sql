-- Modify "tab_dag_links" table
ALTER TABLE "public"."tab_dag_links" DROP CONSTRAINT "tab_dag_links_reducer_sublink_name_ck", DROP CONSTRAINT "tab_dag_links_link_type_ck", ADD CONSTRAINT "tab_dag_links_link_type_ck" CHECK ((link_type)::text = ANY ((ARRAY['REGULAR'::character varying, 'SYNC_INJECTOR'::character varying, 'ASYNC_INJECTOR'::character varying, 'SYNC_RETRIEVER'::character varying, 'CALL'::character varying, 'GATHERER_SUBLINK'::character varying])::text[])), DROP CONSTRAINT "tab_dag_links_link_type_endpoints_ck", ADD CONSTRAINT "tab_dag_links_link_type_endpoints_ck" CHECK ((((link_type)::text = 'REGULAR'::text) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_INJECTOR'::text) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'ASYNC_INJECTOR'::text) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_RETRIEVER'::text) AND (ingress_operator_id IS NULL) AND (ingress_port IS NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'CALL'::text) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'GATHERER_SUBLINK'::text) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NOT NULL) AND (group_subport IS NOT NULL))), DROP COLUMN "egress_operator_id", DROP COLUMN "egress_port";
-- Set comment to column: "link_type" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."link_type" IS 'Link classification: REGULAR, SYNC_INJECTOR, ASYNC_INJECTOR, SYNC_RETRIEVER, CALL, or GATHERER_SUBLINK.';
-- Set comment to column: "parent_link" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."parent_link" IS 'Parent link name for GATHERER_SUBLINK rows.';
-- Modify "tab_flow_jobs" table
ALTER TABLE "public"."tab_flow_jobs" DROP COLUMN "producer_handle", DROP COLUMN "return_consumer_handle";
-- Modify "tab_links" table
ALTER TABLE "public"."tab_links" DROP CONSTRAINT "tab_links_link_class_ck", ADD CONSTRAINT "tab_links_link_class_ck" CHECK ((link_class)::text = ANY ((ARRAY['REGULAR'::character varying, 'CALL'::character varying, 'GATHERER_SUBLINK'::character varying])::text[])), DROP CONSTRAINT "tab_links_link_class_fields_ck", ADD CONSTRAINT "tab_links_link_class_fields_ck" CHECK ((((link_class)::text = 'REGULAR'::text) AND (parent_link_id IS NULL) AND (group_subport IS NULL)) OR (((link_class)::text = 'CALL'::text) AND (parent_link_id IS NULL) AND (group_subport IS NULL)) OR (((link_class)::text = 'GATHERER_SUBLINK'::text) AND (parent_link_id IS NOT NULL) AND (group_subport IS NOT NULL)));
-- Set comment to column: "link_class" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."link_class" IS 'Link class: REGULAR, CALL or GATHERER_SUBLINK.';
-- Set comment to column: "parent_link_id" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."parent_link_id" IS 'Parent link id for GATHERER_SUBLINK links.';
-- Set comment to column: "group_subport" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."group_subport" IS 'Subport key for GATHERER_SUBLINK links.';
-- Modify "tab_rpc_bridge_links" table
ALTER TABLE "public"."tab_rpc_bridge_links" DROP COLUMN "producer_handle", DROP COLUMN "consumer_handle";
-- Drop "tab_dag_map_reduce_group_bindings" table
DROP TABLE "public"."tab_dag_map_reduce_group_bindings";
