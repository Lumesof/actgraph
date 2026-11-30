-- Modify "tab_dag_operators" table
ALTER TABLE "public"."tab_dag_operators" ADD CONSTRAINT "tab_dag_operators_flow_job_id_id_uk" UNIQUE ("flow_job_id", "id");
-- Modify "tab_links" table
ALTER TABLE "public"."tab_links" DROP CONSTRAINT "tab_links_link_class_ck", ADD CONSTRAINT "tab_links_link_class_ck" CHECK ((link_class)::text = ANY ((ARRAY['REGULAR'::character varying, 'REDUCER_SUBLINK'::character varying, 'GATHERER_SUBLINK'::character varying])::text[])), DROP CONSTRAINT "tab_links_link_class_fields_ck", ADD CONSTRAINT "tab_links_link_class_fields_ck" CHECK ((((link_class)::text = 'REGULAR'::text) AND (parent_link_id IS NULL) AND (group_subport IS NULL)) OR (((link_class)::text = 'REDUCER_SUBLINK'::text) AND (parent_link_id IS NOT NULL) AND (group_subport IS NOT NULL)) OR (((link_class)::text = 'GATHERER_SUBLINK'::text) AND (parent_link_id IS NOT NULL) AND (group_subport IS NOT NULL)));
-- Set comment to column: "link_class" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."link_class" IS 'Link class: REGULAR, REDUCER_SUBLINK or GATHERER_SUBLINK.';
-- Set comment to column: "parent_link_id" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."parent_link_id" IS 'Parent link id for REDUCER_SUBLINK and GATHERER_SUBLINK links.';
-- Set comment to column: "group_subport" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."group_subport" IS 'Subport key for REDUCER_SUBLINK and GATHERER_SUBLINK links.';
-- Modify "tab_ports" table
ALTER TABLE "public"."tab_ports" DROP CONSTRAINT "tab_ports_kind_ck", ADD CONSTRAINT "tab_ports_kind_ck" CHECK ((kind)::text = ANY ((ARRAY['INGRESS'::character varying, 'EGRESS'::character varying, 'INGRESS_BRIDGE'::character varying, 'EGRESS_BRIDGE'::character varying, 'MAP'::character varying, 'REDUCE'::character varying, 'SCATTER'::character varying, 'GATHER'::character varying, 'CALL'::character varying, 'SERVICE'::character varying])::text[]));
-- Set comment to column: "kind" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."kind" IS 'Direction: ingress/egress, bridge variants, scatter/gather logical ports (SCATTER, GATHER; MAP and REDUCE are their legacy names), and call ports (CALL on the caller, SERVICE on the callee).';
-- Modify "tab_dag_links" table
ALTER TABLE "public"."tab_dag_links" DROP CONSTRAINT "tab_dag_links_link_type_ck", ADD CONSTRAINT "tab_dag_links_link_type_ck" CHECK ((link_type)::text = ANY ((ARRAY['REGULAR'::character varying, 'SYNC_INJECTOR'::character varying, 'ASYNC_INJECTOR'::character varying, 'SYNC_RETRIEVER'::character varying, 'REDUCER_SUBLINK'::character varying, 'CALL'::character varying, 'GATHERER_SUBLINK'::character varying])::text[])), DROP CONSTRAINT "tab_dag_links_link_type_endpoints_ck", ADD CONSTRAINT "tab_dag_links_link_type_endpoints_ck" CHECK ((((link_type)::text = 'REGULAR'::text) AND (((egress_operator_id IS NULL) AND (egress_port IS NULL)) OR ((egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL))) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_INJECTOR'::text) AND (egress_operator_id IS NULL) AND (egress_port IS NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'ASYNC_INJECTOR'::text) AND (egress_operator_id IS NULL) AND (egress_port IS NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_RETRIEVER'::text) AND (((egress_operator_id IS NULL) AND (egress_port IS NULL)) OR ((egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL))) AND (ingress_operator_id IS NULL) AND (ingress_port IS NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'REDUCER_SUBLINK'::text) AND (egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NOT NULL) AND (group_subport IS NOT NULL)) OR (((link_type)::text = 'CALL'::text) AND (((egress_operator_id IS NULL) AND (egress_port IS NULL)) OR ((egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL))) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'GATHERER_SUBLINK'::text) AND (((egress_operator_id IS NULL) AND (egress_port IS NULL)) OR ((egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL))) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NOT NULL) AND (group_subport IS NOT NULL))), ADD CONSTRAINT "tab_dag_links_gatherer_sublink_name_ck" CHECK (((link_type)::text <> 'GATHERER_SUBLINK'::text) OR ((name)::text = (((parent_link)::text || '/'::text) || (group_subport)::text)));
-- Set comment to column: "link_type" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."link_type" IS 'Link classification: REGULAR, SYNC_INJECTOR, ASYNC_INJECTOR, SYNC_RETRIEVER, REDUCER_SUBLINK, CALL, or GATHERER_SUBLINK.';
-- Set comment to column: "egress_operator_id" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."egress_operator_id" IS 'Single-producer column, superseded by tab_dag_link_egress_endpoints; dropped by the contract schema PR.';
-- Set comment to column: "egress_port" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."egress_port" IS 'Single-producer column, superseded by tab_dag_link_egress_endpoints; dropped by the contract schema PR.';
-- Set comment to column: "parent_link" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."parent_link" IS 'Parent link name for REDUCER_SUBLINK and GATHERER_SUBLINK rows.';
-- Create "tab_dag_link_egress_endpoints" table
CREATE TABLE "public"."tab_dag_link_egress_endpoints" (
  "flow_job_id" uuid NOT NULL,
  "link_name" character varying(128) NOT NULL,
  "egress_operator_id" uuid NOT NULL,
  "egress_port" character varying(128) NOT NULL,
  PRIMARY KEY ("flow_job_id", "link_name", "egress_operator_id", "egress_port"),
  CONSTRAINT "tab_dag_link_egress_endpoints_egress_operator_id_fkey" FOREIGN KEY ("flow_job_id", "egress_operator_id") REFERENCES "public"."tab_dag_operators" ("flow_job_id", "id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_egress_endpoints_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_egress_endpoints_link_fkey" FOREIGN KEY ("flow_job_id", "link_name") REFERENCES "public"."tab_dag_links" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "idx__tab_dag_link_egress_endpoints__egress_operator_id" to table: "tab_dag_link_egress_endpoints"
CREATE INDEX "idx__tab_dag_link_egress_endpoints__egress_operator_id" ON "public"."tab_dag_link_egress_endpoints" ("flow_job_id", "egress_operator_id");
-- Set comment to table: "tab_dag_link_egress_endpoints"
COMMENT ON TABLE "public"."tab_dag_link_egress_endpoints" IS 'Producer endpoints of a DAG link: one row per producer endpoint (operator and egress port) of the link. A link may have several producers.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_link_egress_endpoints"
COMMENT ON COLUMN "public"."tab_dag_link_egress_endpoints"."flow_job_id" IS 'Flow job owning the link.';
-- Set comment to column: "link_name" on table: "tab_dag_link_egress_endpoints"
COMMENT ON COLUMN "public"."tab_dag_link_egress_endpoints"."link_name" IS 'Name of the DAG link (tab_dag_links.name) this producer feeds.';
-- Set comment to column: "egress_operator_id" on table: "tab_dag_link_egress_endpoints"
COMMENT ON COLUMN "public"."tab_dag_link_egress_endpoints"."egress_operator_id" IS 'Producer operator of this endpoint.';
-- Set comment to column: "egress_port" on table: "tab_dag_link_egress_endpoints"
COMMENT ON COLUMN "public"."tab_dag_link_egress_endpoints"."egress_port" IS 'Producer port name on the producer operator.';
-- Set comment to table: "tab_dag_link_groups"
COMMENT ON TABLE "public"."tab_dag_link_groups" IS 'Logical link groups used to model scatterer and gatherer groups (mapper and reducer groups in the legacy names).';
-- Create "tab_dag_scatter_gather_group_bindings" table
CREATE TABLE "public"."tab_dag_scatter_gather_group_bindings" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "scatterer_group" character varying(128) NOT NULL,
  "gatherer_group" character varying(128) NOT NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_flow_job_gatherer_uk" UNIQUE ("flow_job_id", "gatherer_group"),
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_flow_job_scatterer_uk" UNIQUE ("flow_job_id", "scatterer_group"),
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_gatherer_group_fkey" FOREIGN KEY ("flow_job_id", "gatherer_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_scatterer_group_fkey" FOREIGN KEY ("flow_job_id", "scatterer_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_scatter_gather_group_bindings_distinct_groups_ck" CHECK ((scatterer_group)::text <> (gatherer_group)::text)
);
-- Create index "idx__tab_dag_scatter_gather_group_bindings__flow_job_id" to table: "tab_dag_scatter_gather_group_bindings"
CREATE INDEX "idx__tab_dag_scatter_gather_group_bindings__flow_job_id" ON "public"."tab_dag_scatter_gather_group_bindings" ("flow_job_id");
-- Set comment to table: "tab_dag_scatter_gather_group_bindings"
COMMENT ON TABLE "public"."tab_dag_scatter_gather_group_bindings" IS '1:1 scatterer/gatherer link-group bindings for a flow job: each scatterer group is bound to exactly one gatherer group.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_scatter_gather_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_scatter_gather_group_bindings"."flow_job_id" IS 'Flow job owning this scatter/gather group binding.';
-- Set comment to column: "scatterer_group" on table: "tab_dag_scatter_gather_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_scatter_gather_group_bindings"."scatterer_group" IS 'Scatterer link-group name.';
-- Set comment to column: "gatherer_group" on table: "tab_dag_scatter_gather_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_scatter_gather_group_bindings"."gatherer_group" IS 'Gatherer link-group name.';
