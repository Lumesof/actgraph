-- Create "tab_links" table
CREATE TABLE "public"."tab_links" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "link_name" character varying(128) NOT NULL,
  "controller_id" uuid NOT NULL,
  "payload_type" bytea NOT NULL,
  "link_class" character varying(16) NOT NULL DEFAULT 'REGULAR',
  "parent_link_id" uuid NULL,
  "group_subport" character varying(128) NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_links_link_name_uk" UNIQUE ("controller_id", "link_name"),
  CONSTRAINT "tab_links_parent_link_id_fkey" FOREIGN KEY ("parent_link_id") REFERENCES "public"."tab_links" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_links_group_subport_slash_ck" CHECK ((group_subport IS NULL) OR (strpos((group_subport)::text, '/'::text) = 0)),
  CONSTRAINT "tab_links_link_class_ck" CHECK ((link_class)::text = ANY ((ARRAY['REGULAR'::character varying, 'REDUCER_SUBLINK'::character varying])::text[])),
  CONSTRAINT "tab_links_link_class_fields_ck" CHECK ((((link_class)::text = 'REGULAR'::text) AND (parent_link_id IS NULL) AND (group_subport IS NULL)) OR (((link_class)::text = 'REDUCER_SUBLINK'::text) AND (parent_link_id IS NOT NULL) AND (group_subport IS NOT NULL))),
  CONSTRAINT "tab_links_parent_not_self_ck" CHECK ((parent_link_id IS NULL) OR (parent_link_id <> id))
);
-- Create index "idx__tab_links__link_name" to table: "tab_links"
CREATE INDEX "idx__tab_links__link_name" ON "public"."tab_links" ("link_name");
-- Create index "idx__tab_links__parent_link_id" to table: "tab_links"
CREATE INDEX "idx__tab_links__parent_link_id" ON "public"."tab_links" ("parent_link_id");
-- Create index "tab_links_controller_parent_subport_uk" to table: "tab_links"
CREATE UNIQUE INDEX "tab_links_controller_parent_subport_uk" ON "public"."tab_links" ("controller_id", "parent_link_id", "group_subport") WHERE ((parent_link_id IS NOT NULL) AND (group_subport IS NOT NULL));
-- Set comment to table: "tab_links"
COMMENT ON TABLE "public"."tab_links" IS 'OpNet fabric links (logical channels carrying a specific payload type).';
-- Set comment to column: "link_name" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."link_name" IS 'Stable identifier used in the OpNet domain.';
-- Set comment to column: "controller_id" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."controller_id" IS 'Id of the opnet controller controlling this link.';
-- Set comment to column: "payload_type" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."payload_type" IS 'Serialized protobuf depicting the payload type.';
-- Set comment to column: "link_class" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."link_class" IS 'Link class: REGULAR or REDUCER_SUBLINK.';
-- Set comment to column: "parent_link_id" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."parent_link_id" IS 'Parent link id for REDUCER_SUBLINK links.';
-- Set comment to column: "group_subport" on table: "tab_links"
COMMENT ON COLUMN "public"."tab_links"."group_subport" IS 'Reducer subport key for REDUCER_SUBLINK links.';
-- Create "tab_clusters" table
CREATE TABLE "public"."tab_clusters" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "name" character varying(128) NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id")
);
-- Create index "idx__tab_clusters__name" to table: "tab_clusters"
CREATE INDEX "idx__tab_clusters__name" ON "public"."tab_clusters" ("name");
-- Create index "idxu__tab_clusters__name__active" to table: "tab_clusters"
CREATE UNIQUE INDEX "idxu__tab_clusters__name__active" ON "public"."tab_clusters" ("name");
-- Set comment to table: "tab_clusters"
COMMENT ON TABLE "public"."tab_clusters" IS 'Customer clusters. Active cluster names are unique globally.';
-- Create "tab_controllers" table
CREATE TABLE "public"."tab_controllers" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "usecase" character varying(32) NOT NULL,
  "name" character varying(128) NOT NULL,
  "cluster_id" uuid NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_controllers_cluster_id_fkey" FOREIGN KEY ("cluster_id") REFERENCES "public"."tab_clusters" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_controllers_usecase_ck" CHECK ((usecase)::text = ANY ((ARRAY['OPERATORS'::character varying, 'VIRTUAL_MACHINES'::character varying])::text[]))
);
-- Create index "idx__tab_controllers__name" to table: "tab_controllers"
CREATE INDEX "idx__tab_controllers__name" ON "public"."tab_controllers" ("name");
-- Create index "tab_controllers_cluster_id_name_uk" to table: "tab_controllers"
CREATE UNIQUE INDEX "tab_controllers_cluster_id_name_uk" ON "public"."tab_controllers" ("cluster_id", "name");
-- Set comment to table: "tab_controllers"
COMMENT ON TABLE "public"."tab_controllers" IS 'OpNet controllers; own nodes and links; belong to a customer cluster.';
-- Set comment to column: "usecase" on table: "tab_controllers"
COMMENT ON COLUMN "public"."tab_controllers"."usecase" IS 'Use case.';
-- Set comment to column: "name" on table: "tab_controllers"
COMMENT ON COLUMN "public"."tab_controllers"."name" IS 'Stable identifier within a cluster.';
-- Set comment to column: "cluster_id" on table: "tab_controllers"
COMMENT ON COLUMN "public"."tab_controllers"."cluster_id" IS 'Customer cluster id.';
-- Create "tab_nodes" table
CREATE TABLE "public"."tab_nodes" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "name" character varying(128) NOT NULL,
  "controller_id" uuid NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "connection_status" character varying(16) NOT NULL DEFAULT 'DISCONNECTED',
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_nodes_node_name_uk" UNIQUE ("controller_id", "name"),
  CONSTRAINT "tab_nodes_controller_id_fkey" FOREIGN KEY ("controller_id") REFERENCES "public"."tab_controllers" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_nodes_connection_status_ck" CHECK ((connection_status)::text = ANY ((ARRAY['CONNECTED'::character varying, 'DISCONNECTED'::character varying])::text[]))
);
-- Create index "idx__tab_nodes__node_name" to table: "tab_nodes"
CREATE INDEX "idx__tab_nodes__node_name" ON "public"."tab_nodes" ("name");
-- Set comment to table: "tab_nodes"
COMMENT ON TABLE "public"."tab_nodes" IS 'OpNet nodes, addressable by stable node name.';
-- Set comment to column: "name" on table: "tab_nodes"
COMMENT ON COLUMN "public"."tab_nodes"."name" IS 'Stable identifier used in the OpNet domain.';
-- Set comment to column: "controller_id" on table: "tab_nodes"
COMMENT ON COLUMN "public"."tab_nodes"."controller_id" IS 'Id of the opnet controller controling this node.';
-- Set comment to column: "connection_status" on table: "tab_nodes"
COMMENT ON COLUMN "public"."tab_nodes"."connection_status" IS 'Connection status for the node';
-- Create "tab_ports" table
CREATE TABLE "public"."tab_ports" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "name" character varying(32) NOT NULL,
  "node_id" uuid NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "kind" character varying(32) NOT NULL DEFAULT 'INGRESS',
  "payload_type" bytea NOT NULL,
  "activity_status" character varying(16) NOT NULL DEFAULT 'INACTIVE',
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_ports_port_name_uk" UNIQUE ("node_id", "name"),
  CONSTRAINT "tab_ports_node_id_fkey" FOREIGN KEY ("node_id") REFERENCES "public"."tab_nodes" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_nodes_activity_status_ck" CHECK ((activity_status)::text = ANY ((ARRAY['ACTIVE'::character varying, 'INACTIVE'::character varying])::text[])),
  CONSTRAINT "tab_ports_kind_ck" CHECK ((kind)::text = ANY ((ARRAY['INGRESS'::character varying, 'EGRESS'::character varying, 'INGRESS_BRIDGE'::character varying, 'EGRESS_BRIDGE'::character varying, 'MAP'::character varying, 'REDUCE'::character varying])::text[])),
  CONSTRAINT "tab_ports_name_slash_ck" CHECK (strpos((name)::text, '/'::text) = 0)
);
-- Create index "idx__tab_ports__node_id" to table: "tab_ports"
CREATE INDEX "idx__tab_ports__node_id" ON "public"."tab_ports" ("node_id");
-- Set comment to table: "tab_ports"
COMMENT ON TABLE "public"."tab_ports" IS 'OpNet ports, addressable by stable port name.';
-- Set comment to column: "name" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."name" IS 'Stable identifier used within an OpNet node.';
-- Set comment to column: "node_id" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."node_id" IS 'Id of the node to which the port belongs.';
-- Set comment to column: "kind" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."kind" IS 'Direction: ingress/egress, bridge variants, and map/reduce logical ports.';
-- Set comment to column: "payload_type" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."payload_type" IS 'Serialized protobuf depicting the payload type.';
-- Set comment to column: "activity_status" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."activity_status" IS 'Port''s activity status: ACTIVE or INACTIVE';
-- Create "join_port_link_bindings" table
CREATE TABLE "public"."join_port_link_bindings" (
  "port_id" uuid NOT NULL,
  "link_id" uuid NOT NULL,
  PRIMARY KEY ("port_id", "link_id"),
  CONSTRAINT "join_port_link_bindings_link_id_fkey" FOREIGN KEY ("link_id") REFERENCES "public"."tab_links" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "join_port_link_bindings_port_id_fkey" FOREIGN KEY ("port_id") REFERENCES "public"."tab_ports" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "idx__join_port_link_bindings__link_id" to table: "join_port_link_bindings"
CREATE INDEX "idx__join_port_link_bindings__link_id" ON "public"."join_port_link_bindings" ("link_id");
-- Set comment to table: "join_port_link_bindings"
COMMENT ON TABLE "public"."join_port_link_bindings" IS 'Bindings declaring which link each node port connects to.';
-- Create "tab_flow_jobs" table
CREATE TABLE "public"."tab_flow_jobs" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "serialized_dag" text NOT NULL,
  "status" character varying(16) NOT NULL DEFAULT 'SUBMITTED',
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "last_action_ts" timestamptz NOT NULL DEFAULT now(),
  "job_starter_id" uuid NULL,
  "job_starter_ts" timestamptz NULL,
  "mutation_lease_owner_id" uuid NULL,
  "mutation_lease_token" uuid NULL,
  "mutation_lease_expires_ts" timestamptz NULL,
  "owner" character varying(128) NOT NULL,
  "cluster_id" uuid NOT NULL,
  "controller_id" uuid NULL,
  "app_id" character varying(256) NULL,
  "job_type" character varying(16) NULL,
  "bridge_ingress_link_ref" character varying(1024) NULL,
  "producer_handle" character varying(1024) NULL,
  "return_queue_link_ref" character varying(1024) NULL,
  "return_consumer_handle" character varying(1024) NULL,
  "substrate" character varying(64) NULL,
  "contains_loops" boolean NOT NULL DEFAULT false,
  "startup_policy" jsonb NOT NULL DEFAULT '{}',
  "job_termination_reason" character varying(1024) NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_flow_jobs_controller_id_uk" UNIQUE ("controller_id"),
  CONSTRAINT "tab_flow_jobs_cluster_id_fkey" FOREIGN KEY ("cluster_id") REFERENCES "public"."tab_clusters" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_flow_jobs_controller_id_fkey" FOREIGN KEY ("controller_id") REFERENCES "public"."tab_controllers" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_flow_jobs_job_type_ck" CHECK ((job_type)::text = ANY ((ARRAY['SYNCHRONOUS'::character varying, 'ASYNCHRONOUS'::character varying])::text[])),
  CONSTRAINT "tab_flow_jobs_mutation_lease_fields_ck" CHECK (((mutation_lease_owner_id IS NULL) = (mutation_lease_token IS NULL)) AND ((mutation_lease_token IS NULL) = (mutation_lease_expires_ts IS NULL))),
  CONSTRAINT "tab_flow_jobs_status_ck" CHECK ((status)::text = ANY ((ARRAY['SUBMITTED'::character varying, 'CREATED'::character varying, 'READY'::character varying, 'STARTED'::character varying, 'FINISHED'::character varying, 'FAILED'::character varying, 'CANCEL_PENDING'::character varying, 'CANCELLED'::character varying])::text[]))
);
-- Create index "idx__tab_flow_jobs__app_id" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__app_id" ON "public"."tab_flow_jobs" ("app_id");
-- Create index "idx__tab_flow_jobs__bridge_ingress_link_ref" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__bridge_ingress_link_ref" ON "public"."tab_flow_jobs" ("bridge_ingress_link_ref");
-- Create index "idx__tab_flow_jobs__cluster_id" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__cluster_id" ON "public"."tab_flow_jobs" ("cluster_id");
-- Create index "idx__tab_flow_jobs__mutation_lease_scan" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__mutation_lease_scan" ON "public"."tab_flow_jobs" ("cluster_id", "status", "mutation_lease_expires_ts", "last_action_ts");
-- Create index "idx__tab_flow_jobs__owner" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__owner" ON "public"."tab_flow_jobs" ("owner");
-- Create index "idx__tab_flow_jobs__status" to table: "tab_flow_jobs"
CREATE INDEX "idx__tab_flow_jobs__status" ON "public"."tab_flow_jobs" ("status");
-- Create index "tab_flow_jobs_cluster_id_app_id_non_terminal_uk" to table: "tab_flow_jobs"
CREATE UNIQUE INDEX "tab_flow_jobs_cluster_id_app_id_non_terminal_uk" ON "public"."tab_flow_jobs" ("cluster_id", "app_id") WHERE ((app_id IS NOT NULL) AND ((status)::text <> ALL (ARRAY[('FINISHED'::character varying)::text, ('FAILED'::character varying)::text, ('CANCELLED'::character varying)::text])));
-- Set comment to table: "tab_flow_jobs"
COMMENT ON TABLE "public"."tab_flow_jobs" IS 'Flow server jobs created per customer cluster.';
-- Set comment to column: "id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."id" IS 'Randomly generated identifier.';
-- Set comment to column: "serialized_dag" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."serialized_dag" IS 'Serialized DAG describing the job topology.';
-- Set comment to column: "status" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."status" IS 'Lifecycle status for the job.';
-- Set comment to column: "last_action_ts" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."last_action_ts" IS 'Time of last lifecycle action on this job';
-- Set comment to column: "job_starter_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."job_starter_id" IS 'UUID of the StartJob caller that claimed startup for this job.';
-- Set comment to column: "job_starter_ts" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."job_starter_ts" IS 'Time when the current job_starter_id claim was recorded.';
-- Set comment to column: "mutation_lease_owner_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."mutation_lease_owner_id" IS 'Service instance identifier that currently owns job mutation work for this job.';
-- Set comment to column: "mutation_lease_token" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."mutation_lease_token" IS 'Unique job mutation lease token used for CAS-safe renew, release, and terminal updates.';
-- Set comment to column: "mutation_lease_expires_ts" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."mutation_lease_expires_ts" IS 'Job mutation lease expiry timestamp after which another service may take over this job.';
-- Set comment to column: "owner" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."owner" IS 'Cluster user that submitted the job.';
-- Set comment to column: "cluster_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."cluster_id" IS 'Cluster that owns the job.';
-- Set comment to column: "controller_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."controller_id" IS 'OpNet controller responsible for this job.';
-- Set comment to column: "app_id" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."app_id" IS 'Stable external application identifier for bridge-enabled jobs.';
-- Set comment to column: "job_type" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."job_type" IS 'Inferred job type. SYNCHRONOUS jobs support RPC bridge responses; ASYNCHRONOUS jobs do not.';
-- Set comment to column: "bridge_ingress_link_ref" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."bridge_ingress_link_ref" IS 'Resolved bridge ingress link reference for bridge-enabled jobs.';
-- Set comment to column: "producer_handle" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."producer_handle" IS 'Opaque producer handle used for injector publishes.';
-- Set comment to column: "return_queue_link_ref" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."return_queue_link_ref" IS 'Resolved return-queue link reference for substrate call/return jobs.';
-- Set comment to column: "return_consumer_handle" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."return_consumer_handle" IS 'Opaque consumer handle used to dequeue synchronous return messages.';
-- Set comment to column: "substrate" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."substrate" IS 'OpNet transport substrate backing this job''s controller.';
-- Set comment to column: "contains_loops" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."contains_loops" IS 'Whether the submitted job DAG contains one or more loops.';
-- Set comment to column: "startup_policy" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."startup_policy" IS 'Validated startup policy overrides captured at SubmitJob.';
-- Set comment to column: "job_termination_reason" on table: "tab_flow_jobs"
COMMENT ON COLUMN "public"."tab_flow_jobs"."job_termination_reason" IS 'Reason for terminating the job.';
-- Create "tab_dag_operators" table
CREATE TABLE "public"."tab_dag_operators" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "name" character varying(128) NOT NULL,
  "image_url" character varying(1024) NOT NULL,
  "is_entry_point" boolean NOT NULL DEFAULT false,
  "info" jsonb NOT NULL DEFAULT '{}',
  "serialized_operator" bytea NOT NULL,
  "policy" bytea NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_operators_flow_job_id_name_uk" UNIQUE ("flow_job_id", "name"),
  CONSTRAINT "tab_dag_operators_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "idx__tab_dag_operators__flow_job_id" to table: "tab_dag_operators"
CREATE INDEX "idx__tab_dag_operators__flow_job_id" ON "public"."tab_dag_operators" ("flow_job_id");
-- Set comment to table: "tab_dag_operators"
COMMENT ON TABLE "public"."tab_dag_operators" IS 'Operators extracted from a flow job DAG.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."flow_job_id" IS 'Flow job owning this DAG operator.';
-- Set comment to column: "name" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."name" IS 'Operator name unique within the flow job DAG.';
-- Set comment to column: "image_url" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."image_url" IS 'URL of the operator image.';
-- Set comment to column: "is_entry_point" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."is_entry_point" IS 'Whether this operator is the DAG entrypoint.';
-- Set comment to column: "info" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."info" IS 'Info map from Operator.info.';
-- Set comment to column: "serialized_operator" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."serialized_operator" IS 'Serialized Operator proto (includes ports).';
-- Set comment to column: "policy" on table: "tab_dag_operators"
COMMENT ON COLUMN "public"."tab_dag_operators"."policy" IS 'Serialized OperatorInstancePolicy proto.';
-- Create "tab_dag_link_groups" table
CREATE TABLE "public"."tab_dag_link_groups" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "name" character varying(128) NOT NULL,
  "anchor_operator_id" uuid NOT NULL,
  "anchor_port" character varying(128) NOT NULL,
  "root_link" character varying(128) NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_link_groups_flow_job_id_name_uk" UNIQUE ("flow_job_id", "name"),
  CONSTRAINT "tab_dag_link_groups_anchor_operator_id_fkey" FOREIGN KEY ("anchor_operator_id") REFERENCES "public"."tab_dag_operators" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_groups_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_groups_anchor_port_slash_ck" CHECK (strpos((anchor_port)::text, '/'::text) = 0)
);
-- Create index "idx__tab_dag_link_groups__flow_job_id" to table: "tab_dag_link_groups"
CREATE INDEX "idx__tab_dag_link_groups__flow_job_id" ON "public"."tab_dag_link_groups" ("flow_job_id");
-- Set comment to table: "tab_dag_link_groups"
COMMENT ON TABLE "public"."tab_dag_link_groups" IS 'Logical link groups used to model mapper and reducer groups.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_link_groups"
COMMENT ON COLUMN "public"."tab_dag_link_groups"."flow_job_id" IS 'Flow job owning this link group.';
-- Set comment to column: "name" on table: "tab_dag_link_groups"
COMMENT ON COLUMN "public"."tab_dag_link_groups"."name" IS 'Link group name unique within a flow job.';
-- Set comment to column: "anchor_operator_id" on table: "tab_dag_link_groups"
COMMENT ON COLUMN "public"."tab_dag_link_groups"."anchor_operator_id" IS 'Operator owning the anchor port for this link group.';
-- Set comment to column: "anchor_port" on table: "tab_dag_link_groups"
COMMENT ON COLUMN "public"."tab_dag_link_groups"."anchor_port" IS 'Anchor port name on the anchor operator.';
-- Set comment to column: "root_link" on table: "tab_dag_link_groups"
COMMENT ON COLUMN "public"."tab_dag_link_groups"."root_link" IS 'Optional root link name for the link group.';
-- Create "tab_dag_links" table
CREATE TABLE "public"."tab_dag_links" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "name" character varying(128) NOT NULL,
  "link_type" character varying(16) NOT NULL DEFAULT 'REGULAR',
  "egress_operator_id" uuid NULL,
  "egress_port" character varying(128) NULL,
  "ingress_operator_id" uuid NULL,
  "ingress_port" character varying(128) NULL,
  "payload_type" bytea NOT NULL,
  "link_id" uuid NOT NULL,
  "parent_link" character varying(128) NULL,
  "link_group" character varying(128) NULL,
  "group_subport" character varying(128) NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_links_flow_job_id_name_uk" UNIQUE ("flow_job_id", "name"),
  CONSTRAINT "tab_dag_links_egress_operator_id_fkey" FOREIGN KEY ("egress_operator_id") REFERENCES "public"."tab_dag_operators" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_links_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_links_ingress_operator_id_fkey" FOREIGN KEY ("ingress_operator_id") REFERENCES "public"."tab_dag_operators" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_links_link_group_fkey" FOREIGN KEY ("flow_job_id", "link_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_dag_links_link_id_fkey" FOREIGN KEY ("link_id") REFERENCES "public"."tab_links" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_dag_links_group_subport_slash_ck" CHECK ((group_subport IS NULL) OR (strpos((group_subport)::text, '/'::text) = 0)),
  CONSTRAINT "tab_dag_links_link_type_ck" CHECK ((link_type)::text = ANY ((ARRAY['REGULAR'::character varying, 'SYNC_INJECTOR'::character varying, 'ASYNC_INJECTOR'::character varying, 'SYNC_RETRIEVER'::character varying, 'REDUCER_SUBLINK'::character varying])::text[])),
  CONSTRAINT "tab_dag_links_link_type_endpoints_ck" CHECK ((((link_type)::text = 'REGULAR'::text) AND (egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_INJECTOR'::text) AND (egress_operator_id IS NULL) AND (egress_port IS NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'ASYNC_INJECTOR'::text) AND (egress_operator_id IS NULL) AND (egress_port IS NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'SYNC_RETRIEVER'::text) AND (egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL) AND (ingress_operator_id IS NULL) AND (ingress_port IS NULL) AND (parent_link IS NULL) AND (group_subport IS NULL)) OR (((link_type)::text = 'REDUCER_SUBLINK'::text) AND (egress_operator_id IS NOT NULL) AND (egress_port IS NOT NULL) AND (ingress_operator_id IS NOT NULL) AND (ingress_port IS NOT NULL) AND (parent_link IS NOT NULL) AND (group_subport IS NOT NULL))),
  CONSTRAINT "tab_dag_links_reducer_sublink_name_ck" CHECK (((link_type)::text <> 'REDUCER_SUBLINK'::text) OR ((name)::text = (((parent_link)::text || '/'::text) || (group_subport)::text)))
);
-- Create index "idx__tab_dag_links__flow_job_id" to table: "tab_dag_links"
CREATE INDEX "idx__tab_dag_links__flow_job_id" ON "public"."tab_dag_links" ("flow_job_id");
-- Create index "idx__tab_dag_links__link_group" to table: "tab_dag_links"
CREATE INDEX "idx__tab_dag_links__link_group" ON "public"."tab_dag_links" ("flow_job_id", "link_group");
-- Create index "idx__tab_dag_links__link_id" to table: "tab_dag_links"
CREATE INDEX "idx__tab_dag_links__link_id" ON "public"."tab_dag_links" ("link_id");
-- Create index "tab_dag_links_flow_job_id_parent_link_group_subport_uk" to table: "tab_dag_links"
CREATE UNIQUE INDEX "tab_dag_links_flow_job_id_parent_link_group_subport_uk" ON "public"."tab_dag_links" ("flow_job_id", "parent_link", "group_subport") WHERE ((parent_link IS NOT NULL) AND (group_subport IS NOT NULL));
-- Set comment to table: "tab_dag_links"
COMMENT ON TABLE "public"."tab_dag_links" IS 'Links extracted from a flow job DAG.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."flow_job_id" IS 'Flow job owning this DAG link.';
-- Set comment to column: "name" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."name" IS 'Link name unique within the flow job DAG.';
-- Set comment to column: "link_type" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."link_type" IS 'Link classification: REGULAR, SYNC_INJECTOR, ASYNC_INJECTOR, SYNC_RETRIEVER, or REDUCER_SUBLINK.';
-- Set comment to column: "egress_operator_id" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."egress_operator_id" IS 'Producer operator for the link.';
-- Set comment to column: "egress_port" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."egress_port" IS 'Producer port name.';
-- Set comment to column: "ingress_operator_id" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."ingress_operator_id" IS 'Consumer operator for the link.';
-- Set comment to column: "ingress_port" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."ingress_port" IS 'Consumer port name.';
-- Set comment to column: "payload_type" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."payload_type" IS 'Serialized OpNetPayloadType.';
-- Set comment to column: "link_id" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."link_id" IS 'Foreign key to provisioned tab_links row.';
-- Set comment to column: "parent_link" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."parent_link" IS 'Parent link name for REDUCER_SUBLINK rows.';
-- Set comment to column: "link_group" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."link_group" IS 'Optional link group membership for this DAG link.';
-- Set comment to column: "group_subport" on table: "tab_dag_links"
COMMENT ON COLUMN "public"."tab_dag_links"."group_subport" IS 'Subport key for grouped links.';
-- Create "tab_dag_link_group_sublinks" table
CREATE TABLE "public"."tab_dag_link_group_sublinks" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "link_group" character varying(128) NOT NULL,
  "subport" character varying(128) NOT NULL,
  "link_name" character varying(128) NOT NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_link_group_sublinks_flow_job_group_subport_uk" UNIQUE ("flow_job_id", "link_group", "subport"),
  CONSTRAINT "tab_dag_link_group_sublinks_flow_job_link_name_uk" UNIQUE ("flow_job_id", "link_name"),
  CONSTRAINT "tab_dag_link_group_sublinks_group_fkey" FOREIGN KEY ("flow_job_id", "link_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_group_sublinks_link_name_fkey" FOREIGN KEY ("flow_job_id", "link_name") REFERENCES "public"."tab_dag_links" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_link_group_sublinks_subport_slash_ck" CHECK (strpos((subport)::text, '/'::text) = 0)
);
-- Create index "idx__tab_dag_link_group_sublinks__flow_job_id" to table: "tab_dag_link_group_sublinks"
CREATE INDEX "idx__tab_dag_link_group_sublinks__flow_job_id" ON "public"."tab_dag_link_group_sublinks" ("flow_job_id");
-- Set comment to table: "tab_dag_link_group_sublinks"
COMMENT ON TABLE "public"."tab_dag_link_group_sublinks" IS 'Mapping from link-group subports to DAG link names.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_link_group_sublinks"
COMMENT ON COLUMN "public"."tab_dag_link_group_sublinks"."flow_job_id" IS 'Flow job owning this sublink mapping.';
-- Set comment to column: "link_group" on table: "tab_dag_link_group_sublinks"
COMMENT ON COLUMN "public"."tab_dag_link_group_sublinks"."link_group" IS 'Name of the owning link group.';
-- Set comment to column: "subport" on table: "tab_dag_link_group_sublinks"
COMMENT ON COLUMN "public"."tab_dag_link_group_sublinks"."subport" IS 'Subport name in the group namespace.';
-- Set comment to column: "link_name" on table: "tab_dag_link_group_sublinks"
COMMENT ON COLUMN "public"."tab_dag_link_group_sublinks"."link_name" IS 'DAG link name for the subport.';
-- Create "tab_dag_map_reduce_group_bindings" table
CREATE TABLE "public"."tab_dag_map_reduce_group_bindings" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "mapper_group" character varying(128) NOT NULL,
  "reducer_group" character varying(128) NOT NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_dag_map_reduce_group_bindings_flow_job_mapper_group_uk" UNIQUE ("flow_job_id", "mapper_group"),
  CONSTRAINT "tab_dag_map_reduce_group_bindings_flow_job_reducer_group_uk" UNIQUE ("flow_job_id", "reducer_group"),
  CONSTRAINT "tab_dag_map_reduce_group_bindings_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_map_reduce_group_bindings_mapper_group_fkey" FOREIGN KEY ("flow_job_id", "mapper_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_map_reduce_group_bindings_reducer_group_fkey" FOREIGN KEY ("flow_job_id", "reducer_group") REFERENCES "public"."tab_dag_link_groups" ("flow_job_id", "name") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_dag_map_reduce_group_bindings_distinct_groups_ck" CHECK ((mapper_group)::text <> (reducer_group)::text)
);
-- Create index "idx__tab_dag_map_reduce_group_bindings__flow_job_id" to table: "tab_dag_map_reduce_group_bindings"
CREATE INDEX "idx__tab_dag_map_reduce_group_bindings__flow_job_id" ON "public"."tab_dag_map_reduce_group_bindings" ("flow_job_id");
-- Set comment to table: "tab_dag_map_reduce_group_bindings"
COMMENT ON TABLE "public"."tab_dag_map_reduce_group_bindings" IS '1:1 mapper/reducer link-group bindings for a flow job.';
-- Set comment to column: "flow_job_id" on table: "tab_dag_map_reduce_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_map_reduce_group_bindings"."flow_job_id" IS 'Flow job owning this map/reduce group binding.';
-- Set comment to column: "mapper_group" on table: "tab_dag_map_reduce_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_map_reduce_group_bindings"."mapper_group" IS 'Mapper link-group name.';
-- Set comment to column: "reducer_group" on table: "tab_dag_map_reduce_group_bindings"
COMMENT ON COLUMN "public"."tab_dag_map_reduce_group_bindings"."reducer_group" IS 'Reducer link-group name.';
-- Create "tab_executors" table
CREATE TABLE "public"."tab_executors" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "flow_job_id" uuid NOT NULL,
  "name" character varying(256) NOT NULL,
  "executor_type" character varying(64) NOT NULL,
  "serialized_executor" bytea NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_executors_flow_job_id_name_uk" UNIQUE ("flow_job_id", "name"),
  CONSTRAINT "tab_executors_flow_job_id_fkey" FOREIGN KEY ("flow_job_id") REFERENCES "public"."tab_flow_jobs" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "idx__tab_executors__flow_job_id" to table: "tab_executors"
CREATE INDEX "idx__tab_executors__flow_job_id" ON "public"."tab_executors" ("flow_job_id");
-- Set comment to table: "tab_executors"
COMMENT ON TABLE "public"."tab_executors" IS 'Runtime executors declared for a flow job.';
-- Set comment to column: "flow_job_id" on table: "tab_executors"
COMMENT ON COLUMN "public"."tab_executors"."flow_job_id" IS 'Owns this executor.';
-- Set comment to column: "name" on table: "tab_executors"
COMMENT ON COLUMN "public"."tab_executors"."name" IS 'Identifier unique within the owning flow job.';
-- Set comment to column: "executor_type" on table: "tab_executors"
COMMENT ON COLUMN "public"."tab_executors"."executor_type" IS 'Executor type (e.g., PROCESS_GROUP_EXECUTOR).';
-- Set comment to column: "serialized_executor" on table: "tab_executors"
COMMENT ON COLUMN "public"."tab_executors"."serialized_executor" IS 'Opaque payload for deserializing a prepared executor.';
-- Create "tab_heartbeat_response_overrides" table
CREATE TABLE "public"."tab_heartbeat_response_overrides" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "node_id" uuid NOT NULL,
  "ts" timestamptz NOT NULL DEFAULT now(),
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "resp_override" bytea NOT NULL,
  "num_deliveries" bigint NOT NULL DEFAULT 0,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_heartbeat_response_overrides_node_id_uk" UNIQUE ("node_id"),
  CONSTRAINT "tab_heartbeat_response_overrides_node_id_fkey" FOREIGN KEY ("node_id") REFERENCES "public"."tab_nodes" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Set comment to table: "tab_heartbeat_response_overrides"
COMMENT ON TABLE "public"."tab_heartbeat_response_overrides" IS 'Overrides for heartbeat responses sent to nodes.';
-- Set comment to column: "node_id" on table: "tab_heartbeat_response_overrides"
COMMENT ON COLUMN "public"."tab_heartbeat_response_overrides"."node_id" IS 'Id of the node receiving the response override.';
-- Set comment to column: "ts" on table: "tab_heartbeat_response_overrides"
COMMENT ON COLUMN "public"."tab_heartbeat_response_overrides"."ts" IS 'Timestamp when the override was recorded.';
-- Set comment to column: "resp_override" on table: "tab_heartbeat_response_overrides"
COMMENT ON COLUMN "public"."tab_heartbeat_response_overrides"."resp_override" IS 'Serialized heartbeat response override.';
-- Set comment to column: "num_deliveries" on table: "tab_heartbeat_response_overrides"
COMMENT ON COLUMN "public"."tab_heartbeat_response_overrides"."num_deliveries" IS 'Number of times the override has been delivered.';
-- Create "tab_node_heartbeats" table
CREATE TABLE "public"."tab_node_heartbeats" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "node_id" uuid NOT NULL,
  "ts" timestamptz NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "heartbeat" bytea NOT NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_node_heartbeats_node_id_fkey" FOREIGN KEY ("node_id") REFERENCES "public"."tab_nodes" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "idx__tab_node_heartbeats__node_id_ts" to table: "tab_node_heartbeats"
CREATE INDEX "idx__tab_node_heartbeats__node_id_ts" ON "public"."tab_node_heartbeats" ("node_id", "ts");
-- Create index "idx__tab_node_heartbeats__ts" to table: "tab_node_heartbeats"
CREATE INDEX "idx__tab_node_heartbeats__ts" ON "public"."tab_node_heartbeats" ("ts");
-- Set comment to table: "tab_node_heartbeats"
COMMENT ON TABLE "public"."tab_node_heartbeats" IS 'Recorded heartbeats from nodes to controller.';
-- Set comment to column: "heartbeat" on table: "tab_node_heartbeats"
COMMENT ON COLUMN "public"."tab_node_heartbeats"."heartbeat" IS 'Serialized OpNetNodeToCtlHeartbeat.';
-- Create "tab_operator_instances" table
CREATE TABLE "public"."tab_operator_instances" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "operator_id" uuid NOT NULL,
  "slot_index" integer NULL,
  "attempt" integer NOT NULL DEFAULT 1,
  "state" character varying(32) NOT NULL DEFAULT 'READY_TO_LAUNCH',
  "node_id" uuid NOT NULL,
  "executor_id" uuid NULL,
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_operator_instances_executor_id_uk" UNIQUE ("executor_id"),
  CONSTRAINT "tab_operator_instances_node_id_uk" UNIQUE ("node_id"),
  CONSTRAINT "tab_operator_instances_executor_id_fkey" FOREIGN KEY ("executor_id") REFERENCES "public"."tab_executors" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_operator_instances_node_id_fkey" FOREIGN KEY ("node_id") REFERENCES "public"."tab_nodes" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "tab_operator_instances_operator_id_fkey" FOREIGN KEY ("operator_id") REFERENCES "public"."tab_dag_operators" ("id") ON UPDATE NO ACTION ON DELETE CASCADE
);
-- Create index "tab_operator_instances_operator_id_slot_index_uk" to table: "tab_operator_instances"
CREATE UNIQUE INDEX "tab_operator_instances_operator_id_slot_index_uk" ON "public"."tab_operator_instances" ("operator_id", "slot_index") WHERE (slot_index IS NOT NULL);
-- Set comment to table: "tab_operator_instances"
COMMENT ON TABLE "public"."tab_operator_instances" IS 'Logical operator-instance slots bound to the current node and executor materialization.';
-- Set comment to column: "id" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."id" IS 'Randomly generated identifier.';
-- Set comment to column: "operator_id" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."operator_id" IS 'Referenced DAG operator.';
-- Set comment to column: "slot_index" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."slot_index" IS 'Stable replica slot index for this logical operator instance.';
-- Set comment to column: "attempt" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."attempt" IS 'Current physical materialization attempt number for this logical slot.';
-- Set comment to column: "state" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."state" IS 'Lifecycle state for the current logical operator instance.';
-- Set comment to column: "node_id" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."node_id" IS 'OpNet node responsible for this operator instance.';
-- Set comment to column: "executor_id" on table: "tab_operator_instances"
COMMENT ON COLUMN "public"."tab_operator_instances"."executor_id" IS 'Executor running this operator instance.';
-- Create "tab_rpc_bridge_links" table
CREATE TABLE "public"."tab_rpc_bridge_links" (
  "id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "cluster_id" uuid NOT NULL,
  "replica_id" character varying(128) NOT NULL,
  "controller_id" uuid NULL,
  "link_id" uuid NOT NULL,
  "link_ref" character varying(1024) NOT NULL,
  "producer_handle" character varying(1024) NULL,
  "consumer_handle" character varying(1024) NULL,
  "substrate" character varying(64) NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("id"),
  CONSTRAINT "tab_rpc_bridge_links_cluster_id_link_id_uk" UNIQUE ("cluster_id", "link_id"),
  CONSTRAINT "tab_rpc_bridge_links_cluster_id_replica_id_uk" UNIQUE ("cluster_id", "replica_id"),
  CONSTRAINT "tab_rpc_bridge_links_cluster_id_fkey" FOREIGN KEY ("cluster_id") REFERENCES "public"."tab_clusters" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_rpc_bridge_links_controller_id_fkey" FOREIGN KEY ("controller_id") REFERENCES "public"."tab_controllers" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT,
  CONSTRAINT "tab_rpc_bridge_links_link_id_fkey" FOREIGN KEY ("link_id") REFERENCES "public"."tab_links" ("id") ON UPDATE NO ACTION ON DELETE RESTRICT
);
-- Create index "idx__tab_rpc_bridge_links__cluster_id" to table: "tab_rpc_bridge_links"
CREATE INDEX "idx__tab_rpc_bridge_links__cluster_id" ON "public"."tab_rpc_bridge_links" ("cluster_id");
-- Create index "idx__tab_rpc_bridge_links__controller_id" to table: "tab_rpc_bridge_links"
CREATE INDEX "idx__tab_rpc_bridge_links__controller_id" ON "public"."tab_rpc_bridge_links" ("controller_id");
-- Create index "idx__tab_rpc_bridge_links__replica_id" to table: "tab_rpc_bridge_links"
CREATE INDEX "idx__tab_rpc_bridge_links__replica_id" ON "public"."tab_rpc_bridge_links" ("replica_id");
-- Set comment to table: "tab_rpc_bridge_links"
COMMENT ON TABLE "public"."tab_rpc_bridge_links" IS 'Cluster-level mapping from bridge replica identity to dedicated OpNet link metadata.';
-- Set comment to column: "cluster_id" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."cluster_id" IS 'Customer cluster id.';
-- Set comment to column: "replica_id" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."replica_id" IS 'Bridge replica identity (for example bridge-shard-0-replica-1).';
-- Set comment to column: "controller_id" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."controller_id" IS 'OpNet controller that owns the bridge replica link.';
-- Set comment to column: "link_id" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."link_id" IS 'OpNet link id dedicated to this bridge replica.';
-- Set comment to column: "link_ref" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."link_ref" IS 'OpNet link reference used by replicas and egress fanout.';
-- Set comment to column: "producer_handle" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."producer_handle" IS 'Opaque producer handle used by the bridge replica.';
-- Set comment to column: "consumer_handle" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."consumer_handle" IS 'Opaque consumer handle used by the bridge replica.';
-- Set comment to column: "substrate" on table: "tab_rpc_bridge_links"
COMMENT ON COLUMN "public"."tab_rpc_bridge_links"."substrate" IS 'OpNet transport substrate used to create this bridge replica link.';
