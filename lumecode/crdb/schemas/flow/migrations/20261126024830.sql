-- Set comment to table: "tab_dag_link_groups"
COMMENT ON TABLE "public"."tab_dag_link_groups" IS 'Logical link groups used to model scatterer and gatherer groups.';
-- Modify "tab_ports" table
ALTER TABLE "public"."tab_ports" DROP CONSTRAINT "tab_ports_kind_ck", ADD CONSTRAINT "tab_ports_kind_ck" CHECK ((kind)::text = ANY ((ARRAY['INGRESS'::character varying, 'EGRESS'::character varying, 'INGRESS_BRIDGE'::character varying, 'EGRESS_BRIDGE'::character varying, 'SCATTER'::character varying, 'GATHER'::character varying, 'CALL'::character varying, 'SERVICE'::character varying])::text[]));
-- Set comment to column: "kind" on table: "tab_ports"
COMMENT ON COLUMN "public"."tab_ports"."kind" IS 'Direction: ingress/egress, bridge variants, scatter/gather logical ports (SCATTER, GATHER), and call ports (CALL on the caller, SERVICE on the callee).';
