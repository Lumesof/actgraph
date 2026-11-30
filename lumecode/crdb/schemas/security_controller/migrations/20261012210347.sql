-- Rename "tab_service_identities" to "tab_workload_identities" in place, with its
-- primary key, unique index and check. The foreign key that references it keeps
-- its name: tab_token_identity_references_principal_fkey carries no old term and
-- is PostgreSQL's default name for it.
-- Metadata-only: no data moves. Hand-authored -- Atlas generates this change as
-- DROP TABLE + CREATE TABLE, which would discard every row (precedent for a
-- hand-edited migration: lore 20260804194344.sql). WORKLOADS_MIGRATION_PR_PLAN.md
-- PR 3a; OIDC design section 2.2.
ALTER TABLE "public"."tab_service_identities" RENAME TO "tab_workload_identities";
ALTER INDEX "public"."tab_service_identities_pkey" RENAME TO "tab_workload_identities_pkey";
ALTER INDEX "public"."tab_service_identities_namespace_name_uk" RENAME TO "tab_workload_identities_namespace_name_uk";
ALTER TABLE "public"."tab_workload_identities" RENAME CONSTRAINT "chk__service_identities__wrap_scheme" TO "chk__workload_identities__wrap_scheme";
-- Set comment to table: "tab_workload_identities"
COMMENT ON TABLE "public"."tab_workload_identities" IS 'One row per workload identity the cluster has admitted, holding its wrapped key, certificate, namespace and ServiceAccount names, and idle-since time. Every UPDATE must set updated_at = now(); the store layer is the only writer.';
