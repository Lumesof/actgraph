-- Create "tab_admitted_capability_tokens" table
CREATE TABLE "public"."tab_admitted_capability_tokens" (
  "token_id" uuid NOT NULL,
  "job_id" uuid NOT NULL,
  "expires_at" timestamptz NOT NULL,
  PRIMARY KEY ("token_id")
);
-- Set comment to table: "tab_admitted_capability_tokens"
COMMENT ON TABLE "public"."tab_admitted_capability_tokens" IS 'The jti of every admitted job capability token, kept until the token expires so it cannot be admitted twice.';
-- Create "tab_service_identities" table
CREATE TABLE "public"."tab_service_identities" (
  "principal" character varying(256) NOT NULL,
  "namespace_name" character varying(63) NOT NULL,
  "service_account_name" character varying(253) NOT NULL,
  "wrapped_private_key" bytea NOT NULL,
  "wrap_scheme" character varying(32) NOT NULL,
  "certificate_der" bytea NULL,
  "certificate_issued_at" timestamptz NULL,
  "certificate_expires_at" timestamptz NULL,
  "kubernetes_objects_ready" boolean NOT NULL DEFAULT false,
  "unreferenced_since" timestamptz NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("principal"),
  CONSTRAINT "chk__service_identities__wrap_scheme" CHECK ((wrap_scheme)::text = 'cluster-secret-aes256gcm-v1'::text)
);
-- Create index "tab_service_identities_namespace_name_uk" to table: "tab_service_identities"
CREATE UNIQUE INDEX "tab_service_identities_namespace_name_uk" ON "public"."tab_service_identities" ("namespace_name");
-- Set comment to table: "tab_service_identities"
COMMENT ON TABLE "public"."tab_service_identities" IS 'One row per workload service identity the cluster has admitted, holding its wrapped key, certificate, namespace and ServiceAccount names, and idle-since time. Every UPDATE must set updated_at = now(); the store layer is the only writer.';
-- Create "tab_job_identity_references" table
CREATE TABLE "public"."tab_job_identity_references" (
  "job_id" uuid NOT NULL,
  "principal" character varying(256) NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("job_id", "principal"),
  CONSTRAINT "tab_job_identity_references_principal_fkey" FOREIGN KEY ("principal") REFERENCES "public"."tab_service_identities" ("principal") ON UPDATE NO ACTION ON DELETE RESTRICT
);
-- Create index "idx__tab_job_identity_references__principal" to table: "tab_job_identity_references"
CREATE INDEX "idx__tab_job_identity_references__principal" ON "public"."tab_job_identity_references" ("principal");
-- Set comment to table: "tab_job_identity_references"
COMMENT ON TABLE "public"."tab_job_identity_references" IS 'One row per (job, identity) reference, recorded at admission and deleted when the job ends.';
