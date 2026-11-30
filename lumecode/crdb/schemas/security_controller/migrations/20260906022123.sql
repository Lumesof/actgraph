-- Create "tab_infrastructure_identities" table
CREATE TABLE "public"."tab_infrastructure_identities" (
  "principal" character varying(256) NOT NULL,
  "wrapped_private_key" bytea NOT NULL,
  "wrap_scheme" character varying(32) NOT NULL,
  "certificate_der" bytea NULL,
  "certificate_issued_at" timestamptz NULL,
  "certificate_expires_at" timestamptz NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("principal"),
  CONSTRAINT "chk__infrastructure_identities__wrap_scheme" CHECK ((wrap_scheme)::text = 'cluster-secret-aes256gcm-v1'::text)
);
-- Set comment to table: "tab_infrastructure_identities"
COMMENT ON TABLE "public"."tab_infrastructure_identities" IS 'Delegated keys the Security Controller safeguards for other cluster infrastructure principals. Every UPDATE must set updated_at = now(); the store layer is the only writer.';
-- Create "tab_security_controller_identity" table
CREATE TABLE "public"."tab_security_controller_identity" (
  "cluster_id" uuid NOT NULL,
  "wrapped_private_key" bytea NOT NULL,
  "wrap_scheme" character varying(32) NOT NULL,
  "enrollment_csr_der" bytea NOT NULL,
  "certificate_der" bytea NULL,
  "certificate_issued_at" timestamptz NULL,
  "certificate_expires_at" timestamptz NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("cluster_id"),
  CONSTRAINT "chk__sc_identity__wrap_scheme" CHECK ((wrap_scheme)::text = 'cluster-secret-aes256gcm-v1'::text)
);
-- Set comment to table: "tab_security_controller_identity"
COMMENT ON TABLE "public"."tab_security_controller_identity" IS 'The Security Controller''s own key material. Exactly one row per cluster. Every UPDATE must set updated_at = now(); the store layer is the only writer.';
-- Create "tab_security_controller_replacement" table
CREATE TABLE "public"."tab_security_controller_replacement" (
  "cluster_id" uuid NOT NULL,
  "wrapped_private_key" bytea NOT NULL,
  "wrap_scheme" character varying(32) NOT NULL,
  "csr_der" bytea NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("cluster_id"),
  CONSTRAINT "chk__sc_replacement__wrap_scheme" CHECK ((wrap_scheme)::text = 'cluster-secret-aes256gcm-v1'::text)
);
-- Set comment to table: "tab_security_controller_replacement"
COMMENT ON TABLE "public"."tab_security_controller_replacement" IS 'A renewal in flight: the replacement key persisted before its CSR is sent.';
