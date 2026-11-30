-- Create "tab_origin_identities" table
CREATE TABLE "public"."tab_origin_identities" (
  "csr_hash" character varying(64) NOT NULL,
  "cluster_id" uuid NOT NULL,
  "wrapped_private_key" bytea NOT NULL,
  "wrap_scheme" character varying(64) NOT NULL,
  "key_algorithm" character varying(16) NOT NULL,
  "csr_der" bytea NOT NULL,
  "state" character varying(16) NOT NULL,
  "chain_pem" text NULL,
  "certificate_issued_at" timestamptz NULL,
  "certificate_expires_at" timestamptz NULL,
  "submitted_at" timestamptz NULL,
  "last_polled_at" timestamptz NULL,
  "installed_at" timestamptz NULL,
  "installed_client_ca_bundle_version" character varying(64) NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("csr_hash"),
  CONSTRAINT "chk__origin_identities__chain_with_state" CHECK (((state)::text <> ALL ((ARRAY['ISSUED'::character varying, 'INSTALLED'::character varying, 'RETIRED'::character varying])::text[])) OR ((chain_pem IS NOT NULL) AND (certificate_issued_at IS NOT NULL) AND (certificate_expires_at IS NOT NULL))),
  CONSTRAINT "chk__origin_identities__key_algorithm" CHECK ((key_algorithm)::text = 'EC_P256'::text),
  CONSTRAINT "chk__origin_identities__state" CHECK ((state)::text = ANY ((ARRAY['PENDING'::character varying, 'ISSUED'::character varying, 'INSTALLED'::character varying, 'RETIRED'::character varying])::text[])),
  CONSTRAINT "chk__origin_identities__wrap_scheme" CHECK ((wrap_scheme)::text = 'cluster-secret-aes256gcm-pkcs8-v1'::text)
);
-- Create index "idx__origin_identities__cluster_id_state" to table: "tab_origin_identities"
CREATE INDEX "idx__origin_identities__cluster_id_state" ON "public"."tab_origin_identities" ("cluster_id", "state");
-- Create index "uq__origin_identities__in_flight" to table: "tab_origin_identities"
CREATE UNIQUE INDEX "uq__origin_identities__in_flight" ON "public"."tab_origin_identities" ("cluster_id") WHERE ((state)::text = ANY (ARRAY[('PENDING'::character varying)::text, ('ISSUED'::character varying)::text]));
-- Create index "uq__origin_identities__installed" to table: "tab_origin_identities"
CREATE UNIQUE INDEX "uq__origin_identities__installed" ON "public"."tab_origin_identities" ("cluster_id") WHERE ((state)::text = 'INSTALLED'::text);
-- Set comment to table: "tab_origin_identities"
COMMENT ON TABLE "public"."tab_origin_identities" IS 'The FastAPI origin key and certificate the Security Controller pulls through Cluster Manager (design §6.1). One row per key; at most one INSTALLED and at most one in flight. RETIRED is an INSTALLED row replaced by the next install, or retired when Cluster Manager reports the cluster not reachable (the Secret is then cleared); kept until certificate_expires_at, then deleted by the store. A discarded in-flight row is deleted, never retired. Every UPDATE sets updated_at = now(); the store layer is the only writer.';
