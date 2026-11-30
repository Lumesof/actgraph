-- Create "tab_indexes" table
CREATE TABLE "public"."tab_indexes" (
  "index_id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "request_key" character varying(128) NOT NULL,
  "start_url" text NOT NULL,
  "scope_host" character varying(255) NOT NULL,
  "scope_path_prefix" text NOT NULL,
  "max_depth" integer NOT NULL,
  "max_pages" integer NOT NULL,
  "state" character varying(16) NOT NULL,
  "published_version" bigint NOT NULL DEFAULT 0,
  "discovered_count" integer NOT NULL DEFAULT 0,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("index_id"),
  CONSTRAINT "tab_indexes_state_ck" CHECK ((state)::text = ANY ((ARRAY['CRAWLING'::character varying, 'DONE'::character varying, 'FAILED'::character varying])::text[]))
);
-- Create index "tab_indexes_request_key_uk" to table: "tab_indexes"
CREATE UNIQUE INDEX "tab_indexes_request_key_uk" ON "public"."tab_indexes" ("request_key");
-- Set comment to table: "tab_indexes"
COMMENT ON TABLE "public"."tab_indexes" IS 'One row per doc_search index: the start URL, its validated limits and the published version.';
-- Set comment to column: "request_key" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."request_key" IS 'Idempotency key of the request that created the index (the service delivery id).';
-- Set comment to column: "start_url" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."start_url" IS 'The URL the crawl starts from.';
-- Set comment to column: "scope_host" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."scope_host" IS 'Host the crawl stays on (same-site scope).';
-- Set comment to column: "scope_path_prefix" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."scope_path_prefix" IS 'Path prefix the crawl stays under.';
-- Set comment to column: "max_depth" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."max_depth" IS 'Validated link-depth limit from the start URL.';
-- Set comment to column: "max_pages" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."max_pages" IS 'Validated page limit for the index.';
-- Set comment to column: "state" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."state" IS 'CRAWLING, DONE or FAILED.';
-- Set comment to column: "published_version" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."published_version" IS 'Newest published index version; 0 before the first publish.';
-- Set comment to column: "discovered_count" on table: "tab_indexes"
COMMENT ON COLUMN "public"."tab_indexes"."discovered_count" IS 'URLs discovered so far; the denominator of the progress report.';
-- Create "tab_shards" table
CREATE TABLE "public"."tab_shards" (
  "index_id" uuid NOT NULL,
  "shard_id" uuid NOT NULL DEFAULT gen_random_uuid(),
  "writer_key" character varying(128) NOT NULL,
  "state" character varying(16) NOT NULL,
  "version" bigint NULL,
  "gcs_path" text NOT NULL,
  "chunk_count" integer NOT NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("index_id", "shard_id"),
  CONSTRAINT "tab_shards_index_id_fk" FOREIGN KEY ("index_id") REFERENCES "public"."tab_indexes" ("index_id") ON UPDATE NO ACTION ON DELETE NO ACTION,
  CONSTRAINT "tab_shards_state_ck" CHECK ((state)::text = ANY ((ARRAY['WRITING'::character varying, 'SEALED'::character varying])::text[]))
);
-- Create index "tab_shards_index_id_writer_key_uk" to table: "tab_shards"
CREATE UNIQUE INDEX "tab_shards_index_id_writer_key_uk" ON "public"."tab_shards" ("index_id", "writer_key");
-- Set comment to table: "tab_shards"
COMMENT ON TABLE "public"."tab_shards" IS 'One row per embedding shard of an index.';
-- Set comment to column: "writer_key" on table: "tab_shards"
COMMENT ON COLUMN "public"."tab_shards"."writer_key" IS 'Idempotency key of the writer that created the shard, unique within its index.';
-- Set comment to column: "state" on table: "tab_shards"
COMMENT ON COLUMN "public"."tab_shards"."state" IS 'WRITING or SEALED.';
-- Set comment to column: "version" on table: "tab_shards"
COMMENT ON COLUMN "public"."tab_shards"."version" IS 'Index version that published this shard; null until published.';
-- Set comment to column: "gcs_path" on table: "tab_shards"
COMMENT ON COLUMN "public"."tab_shards"."gcs_path" IS 'GCS path of the shard.';
-- Create "tab_urls" table
CREATE TABLE "public"."tab_urls" (
  "index_id" uuid NOT NULL,
  "url_hash" bytea NOT NULL,
  "url" text NOT NULL,
  "depth" integer NOT NULL,
  "state" character varying(16) NOT NULL,
  "attempts" integer NOT NULL DEFAULT 0,
  "content_hash" bytea NULL,
  "raw_path" text NULL,
  "chunks_path" text NULL,
  "skip_reason" text NULL,
  "created_at" timestamptz NOT NULL DEFAULT now(),
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("index_id", "url_hash"),
  CONSTRAINT "tab_urls_index_id_fk" FOREIGN KEY ("index_id") REFERENCES "public"."tab_indexes" ("index_id") ON UPDATE NO ACTION ON DELETE NO ACTION,
  CONSTRAINT "tab_urls_state_ck" CHECK ((state)::text = ANY ((ARRAY['QUEUED'::character varying, 'FETCHING'::character varying, 'EXTRACTED'::character varying, 'EMBEDDED'::character varying, 'FAILED'::character varying, 'SKIPPED'::character varying])::text[]))
);
-- Create index "idx__tab_urls__index_id__state" to table: "tab_urls"
CREATE INDEX "idx__tab_urls__index_id__state" ON "public"."tab_urls" ("index_id", "state");
-- Set comment to table: "tab_urls"
COMMENT ON TABLE "public"."tab_urls" IS 'One row per URL hash per index; the primary key is the per-index URL dedup.';
-- Set comment to column: "url_hash" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."url_hash" IS 'SHA-256 of the normalised URL.';
-- Set comment to column: "depth" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."depth" IS 'Link depth from the index''s start URL.';
-- Set comment to column: "state" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."state" IS 'QUEUED, FETCHING, EXTRACTED, EMBEDDED, FAILED or SKIPPED.';
-- Set comment to column: "attempts" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."attempts" IS 'Fetch attempts made so far.';
-- Set comment to column: "content_hash" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."content_hash" IS 'SHA-256 of the fetched content.';
-- Set comment to column: "raw_path" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."raw_path" IS 'GCS path of the fetched page.';
-- Set comment to column: "chunks_path" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."chunks_path" IS 'GCS path of the extracted chunks.';
-- Set comment to column: "skip_reason" on table: "tab_urls"
COMMENT ON COLUMN "public"."tab_urls"."skip_reason" IS 'Why the URL was skipped (scope, robots.txt, limits).';
