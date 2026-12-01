-- Catalog product chunks, partial HNSW indexes, and catalog sync tracking (specs/LAB-34).
-- Keeps existing HNSW and GIN indexes intact while isolating KNOWLEDGE and PRODUCT vector spaces.

ALTER TABLE document
    ADD COLUMN source_type text NOT NULL DEFAULT 'KNOWLEDGE'
        CHECK (source_type IN ('KNOWLEDGE', 'CATALOG'));

INSERT INTO document (source, title, metadata, index_status, source_type)
VALUES (
    'catalog:olist',
    'Olist Product Catalog',
    '{"source_type": "catalog"}'::jsonb,
    'PENDING',
    'CATALOG'
)
ON CONFLICT (source) DO NOTHING;

CREATE SEQUENCE IF NOT EXISTS catalog_chunk_index_seq START WITH 1 INCREMENT BY 1;

ALTER TABLE chunk
    ADD COLUMN source_type  text NOT NULL DEFAULT 'KNOWLEDGE'
        CHECK (source_type IN ('KNOWLEDGE', 'PRODUCT')),
    ADD COLUMN external_id  text,
    ADD COLUMN content_hash text,
    ADD COLUMN sync_run_id  uuid;

ALTER TABLE chunk
    ADD CONSTRAINT chunk_product_external_id_chk CHECK (
        (source_type = 'PRODUCT' AND external_id IS NOT NULL AND btrim(external_id) <> '')
        OR (source_type = 'KNOWLEDGE')
    );

UPDATE chunk
SET metadata = jsonb_set(metadata, '{source_type}', '"knowledge"', true)
WHERE source_type = 'KNOWLEDGE'
  AND NOT (metadata ? 'source_type');

CREATE UNIQUE INDEX chunk_product_external_id_uidx
    ON chunk (external_id)
    WHERE source_type = 'PRODUCT';

CREATE INDEX chunk_product_sync_run_idx
    ON chunk (sync_run_id)
    WHERE source_type = 'PRODUCT';

CREATE INDEX chunk_knowledge_embedding_hnsw_idx
    ON chunk USING hnsw (embedding public.vector_cosine_ops)
    WHERE source_type = 'KNOWLEDGE' AND embedding IS NOT NULL;

CREATE INDEX chunk_product_embedding_hnsw_idx
    ON chunk USING hnsw (embedding public.vector_cosine_ops)
    WHERE source_type = 'PRODUCT' AND embedding IS NOT NULL;

CREATE TABLE catalog_sync_run (
    run_id          uuid        PRIMARY KEY,
    status          text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    embedding_model text        NOT NULL,
    force_reindex   boolean     NOT NULL DEFAULT false,
    max_products    integer     CHECK (max_products IS NULL OR max_products > 0),
    products_read   integer     NOT NULL DEFAULT 0 CHECK (products_read >= 0),
    indexed_count   integer     NOT NULL DEFAULT 0 CHECK (indexed_count >= 0),
    unchanged_count integer     NOT NULL DEFAULT 0 CHECK (unchanged_count >= 0),
    deleted_count   integer     NOT NULL DEFAULT 0 CHECK (deleted_count >= 0),
    failed_count    integer     NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
    error_code      text,
    error_detail    text,
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    CONSTRAINT catalog_sync_run_terminal_chk CHECK (
        (status = 'RUNNING' AND finished_at IS NULL)
        OR (status IN ('COMPLETED', 'FAILED') AND finished_at IS NOT NULL)
    )
);
