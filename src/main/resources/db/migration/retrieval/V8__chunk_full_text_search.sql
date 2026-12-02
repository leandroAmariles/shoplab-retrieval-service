-- Full-text search over the chunks, the lexical branch of the hybrid search (specs/LAB-35).
--
-- The lexical representation lives in a side table, not in a column of chunk: filling a new column of the 33k chunks
-- rewrites every row (3 minutes, and the HNSW indexes grew by a third because the updates are not HOT), while the
-- side table is filled in about a second and leaves chunk, its vectors and its indexes untouched. Reads are never
-- blocked.
--
-- Flyway runs this script with search_path = retrieval, but the triggers fire in sessions of the service whose
-- search_path does not include it: everything the triggers use is schema-qualified.

-- Accent and case folding shared by indexing and querying (Spanish and Portuguese). IMMUTABLE so it can be used in
-- an index expression. Keep the character table identical to LexicalNormalizer.java.
CREATE FUNCTION retrieval.lexical_normalize(content text) RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT translate(content,
        'ÁÀÂÃÄÅáàâãäåÉÈÊËéèêëÍÌÎÏíìîïÓÒÔÕÖóòôõöÚÙÛÜúùûüÇçÑñ',
        'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuCcNn') $$;

-- Neutral configuration for a corpus that mixes Spanish, Portuguese and English: simple tokens (acronyms, numbers
-- and deadlines such as "30" or "99.90" are kept) and the Spanish stop words, without stemming.
CREATE TEXT SEARCH DICTIONARY retrieval.shoplab_stop (TEMPLATE = pg_catalog.simple, STOPWORDS = spanish);
CREATE TEXT SEARCH CONFIGURATION retrieval.shoplab_fts (COPY = pg_catalog.simple);
ALTER TEXT SEARCH CONFIGURATION retrieval.shoplab_fts
    ALTER MAPPING FOR asciiword, word, numword, asciihword, hword, numhword,
                      hword_asciipart, hword_part, hword_numpart
    WITH retrieval.shoplab_stop;

CREATE TABLE retrieval.chunk_lexical (
    chunk_id    uuid     PRIMARY KEY REFERENCES retrieval.chunk (id) ON DELETE CASCADE,
    content_tsv tsvector NOT NULL
);

-- Always in step with chunk.content: inserts and content updates (deletes cascade).
CREATE FUNCTION retrieval.chunk_lexical_sync() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO retrieval.chunk_lexical (chunk_id, content_tsv)
    VALUES (NEW.id, to_tsvector('retrieval.shoplab_fts'::regconfig, retrieval.lexical_normalize(NEW.content)))
    ON CONFLICT (chunk_id) DO UPDATE SET content_tsv = EXCLUDED.content_tsv;
    RETURN NULL;
END
$$;

CREATE TRIGGER chunk_lexical_sync_ins AFTER INSERT ON retrieval.chunk
    FOR EACH ROW EXECUTE FUNCTION retrieval.chunk_lexical_sync();

CREATE TRIGGER chunk_lexical_sync_upd AFTER UPDATE OF content ON retrieval.chunk
    FOR EACH ROW WHEN (OLD.content IS DISTINCT FROM NEW.content)
    EXECUTE FUNCTION retrieval.chunk_lexical_sync();

-- The chunks that already exist (knowledge base and catalog) become searchable without touching their embeddings.
INSERT INTO retrieval.chunk_lexical (chunk_id, content_tsv)
SELECT id, to_tsvector('retrieval.shoplab_fts'::regconfig, retrieval.lexical_normalize(content))
FROM retrieval.chunk
ON CONFLICT (chunk_id) DO NOTHING;

CREATE INDEX chunk_lexical_tsv_gin_idx ON retrieval.chunk_lexical USING gin (content_tsv);
