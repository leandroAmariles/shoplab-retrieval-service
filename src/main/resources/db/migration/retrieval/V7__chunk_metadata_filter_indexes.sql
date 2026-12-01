-- LAB-36: Backfill KB topic/type metadata from document source and create partial B-tree indexes
-- for intent-based metadata filtering on retrieval.chunk without reindexing catalog products.

UPDATE chunk c
SET metadata = jsonb_set(
    jsonb_set(
        c.metadata,
        '{topic}',
        to_jsonb((regexp_match(d.source, '^(shipping|returns|warranty|payments|privacy)-'))[1]),
        true
    ),
    '{type}',
    to_jsonb(CASE WHEN d.source ~* '(^|[-_])faq([-_.]|$)' THEN 'faq' ELSE 'policy' END),
    true
)
FROM document d
WHERE c.document_id = d.id
  AND c.source_type = 'KNOWLEDGE'
  AND d.source ~ '^(shipping|returns|warranty|payments|privacy)-'
  AND (NOT (c.metadata ? 'topic') OR NOT (c.metadata ? 'type'));

CREATE INDEX IF NOT EXISTS chunk_knowledge_topic_idx
    ON chunk ((metadata->>'topic'))
    WHERE source_type = 'KNOWLEDGE';

CREATE INDEX IF NOT EXISTS chunk_knowledge_type_idx
    ON chunk ((metadata->>'type'))
    WHERE source_type = 'KNOWLEDGE';

CREATE INDEX IF NOT EXISTS chunk_product_category_lower_idx
    ON chunk (lower(metadata->>'category'))
    WHERE source_type = 'PRODUCT' AND metadata ? 'category';

CREATE INDEX IF NOT EXISTS chunk_product_category_en_lower_idx
    ON chunk (lower(metadata->>'category_en'))
    WHERE source_type = 'PRODUCT' AND metadata ? 'category_en';

CREATE INDEX IF NOT EXISTS chunk_product_in_stock_idx
    ON chunk (((metadata->>'in_stock')::boolean))
    WHERE source_type = 'PRODUCT'
      AND metadata ? 'in_stock'
      AND jsonb_typeof(metadata->'in_stock') = 'boolean';

CREATE INDEX IF NOT EXISTS chunk_product_reference_price_idx
    ON chunk (((metadata->>'reference_price')::numeric))
    WHERE source_type = 'PRODUCT'
      AND metadata ? 'reference_price'
      AND jsonb_typeof(metadata->'reference_price') = 'number';
