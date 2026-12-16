CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS ltree;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS km_batches (
    batch_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    result JSONB,
    error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS km_documents (
    document_path TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    extracted_facts JSONB NOT NULL,
    search_text TEXT NOT NULL DEFAULT '',
    search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', search_text)) STORED,
    last_batch_id TEXT NOT NULL REFERENCES km_batches(batch_id)
);
CREATE INDEX IF NOT EXISTS km_documents_expiry_idx ON km_documents (expires_at) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS km_documents_facts_gin_idx ON km_documents USING GIN (extracted_facts);
ALTER TABLE km_documents ADD COLUMN IF NOT EXISTS search_text TEXT NOT NULL DEFAULT '';
ALTER TABLE km_documents ADD COLUMN IF NOT EXISTS search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', search_text)) STORED;
CREATE INDEX IF NOT EXISTS km_documents_search_idx ON km_documents USING GIN (search_vector);

CREATE TABLE IF NOT EXISTS km_taxonomy_terms (
    term_key TEXT PRIMARY KEY,
    preferred_label TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    parent_label TEXT,
    path LTREE,
    aliases TEXT[] NOT NULL DEFAULT '{}',
    updated_batch_id TEXT NOT NULL REFERENCES km_batches(batch_id)
);
ALTER TABLE km_taxonomy_terms ADD COLUMN IF NOT EXISTS path LTREE;
CREATE INDEX IF NOT EXISTS km_taxonomy_path_idx ON km_taxonomy_terms USING GIN (to_tsvector('simple', preferred_label || ' ' || description));
CREATE INDEX IF NOT EXISTS km_taxonomy_label_trgm_idx ON km_taxonomy_terms USING GIN (preferred_label gin_trgm_ops);
CREATE INDEX IF NOT EXISTS km_taxonomy_path_gist_idx ON km_taxonomy_terms USING GIST (path);

CREATE TABLE IF NOT EXISTS km_ontology_concepts (
    concept_key TEXT PRIMARY KEY,
    preferred_label TEXT NOT NULL,
    definition TEXT NOT NULL DEFAULT '',
    concept_type TEXT NOT NULL DEFAULT 'Concept',
    updated_batch_id TEXT NOT NULL REFERENCES km_batches(batch_id)
);

CREATE TABLE IF NOT EXISTS km_entities (
    entity_key TEXT PRIMARY KEY,
    preferred_label TEXT NOT NULL,
    entity_type TEXT NOT NULL DEFAULT 'Entity',
    source_documents TEXT[] NOT NULL DEFAULT '{}',
    search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', preferred_label || ' ' || entity_type)) STORED,
    updated_batch_id TEXT NOT NULL REFERENCES km_batches(batch_id)
);
CREATE INDEX IF NOT EXISTS km_entities_label_trgm_idx ON km_entities USING GIN (preferred_label gin_trgm_ops);
ALTER TABLE km_entities ADD COLUMN IF NOT EXISTS search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', preferred_label || ' ' || entity_type)) STORED;
CREATE INDEX IF NOT EXISTS km_entities_search_idx ON km_entities USING GIN (search_vector);

CREATE TABLE IF NOT EXISTS km_facts (
    fact_id BIGSERIAL PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES km_batches(batch_id),
    document_path TEXT NOT NULL,
    subject_key TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object_key TEXT NOT NULL,
    evidence TEXT,
    fact_json JSONB NOT NULL,
    search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', coalesce(subject_key,'') || ' ' || coalesce(predicate,'') || ' ' || coalesce(object_key,'') || ' ' || coalesce(evidence,''))) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (batch_id, document_path, subject_key, predicate, object_key)
);
CREATE INDEX IF NOT EXISTS km_facts_subject_idx ON km_facts (subject_key, predicate);
CREATE INDEX IF NOT EXISTS km_facts_object_idx ON km_facts (object_key, predicate);
CREATE INDEX IF NOT EXISTS km_facts_json_gin_idx ON km_facts USING GIN (fact_json);
ALTER TABLE km_facts ADD COLUMN IF NOT EXISTS search_vector TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', coalesce(subject_key,'') || ' ' || coalesce(predicate,'') || ' ' || coalesce(object_key,'') || ' ' || coalesce(evidence,''))) STORED;
CREATE INDEX IF NOT EXISTS km_facts_search_idx ON km_facts USING GIN (search_vector);

CREATE TABLE IF NOT EXISTS km_artifacts (
    batch_id TEXT NOT NULL REFERENCES km_batches(batch_id),
    artifact_name TEXT NOT NULL,
    artifact JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, artifact_name)
);

CREATE TABLE IF NOT EXISTS km_embeddings (
    item_id TEXT PRIMARY KEY,
    item_kind TEXT NOT NULL,
    label TEXT NOT NULL,
    model TEXT NOT NULL,
    embedding VECTOR NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_batch_id TEXT NOT NULL REFERENCES km_batches(batch_id)
);
CREATE INDEX IF NOT EXISTS km_embeddings_vector_idx ON km_embeddings USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS km_outbox (
    event_id BIGSERIAL PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES km_batches(batch_id),
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ,
    UNIQUE (batch_id, event_type)
);
CREATE INDEX IF NOT EXISTS km_outbox_pending_idx ON km_outbox (event_id) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS km_source_files (
    path TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    deleted_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS km_source_files_expiry_idx ON km_source_files (expires_at) WHERE deleted_at IS NULL;
