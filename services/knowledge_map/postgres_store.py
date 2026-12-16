"""PostgreSQL system-of-record adapter for knowledge-map data and projection outbox."""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def _ltree_label(label: str) -> str:
    value = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_]", "_", label.strip().lower())).strip("_")[:80] or "term"
    if not value[0].isalpha() and value[0] != "_":
        value = "t_" + value
    return value


def _taxonomy_paths(terms: list[dict[str, Any]]) -> dict[str, str]:
    by_name = {item.get("name", "").casefold(): item for item in terms if item.get("name")}
    paths: dict[str, str] = {}

    def path_for(key: str, visiting: set[str]) -> str:
        if key in paths:
            return paths[key]
        item = by_name[key]
        parent_key = str(item.get("parent") or "").casefold()
        if parent_key in by_name and parent_key not in visiting and parent_key != key:
            value = path_for(parent_key, visiting | {key}) + "." + _ltree_label(item["name"])
        else:
            value = _ltree_label(item["name"])
        paths[key] = value
        return value

    for key in by_name:
        path_for(key, set())
    return paths


class PostgresStore:
    def __init__(self, database_url: str, raw_retention_days: int = 30):
        self.database_url = database_url
        self.raw_retention_days = max(1, raw_retention_days)

    def _connect(self):
        try:
            import psycopg
        except ImportError as exc:  # pragma: no cover - deployment dependency guard
            raise RuntimeError("Install the knowledge-map PostgreSQL requirements.") from exc
        return psycopg.connect(self.database_url)

    def ping(self) -> bool:
        try:
            with self._connect() as connection:
                connection.execute("SELECT 1")
            return True
        except Exception:
            return False

    def initialize(self) -> None:
        schema = SCHEMA_PATH.read_text(encoding="utf-8")
        with self._connect() as connection:
            connection.execute(schema)

    def update_status(self, batch_id: str, status: str, started_at: str,
                      completed_at: str | None = None, error: str | None = None,
                      result: dict[str, Any] | None = None) -> None:
        from psycopg.types.json import Jsonb
        with self._connect() as connection:
            connection.execute(
                """INSERT INTO km_batches(batch_id,status,started_at,completed_at,error,result,updated_at)
                   VALUES (%s,%s,%s,%s,%s,%s,now())
                   ON CONFLICT(batch_id) DO UPDATE SET status=EXCLUDED.status,
                     completed_at=EXCLUDED.completed_at,error=EXCLUDED.error,
                     result=COALESCE(EXCLUDED.result,km_batches.result),updated_at=now()""",
                (batch_id, status, started_at, completed_at, error, Jsonb(result) if result is not None else None),
            )

    def persist_batch(self, result: dict[str, Any], records: list[dict[str, Any]],
                      semantic_index: dict[str, Any] | None) -> None:
        """Commit the corpus snapshot, normalized facts, artifacts and outbox atomically."""
        from psycopg.types.json import Jsonb

        batch_id = result["batch_id"]
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    """INSERT INTO km_batches(batch_id,status,started_at,completed_at,result,updated_at)
                       VALUES (%s,'completed',%s,%s,%s,now())
                       ON CONFLICT(batch_id) DO UPDATE SET status='completed',completed_at=EXCLUDED.completed_at,
                         result=EXCLUDED.result,error=NULL,updated_at=now()""",
                    (batch_id, result["started_at"], result["completed_at"], Jsonb(result)),
                )
                for record in records:
                    search_text = " ".join([record.get("document", ""), *record.get("topics", []),
                        *[f"{item.get('name','')} {item.get('definition','')}" for item in record.get("concepts", [])],
                        *[f"{item.get('name','')} {item.get('type','')}" for item in record.get("entities", [])],
                        *[f"{item.get('source','')} {item.get('predicate','')} {item.get('target','')} {item.get('evidence','')}"
                          for item in record.get("relationships", [])]])
                    connection.execute(
                        """INSERT INTO km_documents(document_path,sha256,expires_at,extracted_facts,search_text,last_batch_id)
                           VALUES (%s,%s,now()+(%s * interval '1 day'),%s,%s,%s)
                           ON CONFLICT(document_path) DO UPDATE SET sha256=EXCLUDED.sha256,
                             ingested_at=CASE WHEN km_documents.sha256<>EXCLUDED.sha256 THEN now() ELSE km_documents.ingested_at END,
                             expires_at=EXCLUDED.expires_at,extracted_facts=EXCLUDED.extracted_facts,
                             search_text=EXCLUDED.search_text,last_batch_id=EXCLUDED.last_batch_id""",
                        (record["document"], record["sha256"], self.raw_retention_days, Jsonb(record), search_text, batch_id),
                    )
                    for relation in record.get("relationships", []):
                        source, predicate, target = relation.get("source", ""), relation.get("predicate", ""), relation.get("target", "")
                        if not source or not predicate or not target:
                            continue
                        connection.execute(
                            """INSERT INTO km_facts(batch_id,document_path,subject_key,predicate,object_key,evidence,fact_json)
                               VALUES (%s,%s,%s,%s,%s,%s,%s)
                               ON CONFLICT(batch_id,document_path,subject_key,predicate,object_key) DO NOTHING""",
                            (batch_id, record["document"], source.casefold(), predicate, target.casefold(),
                             relation.get("evidence"), Jsonb(relation)),
                        )

                # These tables represent the current map; detailed historical facts remain in km_facts/artifacts.
                connection.execute("DELETE FROM km_taxonomy_terms")
                connection.execute("DELETE FROM km_ontology_concepts")
                connection.execute("DELETE FROM km_entities")
                connection.execute("DELETE FROM km_embeddings")

                taxonomy = result.get("taxonomy", [])
                taxonomy_paths = _taxonomy_paths(taxonomy)
                for term in taxonomy:
                    label = term.get("name", "").strip()
                    if not label:
                        continue
                    connection.execute(
                        """INSERT INTO km_taxonomy_terms(term_key,preferred_label,description,parent_label,path,updated_batch_id)
                           VALUES (%s,%s,%s,%s,%s::ltree,%s) ON CONFLICT(term_key) DO UPDATE SET
                           preferred_label=EXCLUDED.preferred_label,description=EXCLUDED.description,
                           parent_label=EXCLUDED.parent_label,path=EXCLUDED.path,updated_batch_id=EXCLUDED.updated_batch_id""",
                        (label.casefold(), label, term.get("description", ""), term.get("parent"),
                         taxonomy_paths.get(label.casefold(), _ltree_label(label)), batch_id),
                    )
                for concept in result.get("ontology", {}).get("concepts", []):
                    label = concept.get("name", "").strip()
                    if not label:
                        continue
                    connection.execute(
                        """INSERT INTO km_ontology_concepts(concept_key,preferred_label,definition,concept_type,updated_batch_id)
                           VALUES (%s,%s,%s,%s,%s) ON CONFLICT(concept_key) DO UPDATE SET
                           preferred_label=EXCLUDED.preferred_label,definition=EXCLUDED.definition,
                           concept_type=EXCLUDED.concept_type,updated_batch_id=EXCLUDED.updated_batch_id""",
                        (label.casefold(), label, concept.get("definition", ""), concept.get("type", "Concept"), batch_id),
                    )
                for entity in result.get("graph", {}).get("nodes", []):
                    connection.execute(
                        """INSERT INTO km_entities(entity_key,preferred_label,entity_type,source_documents,updated_batch_id)
                           VALUES (%s,%s,%s,%s,%s) ON CONFLICT(entity_key) DO UPDATE SET
                           preferred_label=EXCLUDED.preferred_label,entity_type=EXCLUDED.entity_type,
                           source_documents=EXCLUDED.source_documents,updated_batch_id=EXCLUDED.updated_batch_id""",
                        (entity["id"], entity["name"], entity.get("type", "Entity"), entity.get("documents", []), batch_id),
                    )
                for name, value in (("taxonomy", result.get("taxonomy", [])),
                                    ("ontology", result.get("ontology", {})),
                                    ("graph", result.get("graph", {}))):
                    connection.execute(
                        "INSERT INTO km_artifacts(batch_id,artifact_name,artifact) VALUES (%s,%s,%s)",
                        (batch_id, name, Jsonb(value)),
                    )
                if semantic_index:
                    for item in semantic_index.get("items", []):
                        connection.execute(
                            """INSERT INTO km_embeddings(item_id,item_kind,label,model,embedding,metadata,updated_batch_id)
                               VALUES (%s,%s,%s,%s,%s::vector,%s,%s)
                               ON CONFLICT(item_id) DO UPDATE SET item_kind=EXCLUDED.item_kind,label=EXCLUDED.label,
                                 model=EXCLUDED.model,embedding=EXCLUDED.embedding,metadata=EXCLUDED.metadata,
                                 updated_batch_id=EXCLUDED.updated_batch_id""",
                            (item["id"], item["kind"], item["text"], semantic_index["model"],
                             json.dumps(item["vector"]), Jsonb({k: v for k, v in item.items() if k != "vector"}), batch_id),
                        )
                payload = {"batch_id": batch_id, "graph": result.get("graph", {}),
                           "taxonomy": result.get("taxonomy", []), "ontology": result.get("ontology", {}),
                           "semantic_index": semantic_index}
                connection.execute(
                    """INSERT INTO km_outbox(batch_id,event_type,payload) VALUES (%s,'knowledge_map.updated',%s)
                       ON CONFLICT(batch_id,event_type) DO NOTHING""",
                    (batch_id, Jsonb(payload)),
                )

    def load_corpus(self) -> dict[str, Any]:
        with self._connect() as connection:
            rows = connection.execute("SELECT document_path,extracted_facts FROM km_documents ORDER BY document_path").fetchall()
        return {"documents": {path: facts for path, facts in rows}}

    def list_batches(self) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT batch_id,status,started_at,completed_at,error,result FROM km_batches ORDER BY started_at DESC").fetchall()
        return [result if result is not None else {"batch_id": batch_id, "status": status,
                "started_at": started_at.isoformat(), "completed_at": completed_at.isoformat() if completed_at else None,
                "error": error} for batch_id, status, started_at, completed_at, error, result in rows]

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT batch_id,status,started_at,completed_at,error,result FROM km_batches WHERE batch_id=%s",
                (batch_id,)).fetchone()
        if row is None:
            return None
        if row[5] is not None:
            return row[5]
        return {"batch_id": row[0], "status": row[1], "started_at": row[2].isoformat(),
                "completed_at": row[3].isoformat() if row[3] else None, "error": row[4]}

    def latest_map(self) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT result FROM km_batches WHERE status='completed' AND result IS NOT NULL "
                "AND COALESCE((result->>'processed_count')::int,0)>0 ORDER BY started_at DESC LIMIT 1").fetchone()
        return row[0] if row else None

    def register_source_file(self, path: str, sha256: str) -> None:
        self.register_source_files([(path, sha256)])

    def register_source_files(self, sources: list[tuple[str, str]]) -> None:
        if not sources:
            return
        with self._connect() as connection:
            connection.executemany(
                """INSERT INTO km_source_files(path,sha256,expires_at)
                   VALUES (%s,%s,now()+(%s * interval '1 day'))
                   ON CONFLICT(path) DO UPDATE SET sha256=EXCLUDED.sha256,
                     ingested_at=CASE WHEN km_source_files.sha256<>EXCLUDED.sha256 OR km_source_files.deleted_at IS NOT NULL THEN now() ELSE km_source_files.ingested_at END,
                     expires_at=CASE WHEN km_source_files.sha256<>EXCLUDED.sha256 OR km_source_files.deleted_at IS NOT NULL THEN EXCLUDED.expires_at ELSE km_source_files.expires_at END,
                     deleted_at=NULL""",
                [(path, digest, self.raw_retention_days) for path, digest in sources],
            )

    def recover_running_batches(self) -> None:
        with self._connect() as connection:
            connection.execute("""UPDATE km_batches SET status='failed',error='Interrupted by service restart.',
                completed_at=now(),updated_at=now() WHERE status='running'""")

    def search_keywords(self, query: str, limit: int) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """WITH candidates AS (
                     SELECT entity_key AS item_id,'entity' AS kind,preferred_label AS label,
                            jsonb_build_object('entity_type',entity_type,'documents',source_documents) AS metadata,
                            ts_rank(search_vector,websearch_to_tsquery('simple',%s)) AS rank
                     FROM km_entities WHERE search_vector @@ websearch_to_tsquery('simple',%s)
                     UNION ALL
                     SELECT fact_id::text AS item_id,'relationship' AS kind,
                            subject_key || ' ' || predicate || ' ' || object_key AS label,
                            jsonb_build_object('document_path',document_path,'evidence',evidence) AS metadata,
                            ts_rank(search_vector,websearch_to_tsquery('simple',%s)) AS rank
                     FROM km_facts WHERE search_vector @@ websearch_to_tsquery('simple',%s)
                   ) SELECT item_id,kind,label,metadata,rank FROM candidates ORDER BY rank DESC LIMIT %s""",
                (query, query, query, query, limit)).fetchall()
        return [{"id": row[0], "kind": row[1], "text": row[2], **row[3], "keyword_rank": float(row[4])}
                for row in rows]

    def search_embeddings(self, query_vector: list[float], model: str, limit: int,
                          kinds: list[str] | None = None) -> list[dict[str, Any]]:
        vector_literal = "[" + ",".join(str(float(value)) for value in query_vector) + "]"
        statement = """SELECT item_id,item_kind,label,metadata,1-(embedding <=> %s::vector) AS similarity
                       FROM km_embeddings WHERE model=%s"""
        params: list[Any] = [vector_literal, model]
        if kinds:
            statement += " AND item_kind=ANY(%s)"
            params.append(kinds)
        statement += " ORDER BY embedding <=> %s::vector LIMIT %s"
        params.extend((vector_literal, limit))
        with self._connect() as connection:
            rows = connection.execute(statement, params).fetchall()
        return [{"id": row[0], "kind": row[1], "text": row[2], **row[3], "similarity": float(row[4])}
                for row in rows]

    def search_known_terms(self, text: str, limit: int = 15) -> list[dict[str, Any]]:
        tokens = list(dict.fromkeys(re.findall(r"[A-Za-z0-9][A-Za-z0-9_.-]{2,}", text)))[:40]
        if not tokens:
            return []
        with self._connect() as connection:
            rows = connection.execute(
                """WITH labels AS (
                     SELECT preferred_label AS label,'taxonomy' AS kind,description AS description FROM km_taxonomy_terms
                     UNION ALL SELECT preferred_label,'entity',entity_type FROM km_entities
                     UNION ALL SELECT preferred_label,'concept',definition FROM km_ontology_concepts
                   ), scored AS (
                     SELECT labels.label,labels.kind,labels.description,
                            max(similarity(lower(labels.label),lower(query_terms.token))) AS score
                     FROM labels CROSS JOIN unnest(%s::text[]) AS query_terms(token)
                     WHERE similarity(lower(labels.label),lower(query_terms.token)) >= 0.2
                     GROUP BY labels.label,labels.kind,labels.description
                   ) SELECT label,kind,description,score FROM scored ORDER BY score DESC LIMIT %s""",
                (tokens, limit)).fetchall()
        return [{"label": row[0], "kind": row[1], "description": row[2], "similarity": float(row[3])}
                for row in rows]

    def expired_source_paths(self) -> list[str]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT path FROM km_source_files WHERE expires_at<=now() AND deleted_at IS NULL").fetchall()
        return [row[0] for row in rows]

    def mark_source_deleted(self, path: str) -> None:
        with self._connect() as connection:
            connection.execute("UPDATE km_source_files SET deleted_at=now() WHERE path=%s", (path,))

    def projection_status(self, batch_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status,attempts,last_error,created_at,delivered_at FROM km_outbox WHERE batch_id=%s AND event_type='knowledge_map.updated'",
                (batch_id,)).fetchone()
        if row is None:
            return None
        return {"status": row[0], "attempts": row[1], "last_error": row[2],
                "created_at": row[3].isoformat(), "delivered_at": row[4].isoformat() if row[4] else None}

    def pending_outbox(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """UPDATE km_outbox SET attempts=attempts+1 WHERE event_id IN
                   (SELECT event_id FROM km_outbox WHERE status='pending' ORDER BY event_id LIMIT %s)
                   RETURNING event_id,batch_id,payload""", (limit,)).fetchall()
        rows.sort(key=lambda row: row[0])
        return [{"event_id": row[0], "batch_id": row[1], "payload": row[2]} for row in rows]

    def mark_outbox_delivered(self, event_id: int) -> None:
        with self._connect() as connection:
            connection.execute("UPDATE km_outbox SET status='delivered',delivered_at=now(),last_error=NULL WHERE event_id=%s", (event_id,))

    def mark_outbox_failed(self, event_id: int, error: str) -> None:
        with self._connect() as connection:
            connection.execute("UPDATE km_outbox SET last_error=%s WHERE event_id=%s", (error[:2000], event_id))
