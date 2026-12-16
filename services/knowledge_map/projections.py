"""Idempotent projections from the PostgreSQL outbox to the legacy graph stack."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from typing import Any
from urllib.parse import quote

import httpx

from .postgres_store import PostgresStore

log = logging.getLogger(__name__)


class ProjectionDispatcher:
    def __init__(self, store: PostgresStore):
        self.store = store
        self.enabled_by_config = os.getenv("PROJECT_TO_LEGACY_STACK", "true").lower() == "true"
        self.neo4j_uri = os.getenv("NEO4J_URI", "") if self.enabled_by_config else ""
        self.neo4j_user = os.getenv("NEO4J_USER", "neo4j")
        self.neo4j_password = os.getenv("NEO4J_PASSWORD", "")
        self.qdrant_url = os.getenv("QDRANT_URL", "") if self.enabled_by_config else ""
        self.qdrant_collection = os.getenv("QDRANT_COLLECTION", "knowledge-map")
        self.qdrant_api_key = os.getenv("QDRANT_API_KEY", "")
        self.fuseki_url = os.getenv("FUSEKI_URL", "").rstrip("/") if self.enabled_by_config else ""
        self.fuseki_dataset = os.getenv("FUSEKI_DATASET", "knowledge-map")
        self.fuseki_user = os.getenv("FUSEKI_USER", "")
        self.fuseki_password = os.getenv("FUSEKI_PASSWORD", "")

    @property
    def enabled(self) -> bool:
        return bool(self.neo4j_uri or self.qdrant_url or self.fuseki_url)

    def dispatch_pending(self, limit: int = 3) -> int:
        if not self.enabled:
            return 0
        delivered = 0
        for event in self.store.pending_outbox(limit):
            try:
                payload = event["payload"]
                if self.neo4j_uri:
                    self._project_neo4j(payload)
                if self.qdrant_url:
                    self._project_qdrant(payload.get("semantic_index"))
                if self.fuseki_url:
                    self._project_fuseki(payload)
                self.store.mark_outbox_delivered(event["event_id"])
                delivered += 1
            except Exception as exc:
                log.exception("Projection failed for batch %s", event.get("batch_id"))
                self.store.mark_outbox_failed(event["event_id"], str(exc))
                # Preserve event order: don't let an older retry overwrite a newer snapshot.
                break
        return delivered

    def _project_neo4j(self, payload: dict[str, Any]) -> None:
        from neo4j import GraphDatabase
        graph = payload.get("graph", {})
        nodes = graph.get("nodes", [])
        edges = graph.get("edges", [])
        driver = GraphDatabase.driver(self.neo4j_uri, auth=(self.neo4j_user, self.neo4j_password))
        try:
            with driver.session() as session:
                def write_projection(tx):
                    tx.run("MATCH (e:KnowledgeEntity) DETACH DELETE e").consume()
                    if nodes:
                        tx.run("""UNWIND $rows AS row
                            MERGE (e:KnowledgeEntity {key: row.id})
                            SET e.name=row.name,e.kind=row.type,e.documents=row.documents,
                                e.updated_batch=$batch_id""", rows=nodes, batch_id=payload["batch_id"]).consume()
                    if edges:
                        tx.run("""UNWIND $rows AS row
                            MATCH (s:KnowledgeEntity {key: row.source})
                            MATCH (t:KnowledgeEntity {key: row.target})
                            MERGE (s)-[r:KNOWLEDGE_RELATION {predicate: row.predicate}]->(t)
                            SET r.documents=row.documents,r.updated_batch=$batch_id""",
                            rows=edges, batch_id=payload["batch_id"]).consume()
                session.execute_write(write_projection)
        finally:
            driver.close()

    def _project_qdrant(self, index: dict[str, Any] | None) -> None:
        from qdrant_client import QdrantClient, models
        items = index.get("items", []) if index else []
        vector_size = len(items[0].get("vector", [])) if items else 0
        client = QdrantClient(url=self.qdrant_url, api_key=self.qdrant_api_key or None, timeout=30)
        try:
            exists = client.collection_exists(self.qdrant_collection)
            if not items and not exists:
                return
            if items and vector_size > 0 and not exists:
                client.create_collection(collection_name=self.qdrant_collection,
                    vectors_config=models.VectorParams(size=vector_size, distance=models.Distance.COSINE))
            if not exists and vector_size < 1:
                return
            client.delete(collection_name=self.qdrant_collection,
                points_selector=models.FilterSelector(filter=models.Filter(must=[
                    models.FieldCondition(key="km_source", match=models.MatchValue(value="knowledge-map"))])),
                wait=True)
            points = []
            for item in items:
                point_id = str(uuid.uuid5(uuid.NAMESPACE_URL, item["id"]))
                payload = {key: value for key, value in item.items() if key != "vector"}
                payload["km_source"] = "knowledge-map"
                points.append(models.PointStruct(id=point_id, vector=item["vector"], payload=payload))
            client.upsert(collection_name=self.qdrant_collection, points=points, wait=True)
        finally:
            client.close()

    def _project_fuseki(self, payload: dict[str, Any]) -> None:
        graph = payload.get("graph", {})
        ontology = payload.get("ontology", {})
        taxonomy = payload.get("taxonomy", [])
        triples: list[str] = ["@prefix kg: <urn:kg:> .\n@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> ."]

        def literal(value: Any) -> str:
            return json.dumps(str(value), ensure_ascii=False)

        def uri(value: str) -> str:
            return "<urn:kg:" + quote(str(value), safe="") + ">"

        for node in graph.get("nodes", []):
            subject = uri("entity:" + node["id"])
            triples.append(f"{subject} a kg:Entity ; rdfs:label {literal(node['name'])} ; kg:entityType {literal(node.get('type','Entity'))} .")
        node_by_id = {item["id"]: item for item in graph.get("nodes", [])}
        for edge in graph.get("edges", []):
            source, target = node_by_id.get(edge["source"]), node_by_id.get(edge["target"])
            if source and target:
                predicate = uri("predicate:" + hashlib.sha256(edge["predicate"].casefold().encode()).hexdigest()[:24])
                triples.append(f"{uri('entity:'+source['id'])} {predicate} {uri('entity:'+target['id'])} .")
                triples.append(f"{predicate} rdfs:label {literal(edge['predicate'])} .")
        for term in taxonomy:
            subject = uri("taxonomy:" + term["name"])
            triples.append(f"{subject} a kg:TaxonomyTerm ; rdfs:label {literal(term['name'])} ; rdfs:comment {literal(term.get('description',''))} .")
            if term.get("parent"):
                triples.append(f"{subject} kg:parent {uri('taxonomy:'+term['parent'])} .")
        for concept in ontology.get("concepts", []):
            subject = uri("concept:" + concept["name"])
            triples.append(f"{subject} a kg:Concept ; rdfs:label {literal(concept['name'])} ; rdfs:comment {literal(concept.get('definition',''))} .")
        for relation in ontology.get("relations", []):
            predicate_label = relation.get("predicate", "relatedTo")
            predicate = uri("ontology-relation:" + hashlib.sha256(predicate_label.casefold().encode()).hexdigest()[:24])
            triples.append(f"{uri('concept:'+relation['source'])} {predicate} {uri('concept:'+relation['target'])} .")
            triples.append(f"{predicate} rdfs:label {literal(predicate_label)} ; rdfs:comment {literal(relation.get('definition',''))} .")
        response = httpx.put(f"{self.fuseki_url}/{self.fuseki_dataset}/data",
            params={"graph": "urn:kg:knowledge-map"},
            content="\n".join(triples).encode("utf-8"), headers={"Content-Type": "text/turtle"},
            auth=(self.fuseki_user, self.fuseki_password) if self.fuseki_user else None, timeout=60)
        response.raise_for_status()
