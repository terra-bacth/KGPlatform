from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import httpx
from knowledge_map.pipeline import KnowledgeMapPipeline, _json_from_text
from knowledge_map.postgres_store import _taxonomy_paths


class PipelineTests(unittest.TestCase):
    def test_json_response_parser_accepts_fences(self):
        self.assertEqual(_json_from_text('```json\n{"topics": ["Safety"]}\n```'), {"topics": ["Safety"]})

    def test_batch_builds_taxonomy_ontology_graph_and_deduplicates(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            inbox, data = root / "inbox", root / "output"
            inbox.mkdir()
            (inbox / "policy.txt").write_text(
                "The Safety Office owns the incident policy. Contact alice@example.org; password=topsecret99.",
                encoding="utf-8")
            pipeline = KnowledgeMapPipeline(inbox, data, "http://unused/v1", "test")
            responses = [
                {"topics": ["Safety"], "concepts": [{"name": "Incident policy", "definition": "Response rules", "type": "Policy"}],
                 "entities": [{"name": "Safety Office", "type": "Team", "verbatim_quote": "The Safety Office"},
                              {"name": "Incident policy", "type": "Policy", "verbatim_quote": "the incident policy"}],
                 "relationships": [{"source": "Safety Office", "predicate": "owns", "target": "Incident policy", "evidence": "owns the incident policy"}]},
                {"taxonomy": [{"name": "Safety", "description": "Safety governance", "parent": None}],
                 "ontology": {"concepts": [{"name": "Incident policy", "definition": "Response rules", "type": "Policy"}],
                              "relations": [{"source": "Safety Office", "predicate": "owns", "target": "Incident policy", "definition": "Ownership"}]}}
            ]
            calls = []
            def fake_chat(system, prompt, max_tokens=3000, purpose="extraction"):
                calls.append(prompt)
                return responses.pop(0)
            pipeline._chat = fake_chat
            result = pipeline.run_batch()
            self.assertEqual(result["status"], "completed")
            self.assertEqual(result["processed_count"], 1)
            self.assertEqual(result["taxonomy"][0]["name"], "Safety")
            self.assertEqual(len(result["graph"]["edges"]), 1)
            self.assertTrue((data / "batches" / result["batch_id"] / "graph.json").is_file())
            self.assertEqual(json.loads((data / "corpus.json").read_text())["documents"].keys(), {"policy.txt"})

            duplicate = pipeline.run_batch()
            self.assertEqual(duplicate["processed_count"], 0)
            self.assertEqual(len(calls), 2)
            self.assertNotIn("alice@example.org", " ".join(calls))
            self.assertNotIn("topsecret99", " ".join(calls))

    def test_large_corpus_synthesis_uses_hierarchical_passes(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            pipeline = KnowledgeMapPipeline(root / "inbox", root / "output", "http://unused/v1", "test")
            calls = []
            def fake_chat(system, prompt, max_tokens=3000, purpose="extraction"):
                calls.append(prompt)
                return {"taxonomy": [{"name": "Topic", "description": "Consolidated"}],
                        "ontology": {"concepts": [], "relations": []}}
            pipeline._chat = fake_chat
            records = [{"document": f"{index}.txt", "topics": ["Topic"],
                        "concepts": [{"name": f"Concept {index}-{part}", "definition": "x" * 320, "type": "Concept"}
                                    for part in range(25)],
                        "entities": [], "relationships": []} for index in range(5)]
            result = pipeline._synthesize(records)
            self.assertIn("taxonomy", result)
            self.assertGreater(len(calls), 1)

    def test_ollama_openai_embedding_endpoint_and_semantic_index(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            pipeline = KnowledgeMapPipeline(root / "inbox", root / "output", "http://unused/v1", "test",
                                           embedding_base_url="http://ollama/v1", embedding_model="bge-m3:latest")
            response = httpx.Response(200, json={"data": [
                {"index": 0, "embedding": [1.0, 0.0]}, {"index": 1, "embedding": [0.0, 1.0]}]},
                request=httpx.Request("POST", "http://ollama/v1/embeddings"))
            with patch("knowledge_map.pipeline.httpx.post", return_value=response) as post:
                vectors = pipeline.embed_texts(["Team A", "System B"])
            self.assertEqual(vectors, [[1.0, 0.0], [0.0, 1.0]])
            self.assertEqual(post.call_args.kwargs["json"]["model"], "bge-m3:latest")
            graph = {"nodes": [{"id": "team a", "name": "Team A", "type": "Team", "documents": ["a.txt"]},
                               {"id": "system b", "name": "System B", "type": "System", "documents": ["b.txt"]}],
                     "edges": [{"source": "team a", "predicate": "supports", "target": "system b",
                                "documents": ["a.txt"]}]}
            pipeline.embed_texts = lambda texts: [[1.0, 0.0] for _ in texts]
            index = pipeline._semantic_index(graph,
                [{"name": "Radio Access", "description": "RAN domain", "parent": None}],
                {"concepts": [{"name": "Handover", "definition": "Cell transition", "type": "Procedure"}]})
            self.assertEqual(index["dimension"], 2)
            self.assertEqual(len(index["items"]), 5)
            self.assertEqual({item["kind"] for item in index["items"]},
                             {"entity", "relationship", "taxonomy", "concept"})

    def test_evidence_quotes_must_be_nonempty_and_supported(self):
        source = "The Safety Office owns the incident policy."
        facts = {"topics": ["Safety"], "concepts": [],
                 "entities": [{"name": "Safety Office", "type": "Team", "verbatim_quote": ""},
                             {"name": "Incident policy", "type": "Policy", "verbatim_quote": "incident policy"}],
                 "relationships": [{"source": "Safety Office", "predicate": "owns", "target": "Policy",
                                    "verbatim_quote": "The Safety Office owns the incident policy."},
                                   {"source": "Unknown", "predicate": "owns", "target": "Policy",
                                    "verbatim_quote": "Unknown owns the policy"}]}
        verified, rejected = KnowledgeMapPipeline._verify_fact_quotes(facts, source)
        self.assertEqual(rejected, 2)
        self.assertEqual([item["name"] for item in verified["entities"]], ["Incident policy"])
        self.assertEqual(len(verified["relationships"]), 1)

    def test_taxonomy_paths_are_normalized_and_hierarchical(self):
        paths = _taxonomy_paths([
            {"name": "Region", "parent": None},
            {"name": "West & Central", "parent": "Region"},
            {"name": "Mumbai 01", "parent": "West & Central"},
        ])
        self.assertEqual(paths["region"], "region")
        self.assertEqual(paths["west & central"], "region.west_central")
        self.assertEqual(paths["mumbai 01"], "region.west_central.mumbai_01")

    def test_graph_merges_entities_across_documents(self):
        graph = KnowledgeMapPipeline._graph([
            {"document": "a.txt", "entities": [{"name": "Team A", "type": "Team"}],
             "relationships": [{"source": "Team A", "predicate": "supports", "target": "System B"}]},
            {"document": "b.txt", "entities": [{"name": "team a", "type": "Team"}], "relationships": []},
        ])
        self.assertEqual(len(graph["nodes"]), 2)
        self.assertEqual(graph["nodes"][0]["documents"], ["a.txt", "b.txt"])
        self.assertEqual(len(graph["edges"]), 1)


if __name__ == "__main__":
    unittest.main()
