from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

_TEST_DATA = TemporaryDirectory()
os.environ["DOCUMENT_INBOX"] = str(Path(_TEST_DATA.name) / "inbox")
os.environ["KNOWLEDGE_MAP_DATA"] = str(Path(_TEST_DATA.name) / "output")
os.environ["SCAN_INTERVAL_SECONDS"] = "0"

from fastapi.testclient import TestClient
from knowledge_map.main import app, PIPELINE


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_health_and_inbox_listing(self):
        Path(os.environ["DOCUMENT_INBOX"], "brief.txt").write_text("brief", encoding="utf-8")
        with patch.object(PIPELINE, "model_ready", return_value=True):
            health = self.client.get("/api/v1/health")
        self.assertEqual(health.status_code, 200)
        self.assertTrue(health.json()["vllm_reachable"])
        listing = self.client.get("/api/v1/documents")
        self.assertEqual(listing.status_code, 200)
        self.assertEqual(listing.json()["documents"][0]["path"], "brief.txt")

    def test_map_not_found_until_first_successful_batch(self):
        response = self.client.get("/api/v1/knowledge-map")
        self.assertEqual(response.status_code, 404)

    def test_bearer_guard_protects_document_routes_when_enabled(self):
        with patch("knowledge_map.main.REQUIRE_API_TOKEN", True):
            with patch("knowledge_map.main.API_BEARER_TOKEN", "test-secret"):
                self.assertEqual(self.client.get("/api/v1/documents").status_code, 401)
                authorized = self.client.get(
                    "/api/v1/documents", headers={"Authorization": "Bearer test-secret"})
                self.assertEqual(authorized.status_code, 200)


if __name__ == "__main__":
    unittest.main()
