"""HTTP API and folder watcher for private batch knowledge-map generation."""
from __future__ import annotations

from contextlib import asynccontextmanager
import hmac
import logging
import math
from pathlib import Path
import os
import threading
import uuid

from fastapi import BackgroundTasks, FastAPI, File, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse
from starlette.requests import Request

from .extractors import SUPPORTED_EXTENSIONS
from .pipeline import KnowledgeMapPipeline
from .projections import ProjectionDispatcher

INBOX = Path(os.getenv("DOCUMENT_INBOX", "data/knowledge-map/inbox"))
DATA_DIR = Path(os.getenv("KNOWLEDGE_MAP_DATA", "data/knowledge-map/output"))
VLLM_URL = os.getenv("VLLM_BASE_URL", "http://vllm:8000/v1")
VLLM_MODEL = os.getenv("VLLM_MODEL", "auto")
SCAN_INTERVAL = max(0, int(os.getenv("SCAN_INTERVAL_SECONDS", "60")))
DATABASE_URL = os.getenv("DATABASE_URL", "")
RAW_RETENTION_DAYS = max(1, int(os.getenv("RAW_DOCUMENT_RETENTION_DAYS", "30")))
logger = logging.getLogger(__name__)
PIPELINE = KnowledgeMapPipeline(INBOX, DATA_DIR, VLLM_URL, VLLM_MODEL,
                                os.getenv("VLLM_API_KEY", ""),
                                float(os.getenv("VLLM_REQUEST_TIMEOUT", "300")),
                                int(os.getenv("MAX_DOCUMENT_CHARS", "600000")),
                                os.getenv("VLLM_EXTRACTION_BASE_URL", ""),
                                os.getenv("VLLM_EXTRACTION_MODEL", ""),
                                os.getenv("VLLM_MAP_BASE_URL", ""),
                                os.getenv("VLLM_MAP_MODEL", ""),
                                os.getenv("EMBEDDING_BASE_URL", ""),
                                os.getenv("EMBEDDING_MODEL", "bge-m3:latest"),
                                os.getenv("EMBEDDING_API_KEY", ""),
                                DATABASE_URL, RAW_RETENTION_DAYS)
stop_watcher = threading.Event()
watcher: threading.Thread | None = None


def _watch() -> None:
    dispatcher = ProjectionDispatcher(PIPELINE.store) if PIPELINE.store else None
    while not stop_watcher.wait(SCAN_INTERVAL):
        try:
            PIPELINE.prune_expired_sources()
            if PIPELINE.has_pending_documents():
                PIPELINE.run_batch()
            if dispatcher:
                dispatcher.dispatch_pending()
        except Exception:
            logger.exception("Background knowledge-map worker cycle failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global watcher
    PIPELINE.initialize_store()
    if SCAN_INTERVAL > 0:
        stop_watcher.clear()
        watcher = threading.Thread(target=_watch, name="document-folder-watcher", daemon=True)
        watcher.start()
    yield
    stop_watcher.set()
    if watcher and watcher.is_alive(): watcher.join(timeout=2)


API_BEARER_TOKEN = os.getenv("API_BEARER_TOKEN", "")
REQUIRE_API_TOKEN = os.getenv("REQUIRE_API_TOKEN", "false").lower() == "true"

app = FastAPI(title="Private Knowledge Map", version="1.0.0",
              description="Batch-extracts taxonomy, ontology and entity relationships using an in-house vLLM endpoint.",
              lifespan=lifespan)


@app.middleware("http")
async def private_api_guard(request: Request, call_next):
    if request.url.path not in {"/health", "/api/v1/health", "/docs", "/openapi.json", "/redoc"} and REQUIRE_API_TOKEN:
        if not API_BEARER_TOKEN:
            return JSONResponse(status_code=503, content={"detail": "API bearer token is not configured."})
        supplied = request.headers.get("authorization", "")
        expected = f"Bearer {API_BEARER_TOKEN}"
        if not hmac.compare_digest(supplied, expected):
            return JSONResponse(status_code=401, content={"detail": "Valid bearer token required."},
                                headers={"WWW-Authenticate": "Bearer"})
    return await call_next(request)


@app.get("/health")
@app.get("/api/v1/health")
def health():
    model_ready = PIPELINE.model_ready()
    embedding_ready = PIPELINE.embedding_ready()
    database_ready = PIPELINE.database_ready()
    ready = model_ready and embedding_ready is not False and database_ready is not False
    return {"status": "ok" if ready else "degraded", "service": "knowledge-map",
            "vllm_reachable": model_ready, "embedding_reachable": embedding_ready,
            "database_reachable": database_ready,
            "raw_document_retention_days": RAW_RETENTION_DAYS,
            "models": {"document_extraction": PIPELINE.extraction_model, "map_synthesis": PIPELINE.map_model,
                       "embeddings": PIPELINE.embedding_model if PIPELINE.embedding_base_url else None},
            "inbox": str(INBOX), "scan_interval_seconds": SCAN_INTERVAL}


@app.get("/api/v1/documents")
def list_documents():
    return {"inbox": str(INBOX), "supported_extensions": sorted(SUPPORTED_EXTENSIONS),
            "documents": [{"path": path.relative_to(INBOX).as_posix(), "bytes": path.stat().st_size}
                          for path in PIPELINE.scan()]}


@app.post("/api/v1/batches/scan", status_code=202)
def scan_folder(background_tasks: BackgroundTasks):
    files = PIPELINE.scan()
    if not files:
        raise HTTPException(status_code=400, detail="No supported documents found in the configured inbox.")
    background_tasks.add_task(PIPELINE.run_batch)
    return {"status": "accepted", "message": "The inbox will be processed as one batch.", "documents_found": len(files)}


@app.post("/api/v1/batches/upload", status_code=202)
async def upload_documents(background_tasks: BackgroundTasks, files: list[UploadFile] = File(...)):
    if not files: raise HTTPException(status_code=400, detail="Upload at least one document.")
    saved = []
    temporary_paths = []
    try:
        for upload in files:
            name = Path(upload.filename or "").name
            if not name or Path(name).suffix.lower() not in SUPPORTED_EXTENSIONS:
                raise HTTPException(status_code=415, detail=f"Unsupported file type: {name or 'unnamed'}")
            target = INBOX / f"{uuid.uuid4().hex[:8]}-{name}"
            temporary = INBOX / f".{uuid.uuid4().hex}.uploading"
            temporary_paths.append(temporary)
            size = 0
            with temporary.open("wb") as output:
                while chunk := await upload.read(1024 * 1024):
                    size += len(chunk)
                    if size > 100 * 1024 * 1024:
                        raise HTTPException(status_code=413, detail=f"{name} exceeds the 100 MiB upload limit.")
                    output.write(chunk)
            temporary.replace(target)
            saved.append(target.name)
    except Exception:
        for name in saved:
            (INBOX / name).unlink(missing_ok=True)
        for temporary in temporary_paths:
            temporary.unlink(missing_ok=True)
        raise
    background_tasks.add_task(PIPELINE.run_batch)
    return {"status": "accepted", "files": saved, "message": "Files saved privately and queued for batch processing."}


@app.get("/api/v1/batches")
def list_batches():
    return {"batches": PIPELINE.list_batches()}


@app.get("/api/v1/batches/{batch_id}")
def get_batch(batch_id: str):
    if "/" in batch_id or ".." in batch_id: raise HTTPException(status_code=400, detail="Invalid batch id.")
    batch = PIPELINE.get_batch(batch_id)
    if batch is None: raise HTTPException(status_code=404, detail="Batch not found.")
    return batch


@app.get("/api/v1/batches/{batch_id}/projections")
def get_projection_status(batch_id: str):
    if "/" in batch_id or ".." in batch_id:
        raise HTTPException(status_code=400, detail="Invalid batch id.")
    status = PIPELINE.projection_status(batch_id)
    if status is None:
        raise HTTPException(status_code=404, detail="No projection event exists for this batch.")
    return status


@app.get("/api/v1/knowledge-map")
def knowledge_map():
    result = PIPELINE.latest_map()
    if result is None: raise HTTPException(status_code=404, detail="No completed knowledge map exists yet.")
    return result


@app.get("/api/v1/knowledge-map/search")
def search_knowledge_map(q: str = Query(min_length=1, max_length=2000), limit: int = Query(default=10, ge=1, le=50)):
    result = PIPELINE.latest_map()
    if result is None:
        raise HTTPException(status_code=404, detail="No completed knowledge map exists yet.")
    keyword_results = PIPELINE.store.search_keywords(q, limit * 3) if PIPELINE.store else []
    semantic_results = []
    embedding_used = False
    semantic_enabled = bool(PIPELINE.embedding_base_url and result.get("semantic_search", {}).get("enabled"))
    if semantic_enabled:
        index_path = PIPELINE.batches_dir / result["batch_id"] / "semantic_index.json"
        try:
            query_vector = PIPELINE.embed_texts([q])[0]
            if PIPELINE.store:
                model = result["semantic_search"].get("model") or PIPELINE.embedding_model
                semantic_results = PIPELINE.store.search_embeddings(query_vector, model, limit * 3)
            else:
                if not index_path.is_file():
                    raise HTTPException(status_code=404, detail="Semantic index artifact not found.")
                index = json.loads(index_path.read_text(encoding="utf-8"))
                for item in index.get("items", []):
                    vector = item.get("vector", [])
                    if len(vector) != len(query_vector):
                        continue
                    dot = sum(a * b for a, b in zip(query_vector, vector))
                    norm_a = math.sqrt(sum(a * a for a in query_vector))
                    norm_b = math.sqrt(sum(b * b for b in vector))
                    similarity = dot / (norm_a * norm_b) if norm_a and norm_b else 0.0
                    semantic_results.append({key: value for key, value in item.items() if key != "vector"} |
                                            {"similarity": similarity})
                semantic_results.sort(key=lambda item: item["similarity"], reverse=True)
            embedding_used = True
        except HTTPException:
            raise
        except Exception as exc:
            if not keyword_results:
                raise HTTPException(status_code=503, detail="The configured embedding endpoint or vector store could not process this query.") from exc

    if not PIPELINE.store and not embedding_used:
        raise HTTPException(status_code=503, detail="Search requires PostgreSQL keyword search or a configured embedding index.")
    fused: dict[tuple[str, str], dict[str, Any]] = {}
    for source, items in (("keyword", keyword_results), ("semantic", semantic_results)):
        for rank, item in enumerate(items, start=1):
            key = (str(item.get("kind", "item")), str(item.get("id", item.get("text", ""))))
            entry = fused.setdefault(key, {k: v for k, v in item.items()
                                           if k not in {"similarity", "keyword_rank"}})
            entry["rrf_score"] = entry.get("rrf_score", 0.0) + 1.0 / (60 + rank)
            entry.setdefault("matched_by", []).append(source)
            if "similarity" in item:
                entry["similarity"] = item["similarity"]
    ranked = sorted(fused.values(), key=lambda item: item["rrf_score"], reverse=True)
    return {"query": q, "mode": "hybrid" if embedding_used and keyword_results else
            "semantic" if embedding_used else "keyword", "results": ranked[:limit]}


@app.get("/api/v1/knowledge-map/{artifact}")
def knowledge_map_artifact(artifact: str):
    if artifact not in {"taxonomy", "ontology", "graph"}:
        raise HTTPException(status_code=404, detail="Artifact must be taxonomy, ontology or graph.")
    result = PIPELINE.latest_map()
    if result is None: raise HTTPException(status_code=404, detail="No completed knowledge map exists yet.")
    return JSONResponse(result[artifact] if artifact != "ontology" else result[artifact])
