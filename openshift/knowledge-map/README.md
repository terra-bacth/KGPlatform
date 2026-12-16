# OpenShift deployment

This deployment runs the Knowledge Map API and document parsers on CPU only. PostgreSQL 16 with pgvector is the system of record; one PostgreSQL StatefulSet has a persistent volume. Neo4j, Qdrant and Fuseki are configured as rebuildable read projections from a transactional PostgreSQL outbox. The manifest does not deploy the LLMs. Configure the vLLM and Ollama Services to cluster-internal URLs; no third-party inference is called.

## Install

1. Mirror/build `services/knowledge_map/Dockerfile` and the `pgvector/pgvector:pg16` image into the approved internal registry. Replace `my-project` and image references in `resources.yaml` with your project and approved image paths.
2. Create database and API secrets. The generated database password is used consistently for the PostgreSQL pod and API connection URL:

   ```sh
   DB_PASS="$(openssl rand -hex 32)"
   oc create secret generic knowledge-map-db \
     --from-literal=postgres-user=kgmap \
     --from-literal=postgres-password="$DB_PASS" \
     --from-literal=database-url="postgresql://kgmap:${DB_PASS}@knowledge-map-postgres:5432/knowledge_map"
   unset DB_PASS
   oc create secret generic knowledge-map-api \
     --from-literal=bearer-token="$(openssl rand -hex 32)"
   ```

   If model or legacy projections require credentials, add `vllm-api-key`, `embedding-api-key`, `neo4j-password`, `qdrant-api-key`, and/or `fuseki-password` to `knowledge-map-api` as appropriate. Do not put secrets in ConfigMaps or source control.
3. Edit `knowledge-map-config`:
   - Set `VLLM_BASE_URL` to the in-project vLLM Service URL and set the served model ID. `VLLM_MODEL: auto` chooses the first `/v1/models` entry; exact IDs are more predictable. Optional `VLLM_EXTRACTION_*` and `VLLM_MAP_*` allow different models for extraction and synthesis.
   - Set `EMBEDDING_BASE_URL` to the in-project Ollama OpenAI-compatible `/v1` endpoint. `EMBEDDING_MODEL` defaults to `bge-m3:latest`.
   - Set the PostgreSQL retention period with `RAW_DOCUMENT_RETENTION_DAYS` (default: 30).
   - Set the Neo4j, Qdrant, and Fuseki Service names/dataset. Set `PROJECT_TO_LEGACY_STACK: "false"` to disable projections; PostgreSQL remains authoritative.
4. Apply the manifest:

   ```sh
   oc apply -f openshift/knowledge-map/resources.yaml
   ```

5. Copy documents to `/data/inbox` (or call authenticated `POST /api/v1/batches/upload`). Originals are removed automatically after the configured number of days. Extracted facts, map artifacts, embeddings, outbox events and approved knowledge are retained in PostgreSQL/PVC storage; this prototype does not yet implement an approval UI or secret-masking stage.
6. Keep the Service internal or expose it through an approved TLS gateway with authentication. The manifest creates no public Route.

## Data and projection behavior

- The app creates the required PostgreSQL extensions (`vector`, `ltree`, `pg_trgm`) and idempotent schema on startup. Core tables retain batch results, source hashes/expiry, taxonomy, concepts, entities, relationship facts, vectors, JSON artifacts and projection events.
- Each committed map enqueues one outbox event in the same PostgreSQL transaction. The worker projects the current graph to Neo4j, current semantic index to Qdrant, and a named RDF graph to Fuseki. These adapters are idempotent and retry pending events in order. If a projection is unavailable, PostgreSQL remains authoritative and the outbox records the error for retry.
- PostgreSQL keeps derived knowledge after original files expire. Expiry deletes inbox source files only; it does not delete facts or artifacts. Change the retention value before deployment to match policy.
- The sample `*.apps.manthan.jiocaas.com` model URLs are OpenShift Route hostnames and will not pass the restrictive egress policy as-is. Prefer model Services' cluster DNS names. If route or cross-project traffic is approved, narrow the NetworkPolicy to the relevant router/namespace/pod selectors and ports.

## Security and operations

- The included NetworkPolicy limits API ingress to same-project pods and egress to cluster DNS, PostgreSQL, configured vLLM/Ollama endpoints and the three optional projection stores. Update pod labels/ports to match the cluster services; keep unrelated internet egress denied.
- PostgreSQL is a single-replica StatefulSet using a 30 GiB PVC and the pgvector image. Use your supported PostgreSQL operator and backup/restore process for production; test restore and PVC permissions before onboarding sensitive documents.
- API auth currently supports a bearer token. Your `cgs-*` groups are not yet provisioned and OAuth Proxy/group-based role enforcement is not implemented; do not treat the shared token as a substitute for the intended role-based review workflow.
- OCR, ClamAV scanning, masking, deterministic quote verification, L1/L2 approvals and the telemetry/NUMA-tuned inference deployment remain follow-on work.
