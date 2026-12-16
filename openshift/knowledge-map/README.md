# OpenShift deployment

This deployment runs the knowledge-map API and parsers on CPU only. It does **not** deploy a model or call a third-party AI service: configure `VLLM_BASE_URL` and `EMBEDDING_BASE_URL` to cluster-internal vLLM/Ollama Services. The one-replica PVC stores the inbox, deduplication corpus, batch statuses, map artifacts and optional embedding index. Use an appropriately protected storage class and cluster network policies to limit API/model access.

1. Build `services/knowledge_map/Dockerfile` in your approved internal build pipeline and push it to the image reference in `resources.yaml`.
2. Edit `knowledge-map-config` for your project-local vLLM Service and served model ID. `VLLM_MODEL: auto` discovers the first model from `/v1/models`; set an exact advertised ID for predictable selection. To use distinct endpoints/models for extraction and ontology-map synthesis, fill `VLLM_EXTRACTION_*` and `VLLM_MAP_*` (blank values inherit the shared `VLLM_*` settings). Set `EMBEDDING_BASE_URL` to your Ollama Service's OpenAI-compatible `/v1` endpoint and keep `EMBEDDING_MODEL: bge-m3:latest`; the supplied route URL is an example, not a recommended in-cluster address.
3. Create a bearer-token secret without putting the token in source control, then apply the manifests:

   ```sh
   oc create secret generic knowledge-map-api --from-literal=bearer-token="$(openssl rand -hex 32)"
   # If model endpoints require auth, add vllm-api-key and/or embedding-api-key to this Secret.
   oc apply -f openshift/knowledge-map/resources.yaml
   ```
4. Copy documents into the pod's `/data/inbox` (or use authenticated `POST /api/v1/batches/upload`). The folder watcher discovers supported new/changed files within the configured scan interval. Results live on the PVC at `/data/output/batches/<batch-id>/`.
5. Expose the Service only through an approved internal gateway/Route with TLS and retain bearer authentication. This manifest intentionally does not create a public Route.

The image supports OpenShift's arbitrary non-root UID convention. The application writes only to the mounted data directory. OCR is not performed: scanned PDFs need text extraction upstream or an in-house OCR stage.

The included NetworkPolicy limits API ingress to pods in the same project and permits egress only to cluster DNS, TCP/8000 on same-project pods labelled `app: vllm`, and TCP/11434 on same-project pods labelled `app: ollama`. Adjust project names, ConfigMap Service DNS and selectors to match your deployments. The sample `*.apps.manthan.jiocaas.com` URLs are OpenShift Route hosts and will not pass this restrictive egress policy as-is; prefer the vLLM/Ollama Services' cluster DNS names. If Routes or cross-project model services are required, add only the approved router/namespace/pod selectors and ports. This boundary helps prevent accidental external AI calls; do not create an unrestricted public Route.
