# Portable image delivery note

The Dockerfile below records the actual packaging recipe. Building it requires the separately qualified base image and compiled overlay; it is not a fresh source-build recipe. A portable docker-save image archive is being prepared for the public release so execution does not require this private local base tag. Do not claim a fresh build from these carriers alone. The working source delta is recorded in ../../submission/WORKING-QUERY-SOURCE-DELTA.json.

# Standalone bounded local query

This package runs the production RAG query flow over a fixed, bounded cohort of 24 acquired Crossref DOI records. It uses exact normalized author display names (not globally resolved researcher identities), actual title/author/year/DOI text, MiniLM embeddings from the base image, and a local Ollama model. The text is not abstracts; results do not claim global collaboration coverage or full professor-scale evaluation.

A portable Linux/amd64 Docker image is provided as `scholarchain-local-query-plan31-24-crossref-v1.tar`. Load it with:

```powershell
docker load --input scholarchain-local-query-plan31-24-crossref-v1.tar
```

The source build context's Dockerfile uses the locally qualified base image `scholarchain:phase13-production-463d6a7beeee-71235e85f7e6`; a clean builder needs that base image or the supplied fully materialized image tar. Rebuild locally with `docker build --network none -t scholarchain-local-query:plan31-24-crossref-v1 .`.

On Docker Desktop, run with the default host bridge and the same 2 GiB/2 CPU limit used by the bounded MiniLM worker:

```powershell
docker run --rm --name scholarchain-local-query --read-only --memory=2g --cpus=2 --tmpfs /tmp:rw,mode=1777,size=1g --publish 127.0.0.1:8088:8088 --add-host host.docker.internal:host-gateway scholarchain-local-query:plan31-24-crossref-v1
```

The host must already serve Ollama at `http://127.0.0.1:11434` with `llama3.2:1b` installed. Open `http://127.0.0.1:8088/demo`; API routes are `GET /healthz`, `POST /v1/query`, and `GET /v1/queries/{queryId}/evidence`. The only writable container path is `/tmp` (tmpfs); the application binds inside the container and Docker publishes only on host loopback.

The packaged runtime self-test starts and stops its own Java process and performs a real query against the local Ollama model. With the model runtime container named `scholarchain-local-model-runtime`, run:

```powershell
docker run --rm --network container:scholarchain-local-model-runtime --read-only --memory=2g --cpus=2 --tmpfs /tmp:rw,mode=1777,size=1g --entrypoint /usr/bin/python3.12 scholarchain-local-query:plan31-24-crossref-v1 /demo/selftest.py --config /demo/config.loopback.json --request /demo/selftest-request.json --output /tmp/selftest-output --output /tmp/selftest-output
```

For a Linux host-network run, set `SCHOLARCHAIN_LOCAL_QUERY_CONFIG=/demo/config.loopback.json` and use `--network host`; do not combine host networking with port publishing.