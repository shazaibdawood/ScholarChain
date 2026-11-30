# Phase 8 local embedding smoke

`local-embedding-smoke.py --download-only` acquires the pinned Apache-2.0 MiniLM ONNX model and tokenizer from the exact immutable Hugging Face revision. It streams no more than 96 MiB total, writes only below ignored `target/phase8-model`, and verifies the pinned asset size and SHA256/Git-blob digests before any model load. This mode makes public HTTPS requests.

After the Phase8IntegrationSuite has produced `target/phase8-local/corpus.json`, run `python scripts/phase8/local-embedding-smoke.py`. Inference is local ONNX Runtime CPU only. It reads no more than 2 MiB corpus JSON and 128 document-plus-query texts, limits each UTF-8 text to 4096 bytes and combined text to 256 KiB, and records right truncation at 256 wordpieces. The worker is gated until placed in a Windows Job Object limited to one process, 2 GiB memory and 300 seconds; Python socket APIs are blocked by runtime hooks and ONNX Runtime telemetry is disabled. These controls do not enforce or measure native or OS-level networking, which is recorded as `NOT_ENFORCED` and `NOT_MEASURED`; the utility makes no total network-call claim.

Output is written to ignored `target/phase8-local/embeddings.json` for the fixed `root/Test/runMain edu.uic.scholarchain.rag.Phase8SemanticSmoke` task. The output records exact input hashes, model revision and asset digests, runtime versions, model/settings identity, truncation counts, duration and peak memory. This is local semantic smoke evidence only; it does not evidence AWS ingestion or scale.

No model assets were downloaded and no inference was run while authoring this utility.
