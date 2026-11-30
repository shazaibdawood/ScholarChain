# Local 10K proof summary

- Source: 10,000 prepared DBLP title-metadata documents; source JSONL SHA-256 `15745abef36703f33f9306614132fc9b090391ec9b25e9cda1dc827e67d77a67`.
- Input text: existing prepared `textUtf8` from `paper-title-metadata` / `dblp-title-metadata-v1`; 10,000 unique text hashes, no byte-limit truncation, and 8 rows right-truncated at the model's 256-token limit. No abstract fields or generated document text were added.
- Model: `sentence-transformers/all-MiniLM-L6-v2`, immutable revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, Apache-2.0, 384 dimensions, artifact SHA-256 `6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452`.
- Settings: `attention-mask-mean` pooling, L2 normalization, settings hash `1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e`, CPU-only ONNX Runtime with one thread and no padding between documents.
- Output: 10 shards × 1,000 unique records, 10,000 finite normalized vectors, 10,000 unique document IDs and input text hashes. Largest shard is 10,865,113 bytes; all public shards have independent SHA-256 entries in `manifest.json`.
- Reference: first prepared-document vector matched the existing bounded one-query worker exactly; maximum absolute vector difference `0.0`; model/settings identities matched.
- Runtime: 665.2 seconds of inference; 751.2 seconds total including setup, validation, and smoke queries on the probed local CPU.
- Retrieval smoke: three exact-title and three title-derived paraphrase queries over the full vector set ranked their expected record first. This is a smoke check, not human relevance evaluation.
- Scope: local files and local query inference only. No S3/Vectors upload or other cloud ingestion was performed.

The source's license evidence is retained in the manifest: a frozen receipt declares CC0, while the project dataset manifest notes legacy ODC-BY material and calls for exact-snapshot terms verification before redistribution.
