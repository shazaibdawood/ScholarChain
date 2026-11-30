# Actual local 10,000-vector retrieval

[Download the complete portable bundle](https://github.com/shazaibdawood/ScholarChain/releases/tag/local-evidence-20261130), including ten shards, exact hashes, setup instructions and the runnable local search CLI. ZIP SHA-256: `461c451ee09c76a1a95dd03e5b0e61c8fa55aa9fb54206dc65efc30cddc3dd89`.

The corpus contains 10,000 distinct DBLP title/author/year metadata texts and their actual 384-dimensional, normalized MiniLM embeddings. All shard hashes, vector dimensions, finite values, unique IDs and text bindings passed verification. Eight inputs were truncated by the model tokenizer's 256-token limit; none exceeded the input byte bound.

The six exact-title/paraphrase smoke probes returned the expected item at rank one. The portable CLI independently embedded another real question and searched all 10,000 stored vectors; see [actual CLI proof](cli-search-proof.json). These probes are not human-rated retrieval evaluation. This artifact is local, not S3 Vectors ingestion, and its texts are metadata rather than abstracts.

DBLP metadata source: [DBLP](https://dblp.org/), [CC0/secondary ODC-BY license](https://dblp.dagstuhl.de/db/about/copyright.html). The frozen bundle preserves the original source-license caution and exact model/provenance pins. MiniLM model: Apache-2.0.
