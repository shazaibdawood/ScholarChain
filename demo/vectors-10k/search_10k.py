#!/usr/bin/env python3
"""Search the public 10K local MiniLM bundle with real local query inference."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import sys

MODEL = {
    "provider": "onnxruntime-cpu",
    "modelId": "sentence-transformers/all-MiniLM-L6-v2",
    "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "licenseId": "Apache-2.0",
    "dimension": 384,
}
SETTINGS = {
    "normalization": "l2",
    "pooling": "attention-mask-mean",
    "inputLimitTokens": 256,
    "chunkerVersion": "unicode-utf8-codepoint-v1",
    "templateVersion": "phase8-template-v1",
    "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e",
}
ASSET_PINS = (
    ("onnx/model.onnx", 90405214, "sha256", "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"),
    ("tokenizer.json", 466247, "git", "cb202bfe2e3c98645018a6d12f182a434c9d3e02"),
    ("README.md", 10502, "git", "44af2e3b0fa3a0b6239e48422972bf755f28fde0"),
    ("config.json", 612, "git", "72b987fd805cfa2b58c4c8c952b274a11bfd5a00"),
    ("tokenizer_config.json", 350, "git", "c79f2b6a0cea6f4b564fed1938984bace9d30ff0"),
    ("special_tokens_map.json", 112, "git", "e7b0375001f109a6b8873d756ad4f7bbb15fbaa5"),
)
EXPECTED_NUMPY = "2.4.1"
EXPECTED_ORT = "1.24.2"
EXPECTED_TOKENIZERS = "0.22.2"


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def git_blob_sha1(raw: bytes) -> str:
    return hashlib.sha1(b"blob " + str(len(raw)).encode("ascii") + b"\0" + raw).hexdigest()


def expected_model_version() -> str:
    canonical = json.dumps({**MODEL, **SETTINGS}, sort_keys=True,
                           separators=(",", ":"), ensure_ascii=False)
    return sha256(canonical.encode("utf-8"))


def verify_assets(asset_root: Path) -> tuple[dict[str, str], dict[str, bytes]]:
    if asset_root.is_symlink() or not asset_root.is_dir():
        raise ValueError("asset root must be an existing plain directory")
    root = asset_root.resolve(strict=True)
    digests = {}
    inference_assets = {}
    for relative, expected_size, kind, expected_hash in ASSET_PINS:
        path = root.joinpath(*relative.split("/"))
        if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):
            raise ValueError(f"missing or unsafe pinned model file: {relative}")
        raw = path.read_bytes()
        if len(raw) != expected_size:
            raise ValueError(f"pinned asset size differs: {relative}")
        actual = sha256(raw) if kind == "sha256" else git_blob_sha1(raw)
        if actual != expected_hash:
            raise ValueError(f"pinned asset hash differs: {relative}")
        digests[relative] = sha256(raw)
        if relative in {"onnx/model.onnx", "tokenizer.json"}:
            inference_assets[relative] = raw
    return digests, inference_assets


def load_bundle(bundle: Path, manifest: dict):
    if manifest.get("localOnly") is not True or manifest.get("documentCount") != 10000:
        raise ValueError("bundle manifest is not the expected local 10K package")
    if manifest.get("model") != MODEL or manifest.get("settings") != SETTINGS:
        raise ValueError("bundle model or settings identity differs")
    expected_assets = [
        {"path": path, "bytes": size,
         "digestKind": "sha256" if kind == "sha256" else "git-blob-sha1", "digest": digest}
        for path, size, kind, digest in ASSET_PINS
    ]
    if manifest.get("modelAssets") != expected_assets:
        raise ValueError("bundle model asset pins differ")
    expected_version = expected_model_version()
    vectors = np.empty((10000, 384), dtype=np.float32)
    metadata = [None] * 10000
    seen_ids, seen_keys, seen_text_hashes = set(), set(), set()
    ordinal = 0
    for shard in manifest["shards"]:
        relative = Path(shard["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("manifest shard path is not bundle-relative")
        path = bundle / relative
        if path.is_symlink() or not path.is_file() or path.stat().st_size != shard["bytes"]:
            raise ValueError(f"shard missing or size mismatch: {path.name}")
        if sha_file(path) != shard["sha256"]:
            raise ValueError(f"shard hash mismatch: {path.name}")
        shard_count = 0
        with path.open("r", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                embedding = row["embedding"]
                if row.get("ordinal") != ordinal or embedding.get("dimension") != 384:
                    raise ValueError("shard ordinal or vector dimension mismatch")
                if embedding.get("modelId") != MODEL["modelId"] or embedding.get("artifactSha256") != MODEL["artifactSha256"]:
                    raise ValueError("shard row model binding differs")
                if embedding.get("settings") != SETTINGS or embedding.get("textHash") != row.get("textSha256"):
                    raise ValueError("shard row settings/text binding differs")
                if embedding.get("modelVersion") != expected_version:
                    raise ValueError("shard row model version differs")
                doc_id, key, text_hash = row["documentId"], row["key"], row["textSha256"]
                if doc_id in seen_ids or key in seen_keys or text_hash in seen_text_hashes:
                    raise ValueError("duplicate document id, key, or text hash")
                if sha256(doc_id.encode("utf-8")) != key:
                    raise ValueError("document key does not match its source id")
                raw_text = row["text"].encode("utf-8")
                if len(raw_text) != row["textBytes"] or len(raw_text) > 4096 or sha256(raw_text) != text_hash:
                    raise ValueError("source text bytes/hash differ")
                vector = np.asarray(embedding["vector"], dtype=np.float32)
                if vector.shape != (384,) or not np.isfinite(vector).all():
                    raise ValueError("vector is not a finite 384-vector")
                if abs(float(np.linalg.norm(vector)) - 1.0) > 1e-3:
                    raise ValueError("stored vector is not L2 normalized")
                vectors[ordinal] = vector
                metadata[ordinal] = {
                    "documentId": doc_id, "title": row["title"], "authors": row["authors"],
                    "year": row["year"], "sourceUrl": row["sourceUrl"],
                    "sourceUrlBasis": row["sourceUrlBasis"],
                    "text": row["text"], "textSha256": text_hash,
                }
                seen_ids.add(doc_id); seen_keys.add(key); seen_text_hashes.add(text_hash)
                ordinal += 1; shard_count += 1
        if shard_count != shard["rows"] or shard_count > 1000:
            raise ValueError("shard row count differs")
    if ordinal != 10000 or len(seen_ids) != 10000 or len(seen_text_hashes) != 10000:
        raise ValueError("bundle does not contain 10,000 unique records")
    return vectors, metadata


def disable_python_network() -> None:
    def denied(*_args, **_kwargs):
        raise RuntimeError("network access is disabled in the local query embedder")
    socket.socket.connect = denied
    socket.socket.connect_ex = denied
    socket.create_connection = denied
    socket.getaddrinfo = denied
    socket.gethostbyname = denied


def make_embedder(inference_assets: dict[str, bytes]):
    import onnxruntime as ort
    import tokenizers

    if (np.__version__, ort.__version__, tokenizers.__version__) != (
        EXPECTED_NUMPY, EXPECTED_ORT, EXPECTED_TOKENIZERS
    ):
        raise RuntimeError("inference dependencies must match the recorded Phase 8 versions")
    disable_telemetry = getattr(ort, "disable_telemetry_events", None)
    if not callable(disable_telemetry):
        raise RuntimeError("ONNX Runtime telemetry cannot be disabled")
    disable_telemetry()
    tokenizer = tokenizers.Tokenizer.from_buffer(inference_assets["tokenizer.json"])
    tokenizer.no_padding(); tokenizer.no_truncation()
    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    options.enable_mem_pattern = False
    options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    session = ort.InferenceSession(inference_assets["onnx/model.onnx"],
                                   sess_options=options, providers=["CPUExecutionProvider"])
    if session.get_providers() != ["CPUExecutionProvider"]:
        raise RuntimeError("query embedder is not using CPUExecutionProvider exclusively")
    input_names = {item.name for item in session.get_inputs()}
    if not {"input_ids", "attention_mask"}.issubset(input_names) or input_names - {
        "input_ids", "attention_mask", "token_type_ids"
    }:
        raise RuntimeError("ONNX model input contract differs from the pinned model")
    model_obj = dict(MODEL)
    settings_obj = dict(SETTINGS)
    canonical = json.dumps({**model_obj, **settings_obj}, sort_keys=True,
                           separators=(",", ":"), ensure_ascii=False)
    model_version = sha256(canonical.encode("utf-8"))

    def embed(text: str) -> np.ndarray:
        if not isinstance(text, str) or not text:
            raise ValueError("query must be non-empty text")
        raw = text.encode("utf-8", errors="strict")
        if len(raw) > 4096:
            raise ValueError("query exceeds 4096 UTF-8 bytes")
        full_count = len(tokenizer.encode(text, add_special_tokens=True).ids)
        tokenizer.enable_truncation(max_length=256, stride=0,
                                    strategy="longest_first", direction="right")
        encoded = tokenizer.encode(text, add_special_tokens=True)
        tokenizer.no_truncation()
        if not encoded.ids or len(encoded.ids) > 256:
            raise ValueError("query tokenizer output is empty or exceeds 256 tokens")
        feeds = {"input_ids": np.asarray([encoded.ids], dtype=np.int64),
                 "attention_mask": np.asarray([encoded.attention_mask], dtype=np.int64)}
        if "token_type_ids" in input_names:
            feeds["token_type_ids"] = np.asarray([encoded.type_ids], dtype=np.int64)
        outputs = session.run(None, feeds)
        hidden = next((value for value in outputs
                       if getattr(value, "ndim", 0) == 3 and value.shape[-1] == 384), None)
        if hidden is None or hidden.shape[0] != 1 or hidden.shape[1] != len(encoded.attention_mask):
            raise RuntimeError("ONNX output does not match token-state shape")
        hidden = np.asarray(hidden, dtype=np.float32)
        mask = np.asarray(encoded.attention_mask, dtype=np.float32)[None, :, None]
        pooled = (hidden * mask).sum(axis=1) / max(float(mask.sum()), 1.0)
        norm = float(np.linalg.norm(pooled[0]))
        if not math.isfinite(norm) or norm <= 1e-12:
            raise RuntimeError("query embedding norm is invalid")
        vector = (pooled[0] / norm).astype(np.float32)
        if vector.shape != (384,) or not np.isfinite(vector).all():
            raise RuntimeError("query embedding is not a finite normalized 384-vector")
        return vector

    return embed, model_version


def main() -> None:
    parser = argparse.ArgumentParser(description="Search the 10K local MiniLM DBLP bundle")
    parser.add_argument("--query", required=True, help="plain-text scholarly query")
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--asset-root", type=Path, required=True,
                        help="directory holding the exact pinned Phase 8 ONNX/tokenizer assets")
    parser.add_argument("--bundle-dir", type=Path, default=Path(__file__).resolve().parent)
    args = parser.parse_args()
    if not 1 <= args.top_k <= 100:
        parser.error("--top-k must be between 1 and 100")
    disable_python_network()
    global np
    import numpy as np

    bundle = args.bundle_dir.resolve(strict=True)
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    vectors, metadata = load_bundle(bundle, manifest)
    _, inference_assets = verify_assets(args.asset_root)
    embed, model_version = make_embedder(inference_assets)
    query_vector = embed(args.query)
    scores = vectors @ query_vector
    selected = np.argsort(-scores)[:args.top_k]
    result = {
        "schema": "public-local-minilm-search-results-v1",
        "query": args.query,
        "querySha256": sha256(args.query.encode("utf-8")),
        "corpusCount": len(metadata),
        "model": MODEL,
        "modelVersion": model_version,
        "settingsHash": SETTINGS["settingsHash"],
        "similarity": "cosine over L2-normalized 384-vectors",
        "results": [
            {"rank": rank, "documentId": metadata[int(i)]["documentId"],
             "title": metadata[int(i)]["title"], "authors": metadata[int(i)]["authors"],
             "year": metadata[int(i)]["year"], "sourceUrl": metadata[int(i)]["sourceUrl"],
             "textSnippet": metadata[int(i)]["text"][:320],
             "textSha256": metadata[int(i)]["textSha256"], "cosine": float(scores[int(i)])}
            for rank, i in enumerate(selected, 1)
        ],
    }
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
