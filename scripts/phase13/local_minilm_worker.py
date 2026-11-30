#!/usr/bin/env python3
"""Single-query, offline CPU MiniLM worker for Phase 13.

Protocol: invoke one fresh process with ``--asset-root`` naming the already
retained target/phase8-model directory. Send one JSON object with exactly one
string field, ``text``, followed by EOF on stdin. Receive exactly one JSON
object on stdout. The caller MUST impose a process deadline and kill this
process on timeout; this worker never accepts a batch or starts a server.

No model download, endpoint, credential, environment discovery, telemetry,
or text logging is performed. Runtime dependencies are the already installed
Python 3.14 user-site packages numpy==2.4.1, onnxruntime==1.24.2, and
tokenizers==0.22.2. Asset pins and semantic algorithm are copied from the
accepted Phase 8 binding and scripts/phase8/local-embedding-smoke.py.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import sys

REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
MODEL_ID = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_SHA256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
LICENSE_ID = "Apache-2.0"
DIMENSION = 384
MAX_INPUT_BYTES = 4096
MAX_REQUEST_BYTES = 16 * 1024
MAX_RESPONSE_BYTES = 16 * 1024
MAX_TOKENS = 256
EXPECTED_NUMPY = "2.4.1"
EXPECTED_ORT = "1.24.2"
EXPECTED_TOKENIZERS = "0.22.2"
ACCEPTED_SETTINGS_HASH = "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
MODEL_VIEW_POLICY = {
    "version": "phase8-semantic-view-v2.1",
    "queryMode": "exact-utf8-pass-through-v1",
    "documentMode": "first-line-context-labels-identity-states-producer-state-v2",
    "noEnvelopeRule": "exact-utf8-pass-through-if-final-delimiter-is-absent",
    "envelopeDelimiter": "\nEvidence relation/key:",
    "evidenceContextMarker": "Evidence-linked context:",
    "producerStatePrefix": "Producer state:",
    "firstLineRule": "first-physical-line-preserved-after-configured-sanitization",
    "contextLabelPattern": r"\b(topic|institution)\s*:\s*([^;\r\n]+)",
    "trailingCanonicalLabelIdPattern": r"\s+\((?:(?:researcher|work):scholarchain:phase6:[0-9a-f]{64}|mention:[0-9a-f]{64}|(?:institution|topic):openalex-[A-Za-z0-9-]+:[a-f0-9]{8,64})\)$",
    "identityStatePatterns": [
        {"label": "Authorship observation state", "pattern": r"\bAuthorship observation state:\s*([^;\r\n]+)"},
        {"label": "Work-year conflict state", "pattern": r"\bWork-year conflict state:\s*([^;\r\n]+)"},
    ],
    "producerStateRule": "preserve-lines-prefixed-by-configured-Producer-state-sanitize-machine-ids-and-URLs",
    "pathStructureMarkers": ["Stored producer path researchers", "Stored producer supporting work IDs"],
    "pathStructureRule": "preserve-marker-phrases-without-linked-identifiers",
    "dedupeRule": "casefold-first-occurrence",
    "sanitizationOrder": ["remove-https-urls", "remove-known-canonical-id-shapes", "remove-dangling-id-fields", "normalize-whitespace-and-punctuation"],
    "danglingIdFieldPattern": r"\s+for\s+(?:work|researcher|mention|community|institution|topic|path)\s*=\s*(?=;|$)",
    "spaceBeforePunctuationPattern": r"\s+([,;:.])",
    "repeatedDelimiterPattern": r"[;,:]\s*[;,:]+",
    "repeatedWhitespacePattern": r"\s{2,}",
    "stripCharacters": " \t;,:->",
    "machineIdPattern": r"\b(?:(?:researcher|work):scholarchain:phase6:[0-9a-f]{64}|mention:[0-9a-f]{64}|(?:institution|topic):openalex-[A-Za-z0-9-]+:[a-f0-9]{8,64})\b",
    "urlPattern": r"https?://[^\s]+",
    "regexFlags": {
        "contextLabelPattern": "IGNORECASE", "trailingCanonicalLabelIdPattern": "IGNORECASE",
        "identityStatePatterns": "IGNORECASE", "danglingIdFieldPattern": "IGNORECASE",
        "machineIdPattern": "IGNORECASE", "urlPattern": "IGNORECASE",
        "spaceBeforePunctuationPattern": "NONE", "repeatedDelimiterPattern": "NONE",
        "repeatedWhitespacePattern": "NONE",
    },
}

# All six Phase 8 asset byte counts and digests are checked before model load.
ASSETS = (
    ("onnx/model.onnx", 90405214, "sha256", MODEL_SHA256),
    ("tokenizer.json", 466247, "git", "cb202bfe2e3c98645018a6d12f182a434c9d3e02"),
    ("README.md", 10502, "git", "44af2e3b0fa3a0b6239e48422972bf755f28fde0"),
    ("config.json", 612, "git", "72b987fd805cfa2b58c4c8c952b274a11bfd5a00"),
    ("tokenizer_config.json", 350, "git", "c79f2b6a0cea6f4b564fed1938984bace9d30ff0"),
    ("special_tokens_map.json", 112, "git", "e7b0375001f109a6b8873d756ad4f7bbb15fbaa5"),
)
INFERENCE_ASSET_PATHS = frozenset(("onnx/model.onnx", "tokenizer.json"))


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _git_blob_sha1(data: bytes) -> str:
    return hashlib.sha1(b"blob " + str(len(data)).encode("ascii") + b"\0" + data).hexdigest()


def validate_text(text: object) -> tuple[str, bytes, str]:
    if not isinstance(text, str) or not text:
        raise ValueError("text must be a non-empty string")
    raw = text.encode("utf-8", errors="strict")
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError("UTF-8 query exceeds 4096 bytes")
    return text, raw, _sha256(raw)


def parse_request(raw: bytes) -> tuple[str, bytes, str]:
    if not raw or len(raw) > MAX_REQUEST_BYTES:
        raise ValueError("request is empty or exceeds the 16 KiB protocol bound")
    try:
        value = json.loads(raw.decode("utf-8", errors="strict"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("request must be one UTF-8 JSON object") from exc
    if not isinstance(value, dict) or set(value) != {"text"}:
        raise ValueError("request must contain exactly the text field")
    return validate_text(value["text"])


def encode_response(result: dict) -> bytes:
    encoded = (json.dumps(result, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
    if len(encoded) > MAX_RESPONSE_BYTES:
        raise ValueError("response exceeds the 16 KiB protocol bound")
    return encoded


def _verify_assets(asset_root: Path, *, capture_inference_bytes: bool = False) -> tuple[dict[str, str], dict[str, bytes]]:
    if (asset_root.is_symlink() or getattr(asset_root, "is_junction", lambda: False)()
            or not asset_root.is_dir()):
        raise ValueError("asset root must be an existing non-symlink directory")
    root = asset_root.resolve(strict=True)
    result: dict[str, str] = {}
    inference_assets: dict[str, bytes] = {}
    for relative, size, digest_kind, expected in ASSETS:
        path = root.joinpath(*relative.split("/"))
        if (path.is_symlink() or getattr(path, "is_junction", lambda: False)()
                or not path.is_file() or not path.resolve(strict=True).is_relative_to(root)):
            raise ValueError("pinned model asset is missing or not a plain in-root file")
        before = path.stat()
        if before.st_size != size:
            raise ValueError("pinned model asset byte count mismatch")
        sha = hashlib.sha256()
        git = hashlib.sha1()
        if digest_kind == "git":
            git.update(b"blob " + str(size).encode("ascii") + b"\0")
        read_count = 0
        captured = None
        with path.open("rb") as stream:
            if capture_inference_bytes and relative in INFERENCE_ASSET_PATHS:
                captured = stream.read(size + 1)
                read_count = len(captured)
                if read_count > size:
                    raise ValueError("pinned model asset grew beyond its byte bound")
                sha.update(captured)
                if digest_kind == "git":
                    git.update(captured)
            else:
                while read_count <= size:
                    block = stream.read(min(1024 * 1024, size + 1 - read_count))
                    if not block:
                        break
                    read_count += len(block)
                    if read_count > size:
                        raise ValueError("pinned model asset grew beyond its byte bound")
                    sha.update(block)
                    if digest_kind == "git":
                        git.update(block)
        after = path.stat()
        if read_count != size or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("pinned model asset changed while being verified")
        actual = sha.hexdigest() if digest_kind == "sha256" else git.hexdigest()
        if actual != expected:
            raise ValueError("pinned model asset digest mismatch")
        result[relative] = sha.hexdigest()
        if captured is not None:
            # Inference receives these immutable, already-hashed bytes. It never
            # reopens a mutable asset path after verification.
            inference_assets[relative] = captured
    return result, inference_assets


def verify_assets(asset_root: Path) -> dict[str, str]:
    """Verify all pinned assets and return their SHA-256 identities."""
    digests, _ = _verify_assets(asset_root)
    return digests


def settings_identity(ort_version: str, tokenizers_version: str, numpy_version: str) -> dict:
    core = {
        "normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": MAX_TOKENS,
        "truncation": "right-after-special-tokens-record-original-and-selected-count-v1",
        "padding": "none-single-input", "chunkerVersion": "unicode-utf8-codepoint-v1",
        "templateVersion": "phase8-template-v1", "semanticInputProjection": MODEL_VIEW_POLICY,
        "dimension": DIMENSION, "maxUtf8BytesPerInput": MAX_INPUT_BYTES,
        "maxCombinedTextBytes": 262144, "onnxArtifactSha256": MODEL_SHA256,
        "tokenizerSha256": "", "onnxRuntimeVersion": ort_version,
        "tokenizersVersion": tokenizers_version, "numpyVersion": numpy_version,
        "executionProvider": "CPUExecutionProvider", "intraOpThreads": 1,
        "interOpThreads": 1, "executionMode": "ORT_SEQUENTIAL", "meanPoolingEpsilon": 1e-12,
        "graphOptimizationLevel": "ORT_ENABLE_ALL", "enableMemPattern": False,
        "telemetryDisabled": True,
    }
    return core


def _disable_python_network() -> None:
    # Block Python socket entry points before importing inference libraries.
    import socket
    def denied(*_args, **_kwargs):
        raise RuntimeError("network access is disabled in the local model worker")
    socket.socket.connect = denied
    socket.socket.connect_ex = denied
    socket.create_connection = denied
    socket.create_server = denied
    socket.getaddrinfo = denied
    socket.gethostbyname = denied


def embed(text: str, raw: bytes, text_hash: str, asset_root: Path) -> dict:
    digests, inference_assets = _verify_assets(asset_root, capture_inference_bytes=True)
    import numpy as np
    import onnxruntime as ort
    import tokenizers

    if (np.__version__, ort.__version__, tokenizers.__version__) != (
        EXPECTED_NUMPY, EXPECTED_ORT, EXPECTED_TOKENIZERS
    ):
        raise RuntimeError("installed inference package versions differ from accepted Phase 8 environment")
    disable_telemetry = getattr(ort, "disable_telemetry_events", None)
    if not callable(disable_telemetry):
        raise RuntimeError("ONNX Runtime telemetry cannot be disabled")
    disable_telemetry()

    tokenizer = tokenizers.Tokenizer.from_buffer(inference_assets["tokenizer.json"])
    tokenizer.no_padding()
    tokenizer.no_truncation()
    full_count = len(tokenizer.encode(text, add_special_tokens=True).ids)
    tokenizer.enable_truncation(max_length=MAX_TOKENS, stride=0,
                                strategy="longest_first", direction="right")
    encoded = tokenizer.encode(text, add_special_tokens=True)
    if not encoded.ids or len(encoded.ids) > MAX_TOKENS or len(encoded.attention_mask) != len(encoded.ids):
        raise RuntimeError("tokenizer output violates the 256-token bound")

    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    options.enable_mem_pattern = False
    options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    session = ort.InferenceSession(inference_assets["onnx/model.onnx"], sess_options=options,
                                   providers=["CPUExecutionProvider"])
    if session.get_providers() != ["CPUExecutionProvider"]:
        raise RuntimeError("runtime did not select CPUExecutionProvider exclusively")
    names = {item.name for item in session.get_inputs()}
    if not {"input_ids", "attention_mask"}.issubset(names) or names - {
        "input_ids", "attention_mask", "token_type_ids"
    }:
        raise RuntimeError("ONNX model input contract differs from accepted MiniLM model")
    feeds = {"input_ids": np.asarray([encoded.ids], dtype=np.int64),
             "attention_mask": np.asarray([encoded.attention_mask], dtype=np.int64)}
    if "token_type_ids" in names:
        feeds["token_type_ids"] = np.asarray([encoded.type_ids], dtype=np.int64)
    outputs = session.run(None, feeds)
    hidden = next((value for value in outputs
                   if getattr(value, "ndim", 0) == 3 and value.shape[-1] == DIMENSION), None)
    if hidden is None or hidden.shape[0] != 1 or hidden.shape[1] != len(encoded.attention_mask):
        raise RuntimeError("ONNX output does not match the 384-dimensional token-state contract")
    hidden = np.asarray(hidden, dtype=np.float32)
    mask = np.asarray(encoded.attention_mask, dtype=np.float32)[None, :, None]
    pooled = (hidden * mask).sum(axis=1) / max(float(mask.sum()), 1.0)
    norm = float(np.linalg.norm(pooled[0]))
    if not math.isfinite(norm) or norm <= 1e-12:
        raise RuntimeError("attention-mask mean embedding has an invalid norm")
    vector = (pooled[0] / norm).astype(np.float32)
    if vector.shape != (DIMENSION,) or not np.isfinite(vector).all():
        raise RuntimeError("normalized embedding is not a finite 384-vector")

    core = settings_identity(ort.__version__, tokenizers.__version__, np.__version__)
    core["tokenizerSha256"] = digests["tokenizer.json"]
    computed_settings_hash = _sha256(json.dumps(core, sort_keys=True, separators=(",", ":"),
                                                   ensure_ascii=False).encode("utf-8"))
    if computed_settings_hash != ACCEPTED_SETTINGS_HASH:
        raise RuntimeError("runtime output settings do not match the accepted settings identity")
    model = {"provider": "onnxruntime-cpu", "modelId": MODEL_ID, "revision": REVISION,
             "artifactSha256": MODEL_SHA256, "licenseId": LICENSE_ID, "dimension": DIMENSION}
    settings = {"normalization": "l2", "pooling": "attention-mask-mean",
                "inputLimitTokens": MAX_TOKENS, "chunkerVersion": "unicode-utf8-codepoint-v1",
                "templateVersion": "phase8-template-v1", "settingsHash": computed_settings_hash}
    canonical = json.dumps({**model, **settings}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return {"status": "OK", "textHash": text_hash, "model": model, "settings": settings,
            "modelVersion": _sha256(canonical.encode("utf-8")),
            "tokenCount": len(encoded.ids), "originalTokenCount": full_count,
            "truncated": full_count > MAX_TOKENS, "vector": [float(x) for x in vector]}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="One-query bounded local MiniLM CPU worker")
    parser.add_argument("--asset-root", required=True, type=Path)
    parser.add_argument("--_worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--expected-text-hash", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        if not args._worker or not args.expected_text_hash:
            raise ValueError("worker may only be launched by the bounded local wrapper")
        if sys.stdin.buffer.readline(8) != b"GO\n":
            raise ValueError("bounded wrapper release token missing")
        request = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
        text, raw, text_hash = parse_request(request)
        if text_hash != args.expected_text_hash:
            raise ValueError("parent-bound text hash mismatch")
        _disable_python_network()
        result = embed(text, raw, text_hash, args.asset_root)
        sys.stdout.buffer.write(encode_response(result))
        sys.stdout.buffer.flush()
        return 0
    except Exception as exc:
        # Error type only: never echo query/model input or environment details.
        sys.stderr.write(f"local MiniLM worker failed: {type(exc).__name__}\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
