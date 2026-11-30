#!/usr/bin/env python3
"""Bounded offline ONNX embedding for the Phase 8 corpus export."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from urllib.parse import urljoin, urlparse

REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
REPO = "sentence-transformers/all-MiniLM-L6-v2"
BASE_URL = f"https://huggingface.co/{REPO}/resolve/{REVISION}/"
MODEL_SHA256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
MAX_DOWNLOAD_BYTES = 96 * 1024 * 1024
MAX_CORPUS_BYTES = 2 * 1024 * 1024
MAX_INPUTS = 128
MAX_TEXT_BYTES = 4096
MAX_TOTAL_TEXT_BYTES = 256 * 1024
MAX_TOKENS = 256
MAX_WALL_SECONDS = 300
MAX_MEMORY_BYTES = 2 * 1024 * 1024 * 1024
DIMENSION = 384
CHUNKER_VERSION = "unicode-utf8-codepoint-v1"
TEMPLATE_VERSION = "phase8-template-v1"
ASSETS = (
    {"path": "onnx/model.onnx", "bytes": 90405214, "sha256": MODEL_SHA256},
    {"path": "tokenizer.json", "bytes": 466247, "gitBlobSha1": "cb202bfe2e3c98645018a6d12f182a434c9d3e02"},
    {"path": "README.md", "bytes": 10502, "gitBlobSha1": "44af2e3b0fa3a0b6239e48422972bf755f28fde0"},
    {"path": "config.json", "bytes": 612, "gitBlobSha1": "72b987fd805cfa2b58c4c8c952b274a11bfd5a00"},
    {"path": "tokenizer_config.json", "bytes": 350, "gitBlobSha1": "c79f2b6a0cea6f4b564fed1938984bace9d30ff0"},
    {"path": "special_tokens_map.json", "bytes": 112, "gitBlobSha1": "e7b0375001f109a6b8873d756ad4f7bbb15fbaa5"},
)
ALLOWED_REDIRECT_HOSTS = {"huggingface.co", "cdn-lfs.huggingface.co", "cas-bridge.xethub.hf.co", "us.aws.cdn.hf.co"}


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git_blob_sha1(data: bytes) -> str:
    return hashlib.sha1(b"blob " + str(len(data)).encode("ascii") + b"\0" + data).hexdigest()


MODEL_VIEW_POLICY_VERSION = "phase8-semantic-view-v2.1"
MODEL_VIEW_POLICY = {
    "version": MODEL_VIEW_POLICY_VERSION,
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
        "contextLabelPattern": "IGNORECASE",
        "trailingCanonicalLabelIdPattern": "IGNORECASE",
        "identityStatePatterns": "IGNORECASE",
        "danglingIdFieldPattern": "IGNORECASE",
        "machineIdPattern": "IGNORECASE",
        "urlPattern": "IGNORECASE",
        "spaceBeforePunctuationPattern": "NONE",
        "repeatedDelimiterPattern": "NONE",
        "repeatedWhitespacePattern": "NONE",
    },
}

def _regex_flags(name: str) -> int:
    return re.IGNORECASE if MODEL_VIEW_POLICY["regexFlags"][name] == "IGNORECASE" else 0

LABEL_RE = re.compile(MODEL_VIEW_POLICY["contextLabelPattern"], _regex_flags("contextLabelPattern"))
TRAILING_LABEL_ID_RE = re.compile(MODEL_VIEW_POLICY["trailingCanonicalLabelIdPattern"], _regex_flags("trailingCanonicalLabelIdPattern"))
MACHINE_ID_RE = re.compile(MODEL_VIEW_POLICY["machineIdPattern"], _regex_flags("machineIdPattern"))
URL_RE = re.compile(MODEL_VIEW_POLICY["urlPattern"], _regex_flags("urlPattern"))
DANGLING_ID_FIELD_RE = re.compile(MODEL_VIEW_POLICY["danglingIdFieldPattern"], _regex_flags("danglingIdFieldPattern"))
SPACE_BEFORE_PUNCT_RE = re.compile(MODEL_VIEW_POLICY["spaceBeforePunctuationPattern"], _regex_flags("spaceBeforePunctuationPattern"))
REPEATED_DELIMITER_RE = re.compile(MODEL_VIEW_POLICY["repeatedDelimiterPattern"], _regex_flags("repeatedDelimiterPattern"))
REPEATED_WHITESPACE_RE = re.compile(MODEL_VIEW_POLICY["repeatedWhitespacePattern"], _regex_flags("repeatedWhitespacePattern"))
STATE_RES = tuple((item["label"], re.compile(item["pattern"], _regex_flags("identityStatePatterns")))
                  for item in MODEL_VIEW_POLICY["identityStatePatterns"])

def _clean_model_view(value: str) -> str:
    value = URL_RE.sub("", value)
    value = MACHINE_ID_RE.sub("", value)
    value = DANGLING_ID_FIELD_RE.sub("", value)
    value = SPACE_BEFORE_PUNCT_RE.sub(r"\1", value)
    value = REPEATED_DELIMITER_RE.sub(";", value)
    value = REPEATED_WHITESPACE_RE.sub(" ", value)
    return value.strip(MODEL_VIEW_POLICY["stripCharacters"])


def project_semantic_input(text: str, *, is_query: bool = False) -> str:
    """Select a deterministic model view while leaving the supplied source text untouched."""
    if is_query:
        return text
    marker = MODEL_VIEW_POLICY["envelopeDelimiter"]
    boundary = text.rfind(marker)
    if boundary < 0:
        return text
    body = text[:boundary]
    lines = body.splitlines()
    if not lines or not lines[0].strip():
        raise ValueError("Generated semantic profile lacks its descriptive first line.")
    selected: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        cleaned = _clean_model_view(value)
        if cleaned and cleaned.casefold() not in seen:
            selected.append(cleaned)
            seen.add(cleaned.casefold())

    add(lines[0])
    context_marker = MODEL_VIEW_POLICY["evidenceContextMarker"]
    evidence_lines = [line.partition(context_marker)[2].strip()
                      for line in lines if context_marker in line]
    context = "\n".join(evidence_lines)
    for match in LABEL_RE.finditer(context):
        label = match.group(2).strip()
        label = TRAILING_LABEL_ID_RE.sub("", label).strip()
        add(f"{match.group(1).capitalize()}: {label}")
    # Keep distinct state facts in source order, without their linked IDs or URLs.
    for line in evidence_lines:
        for prefix, pattern in STATE_RES:
            for match in pattern.finditer(line):
                add(f"{prefix}: {match.group(1).strip()}")
    for marker_text in MODEL_VIEW_POLICY["pathStructureMarkers"]:
        if any(marker_text in line for line in evidence_lines):
            add(marker_text)
    for line in lines[1:]:
        if line.startswith(MODEL_VIEW_POLICY["producerStatePrefix"]):
            add(line)
    result = "\n".join(selected)
    if len(result.encode("utf-8")) > MAX_TEXT_BYTES:
        raise ValueError("Selected semantic input exceeds the unchanged 4096 UTF-8 byte limit.")
    return result


def bounded_tokenization(tokenizer, text: str):
    """Return original wordpiece count and the existing 256-token right-truncated encoding."""
    tokenizer.no_padding()
    tokenizer.no_truncation()
    full_count = len(tokenizer.encode(text, add_special_tokens=True).ids)
    tokenizer.enable_truncation(max_length=MAX_TOKENS, stride=0, strategy="longest_first", direction="right")
    encoding = tokenizer.encode(text, add_special_tokens=True)
    return full_count, encoding


def paths(repo_root: Path) -> tuple[Path, Path, Path]:
    repo_root = repo_root.resolve()
    target_path = repo_root / "target"
    if target_path.is_symlink() or (hasattr(target_path, "is_junction") and target_path.is_junction()):
        raise RuntimeError("Repository target directory must not be a symlink or junction.")
    target = target_path.resolve()
    if not target.is_relative_to(repo_root):
        raise RuntimeError("Repository target directory resolves outside the checkout.")
    model_root = target / "phase8-model"
    local_root = target / "phase8-local"
    if model_root.is_symlink() or local_root.is_symlink() or not model_root.is_relative_to(target) or not local_root.is_relative_to(target):
        raise RuntimeError("Generated paths escaped target or resolve through a symlink.")
    return model_root, local_root / "corpus.json", local_root / "embeddings.json"


def verify_assets(model_root: Path) -> dict[str, str]:
    if model_root.is_symlink():
        raise RuntimeError("Model assets directory must not be a symlink.")
    root = model_root.resolve()
    if not root.is_relative_to(model_root.parent.resolve()):
        raise RuntimeError("Model assets directory escaped target/phase8-model.")
    digests: dict[str, str] = {}
    for asset in ASSETS:
        path = root / asset["path"]
        if not path.resolve().is_relative_to(root) or not path.is_file() or path.is_symlink():
            raise RuntimeError(f"Pinned model asset missing or not a plain file: {asset['path']}")
        raw = path.read_bytes()
        if len(raw) != asset["bytes"]:
            raise RuntimeError(f"Pinned model asset size mismatch: {asset['path']}")
        if "sha256" in asset and sha256(raw) != asset["sha256"]:
            raise RuntimeError(f"Pinned model asset SHA256 mismatch: {asset['path']}")
        if "gitBlobSha1" in asset and git_blob_sha1(raw) != asset["gitBlobSha1"]:
            raise RuntimeError(f"Pinned model asset Git blob SHA1 mismatch: {asset['path']}")
        digests[asset["path"]] = sha256(raw)
    return digests


def download_assets(model_root: Path) -> int:
    if model_root.is_symlink():
        raise RuntimeError("Model assets directory must not be a symlink.")
    model_root.mkdir(parents=True, exist_ok=True)
    root = model_root.resolve()
    if not root.is_relative_to((model_root.parent).resolve()):
        raise RuntimeError("Model assets directory escaped target/phase8-model.")
    total = 0
    started = time.monotonic()
    for asset in ASSETS:
        rel = Path(asset["path"])
        dest = root / rel
        if not dest.resolve().is_relative_to(root) or dest.is_symlink():
            raise RuntimeError(f"Unsafe model asset destination: {rel}")
        if dest.exists():
            # Existing artifacts are accepted only after the same exact pin checks.
            verify_one(dest, asset)
            total += dest.stat().st_size
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        request = urllib.request.Request(BASE_URL + asset["path"], headers={"User-Agent": "ScholarChain-Phase8-Local-Smoke/1"})
        tmp = dest.with_suffix(dest.suffix + ".part")
        if tmp.exists() or tmp.is_symlink():
            raise RuntimeError(f"Refusing to overwrite existing model download temporary file: {tmp}")
        received = 0
        try:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                _PinnedRedirectHandler(),
            )
            with opener.open(request, timeout=30) as response, tmp.open("wb") as out:
                _validate_download_url(response.geturl())
                declared = response.headers.get("Content-Length")
                if declared and int(declared) > MAX_DOWNLOAD_BYTES - total:
                    raise RuntimeError("Pinned model download exceeds the 96 MiB total transfer bound.")
                while True:
                    if time.monotonic() - started >= MAX_WALL_SECONDS:
                        raise TimeoutError("Pinned model download exceeded the 300 second deadline.")
                    block = response.read(1024 * 1024)
                    if not block:
                        break
                    received += len(block)
                    total += len(block)
                    if total > MAX_DOWNLOAD_BYTES:
                        raise RuntimeError("Pinned model download exceeded the 96 MiB total transfer bound.")
                    out.write(block)
            if received != asset["bytes"]:
                raise RuntimeError(f"Pinned model asset byte count mismatch: {asset['path']}")
            verify_one(tmp, asset)
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink()
    if total > MAX_DOWNLOAD_BYTES:
        raise RuntimeError("Pinned model assets exceed the 96 MiB total transfer bound.")
    verify_assets(root)
    return total


def _validate_download_url(url: str) -> None:
    """Enforce the fixed HTTPS authority policy before any request is followed."""
    try:
        parsed = urlparse(url)
        port = parsed.port
    except ValueError as exc:
        raise RuntimeError("Ambiguous model download URL authority.") from exc
    if (
        parsed.scheme.lower() != "https"
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
        or parsed.hostname is None
        or parsed.hostname.lower() not in ALLOWED_REDIRECT_HOSTS
        or port not in (None, 443)
        or parsed.fragment
        or any(char.isspace() for char in url)
        or "\\" in url
    ):
        raise RuntimeError("Unexpected or ambiguous model download URL authority.")


class _PinnedRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Reject an unapproved hop before urllib opens its destination."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        destination = urljoin(req.full_url, newurl)
        _validate_download_url(destination)
        return super().redirect_request(req, fp, code, msg, headers, destination)


def verify_one(path: Path, asset: dict) -> None:
    if not path.is_file() or path.is_symlink():
        raise RuntimeError(f"Pinned model asset missing or not a plain file: {asset['path']}")
    raw = path.read_bytes()
    if len(raw) != asset["bytes"]:
        raise RuntimeError(f"Pinned model asset size mismatch: {asset['path']}")
    if "sha256" in asset and sha256(raw) != asset["sha256"]:
        raise RuntimeError(f"Pinned model asset SHA256 mismatch: {asset['path']}")
    if "gitBlobSha1" in asset and git_blob_sha1(raw) != asset["gitBlobSha1"]:
        raise RuntimeError(f"Pinned model asset Git blob SHA1 mismatch: {asset['path']}")


def load_corpus(path: Path, expected_sha: str | None = None) -> tuple[dict, list[dict], list[dict], int, str]:
    if not path.is_file() or path.is_symlink():
        raise RuntimeError("Corpus export missing or not a plain file: target/phase8-local/corpus.json")
    if path.stat().st_size > MAX_CORPUS_BYTES:
        raise RuntimeError("Corpus JSON exceeds the 2 MiB metadata-file limit.")
    raw = path.read_bytes()
    corpus_sha = sha256(raw)
    if expected_sha is not None and corpus_sha != expected_sha:
        raise RuntimeError("Corpus export changed while the isolated worker was starting.")
    corpus = json.loads(raw.decode("utf-8"))
    if corpus.get("status") != "CORPUS_EXPORT_ONLY_MODEL_NOT_RUN":
        raise RuntimeError("Corpus export status is not the expected producer output.")
    documents = corpus.get("documents")
    queries = corpus.get("queries")
    if not isinstance(documents, list) or not isinstance(queries, list):
        raise RuntimeError("Corpus export must contain documents and queries arrays.")
    if not documents or not queries:
        raise RuntimeError("Corpus export must include at least one document and one query.")
    if len(documents) + len(queries) > MAX_INPUTS:
        raise RuntimeError("Corpus plus query count exceeds 128 inputs.")
    total_text_bytes = 0
    for kind, rows in (("document", documents), ("query", queries)):
        seen_ids: set[str] = set()
        for row in rows:
            if not isinstance(row, dict):
                raise RuntimeError(f"Malformed {kind} input row.")
            key = "documentId" if kind == "document" else "queryId"
            identity = row.get(key)
            if not isinstance(identity, str) or not identity or identity in seen_ids:
                raise RuntimeError(f"Missing or duplicate {kind} identity: {key}")
            seen_ids.add(identity)
            text = row.get("textUtf8") if kind == "document" else row.get("text")
            if not isinstance(text, str):
                raise RuntimeError(f"Missing UTF-8 text for {kind} {identity}.")
            encoded = text.encode("utf-8", errors="strict")
            if len(encoded) > MAX_TEXT_BYTES:
                raise RuntimeError(f"{kind} {identity} exceeds 4096 UTF-8 bytes.")
            total_text_bytes += len(encoded)
            expected = row.get("textHash")
            if not isinstance(expected, str) or expected != sha256(encoded):
                raise RuntimeError(f"{kind} {identity} text hash does not match exact UTF-8 bytes.")
            if kind == "document":
                if not all(isinstance(row.get(k), str) and row[k] for k in ("index", "documentType")):
                    raise RuntimeError(f"Document {identity} is missing route/type provenance.")
                evidence = row.get("licenseEvidence")
                if not isinstance(evidence, list) or not evidence or any(not isinstance(v, str) or not v for v in evidence):
                    raise RuntimeError(f"Document {identity} lacks explicit license evidence.")
    if total_text_bytes > MAX_TOTAL_TEXT_BYTES:
        raise RuntimeError("Combined corpus and query text exceeds 256 KiB.")
    return corpus, documents, queries, total_text_bytes, corpus_sha


def stripped_environment() -> dict[str, str]:
    allowed = ("PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "PROGRAMDATA")
    result = {key: os.environ[key] for key in allowed if key in os.environ}
    result["PYTHONUTF8"] = "1"
    result["PYTHONDONTWRITEBYTECODE"] = "1"
    return result


def make_job_object():
    if os.name != "nt":
        raise RuntimeError("Enforced Windows Job Object resource controls are unavailable on this platform.")
    import ctypes
    from ctypes import wintypes

    SIZE_T = ctypes.c_size_t
    ULONG_PTR = ctypes.c_size_t

    class BasicLimit(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_longlong), ("PerJobUserTimeLimit", ctypes.c_longlong),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", SIZE_T), ("MaximumWorkingSetSize", SIZE_T),
                    ("ActiveProcessLimit", wintypes.DWORD), ("Affinity", ULONG_PTR), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]
    class IoCounters(ctypes.Structure):
        _fields_ = [(name, ctypes.c_ulonglong) for name in ("ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                    "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]
    class ExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", BasicLimit), ("IoInfo", IoCounters), ("ProcessMemoryLimit", SIZE_T),
                    ("JobMemoryLimit", SIZE_T), ("PeakProcessMemoryUsed", SIZE_T), ("PeakJobMemoryUsed", SIZE_T)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel.TerminateJobObject.restype = wintypes.BOOL
    kernel.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    kernel.QueryInformationJobObject.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    info = ExtendedLimit()
    info.BasicLimitInformation.LimitFlags = 0x00002000 | 0x00000200 | 0x00000008  # kill on close, job memory, active process
    info.BasicLimitInformation.ActiveProcessLimit = 1
    info.JobMemoryLimit = MAX_MEMORY_BYTES
    if not kernel.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
        err = ctypes.get_last_error(); kernel.CloseHandle(job); raise ctypes.WinError(err)
    return kernel, job, ExtendedLimit


def close_handle(kernel, handle) -> None:
    if handle:
        kernel.CloseHandle(handle)


def run_isolated(args, repo_root: Path, model_root: Path, corpus_path: Path, output_path: Path) -> dict:
    # Only standard-library imports happen before the child is placed under job limits.
    if os.name != "nt":
        raise RuntimeError("Local model inference requires enforced Windows Job Object limits; this host is not Windows.")
    _, docs, queries, _, corpus_sha = load_corpus(corpus_path)
    verify_assets(model_root)
    cmd = [sys.executable, str(Path(__file__).resolve()), "--_worker", "--repo", str(repo_root), "--corpus-sha256", corpus_sha]
    proc = subprocess.Popen(cmd, cwd=repo_root, env=stripped_environment(), stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
    kernel = job = None
    started = time.monotonic()
    try:
        kernel, job, info_type = make_job_object()
        import ctypes
        from ctypes import wintypes
        if not kernel.AssignProcessToJobObject(job, wintypes.HANDLE(proc._handle)):
            err = ctypes.get_last_error()
            proc.kill(); proc.wait()
            raise ctypes.WinError(err)
        # The child imports numpy, tokenizers and ONNX Runtime only after this release.
        try:
            stdout, stderr = proc.communicate(input="GO\n", timeout=MAX_WALL_SECONDS)
        except subprocess.TimeoutExpired:
            kernel.TerminateJobObject(job, 124)
            proc.wait(timeout=10)
            raise TimeoutError("Local model inference exceeded the enforced 300 second wall deadline.")
        elapsed = time.monotonic() - started
        if proc.returncode != 0:
            raise RuntimeError(f"Bounded local model worker failed ({proc.returncode}): {stderr[-3000:]}")
        report = json.loads(stdout)
        info = info_type()
        ret = wintypes.DWORD()
        if not kernel.QueryInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info), ctypes.byref(ret)):
            raise ctypes.WinError(ctypes.get_last_error())
        if int(info.PeakJobMemoryUsed) <= 0:
            raise RuntimeError("Windows Job Object did not report peak worker memory; refusing unverifiable execution evidence.")
        report.setdefault("runtime", {})["downloadBytes"] = 0
        report["runtime"]["wallMillis"] = elapsed * 1000.0
        report["runtime"]["peakMemoryBytes"] = int(info.PeakJobMemoryUsed)
        report["execution"] = {
            "status": "LOCAL_ONLY",
            "durationSeconds": round(elapsed, 3),
            "peakMemoryBytes": int(info.PeakJobMemoryUsed),
            "jobMemoryLimitBytes": MAX_MEMORY_BYTES,
            "wallLimitSeconds": MAX_WALL_SECONDS,
            "networkControls": {
                "pythonSocketApis": "BLOCKED_BY_RUNTIME_HOOKS",
                "onnxRuntimeTelemetry": "DISABLED",
                "nativeOrOsNetworkEnforcement": "NOT_ENFORCED",
                "nativeOrOsNetworkMeasurement": "NOT_MEASURED",
            },
            "workerProcessCountLimit": 1,
        }
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if output_path.is_symlink():
            raise RuntimeError("Refusing to replace a symlink embeddings output.")
        tmp = output_path.with_suffix(".json.part")
        if tmp.exists() or tmp.is_symlink():
            raise RuntimeError("Refusing to overwrite an existing embeddings temporary file.")
        tmp.write_text(json.dumps(report, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
        os.replace(tmp, output_path)
        return report["execution"]
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        close_handle(kernel, job)


def worker_main(repo_root: Path, expected_sha: str) -> None:
    gate = sys.stdin.readline()
    if gate != "GO\n":
        raise RuntimeError("Isolated worker did not receive the parent's resource-control release token.")
    # Block Python-level network APIs during all model inference and artifact loads.
    import socket
    def network_disabled(*_args, **_kwargs):
        raise RuntimeError("Network access is disabled inside the inference worker.")
    socket.socket.connect = network_disabled
    socket.socket.connect_ex = network_disabled
    socket.create_connection = network_disabled
    socket.create_server = network_disabled
    socket.getaddrinfo = network_disabled
    socket.gethostbyname = network_disabled
    import numpy as np
    import onnxruntime as ort
    import tokenizers

    disable_telemetry = getattr(ort, "disable_telemetry_events", None)
    if not callable(disable_telemetry):
        raise RuntimeError("Installed ONNX Runtime cannot disable telemetry events; refusing unverified execution.")
    disable_telemetry()

    model_root, corpus_path, _ = paths(repo_root)
    digests = verify_assets(model_root)  # All pins are checked before tokenizer/model loading.
    corpus, documents, queries, total_text_bytes, corpus_sha = load_corpus(corpus_path, expected_sha)
    tokenizer_path = model_root / "tokenizer.json"
    tokenizer = tokenizers.Tokenizer.from_file(str(tokenizer_path))
    tokenizer.no_padding()
    prepared_documents = []
    prepared_queries = []
    selected_by_hash: dict[str, str] = {}
    selected_total_text_bytes = 0
    for row in documents:
        original = row["textUtf8"]
        selected = project_semantic_input(original)
        selected_hash = sha256(selected.encode("utf-8"))
        previous = selected_by_hash.setdefault(row["textHash"], selected_hash)
        if previous != selected_hash:
            raise RuntimeError("Identical original text hash selected inconsistent model views.")
        selected_total_text_bytes += len(selected.encode("utf-8"))
        prepared_documents.append((row, original, selected))
    for row in queries:
        original = row["text"]
        selected = project_semantic_input(original, is_query=True)
        selected_hash = sha256(selected.encode("utf-8"))
        previous = selected_by_hash.setdefault(row["textHash"], selected_hash)
        if previous != selected_hash:
            raise RuntimeError("Identical original text hash selected inconsistent model views.")
        selected_total_text_bytes += len(selected.encode("utf-8"))
        prepared_queries.append((row, original, selected))
    if selected_total_text_bytes > MAX_TOTAL_TEXT_BYTES:
        raise RuntimeError("Combined selected model-view text exceeds the unchanged 256 KiB limit.")

    session_options = ort.SessionOptions()
    session_options.intra_op_num_threads = 1
    session_options.inter_op_num_threads = 1
    session_options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    session_options.enable_mem_pattern = False
    session_options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    session = ort.InferenceSession(str(model_root / "onnx/model.onnx"), sess_options=session_options,
                                   providers=["CPUExecutionProvider"])
    if session.get_providers() != ["CPUExecutionProvider"]:
        raise RuntimeError(f"Unexpected ONNX providers: {session.get_providers()}")
    model_inputs = {item.name for item in session.get_inputs()}
    if not {"input_ids", "attention_mask"}.issubset(model_inputs) or model_inputs - {"input_ids", "attention_mask", "token_type_ids"}:
        raise RuntimeError(f"Unexpected pinned ONNX input contract: {sorted(model_inputs)}")

    settings_core = {
        "normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": MAX_TOKENS,
        "truncation": "right-after-special-tokens-record-original-and-selected-count-v1", "padding": "none-single-input",
        "chunkerVersion": CHUNKER_VERSION, "templateVersion": TEMPLATE_VERSION,
        "semanticInputProjection": MODEL_VIEW_POLICY,
        "dimension": DIMENSION, "maxUtf8BytesPerInput": MAX_TEXT_BYTES, "maxCombinedTextBytes": MAX_TOTAL_TEXT_BYTES,
        "onnxArtifactSha256": MODEL_SHA256, "tokenizerSha256": digests["tokenizer.json"],
        "onnxRuntimeVersion": ort.__version__, "tokenizersVersion": tokenizers.__version__, "numpyVersion": np.__version__,
        "executionProvider": "CPUExecutionProvider", "intraOpThreads": 1, "interOpThreads": 1,
        "executionMode": "ORT_SEQUENTIAL", "meanPoolingEpsilon": 1e-12,
        "graphOptimizationLevel": "ORT_ENABLE_ALL", "enableMemPattern": False,
        "telemetryDisabled": True,
    }
    settings_hash = sha256(json.dumps(settings_core, sort_keys=True, separators=(",", ":")).encode("utf-8"))

    embedding_cache: dict[str, tuple[list[float], int, int, bool, str]] = {}
    def embed(original_text: str, selected_text: str, text_hash: str):
        selected_bytes = selected_text.encode("utf-8")
        if len(selected_bytes) > MAX_TEXT_BYTES:
            raise RuntimeError("Selected semantic input exceeds the unchanged 4096 UTF-8 byte limit.")
        selected_hash = sha256(selected_bytes)
        if text_hash in embedding_cache:
            cached = embedding_cache[text_hash]
            if cached[4] != selected_hash:
                raise RuntimeError("Identical original text hash selected inconsistent model views.")
            return cached
        original_full_count, _ = bounded_tokenization(tokenizer, original_text)
        selected_full_count, encoded = bounded_tokenization(tokenizer, selected_text)
        ids = encoded.ids
        mask = encoded.attention_mask
        type_ids = encoded.type_ids
        if not ids or len(ids) > MAX_TOKENS or len(mask) != len(ids):
            raise RuntimeError("Tokenizer output violates the unchanged 256-token bound.")
        feeds = {"input_ids": np.asarray([ids], dtype=np.int64), "attention_mask": np.asarray([mask], dtype=np.int64)}
        if "token_type_ids" in model_inputs:
            feeds["token_type_ids"] = np.asarray([type_ids], dtype=np.int64)
        outputs = session.run(None, feeds)
        hidden = next((value for value in outputs if getattr(value, "ndim", 0) == 3 and value.shape[-1] == DIMENSION), None)
        if hidden is None or hidden.shape[0] != 1 or hidden.shape[1] != len(mask):
            raise RuntimeError("ONNX output does not match the pinned 384-dimensional token-hidden-state contract.")
        hidden = np.asarray(hidden, dtype=np.float32)
        weights = np.asarray(mask, dtype=np.float32)[None, :, None]
        pooled = (hidden * weights).sum(axis=1) / max(float(weights.sum()), 1.0)
        norm = float(np.linalg.norm(pooled[0]))
        if not math.isfinite(norm) or norm <= 1e-12:
            raise RuntimeError("Mean pooled ONNX output has an invalid L2 norm.")
        vector = (pooled[0] / norm).astype(np.float32)
        if vector.shape != (DIMENSION,) or not np.isfinite(vector).all():
            raise RuntimeError("Normalized ONNX embedding is invalid.")
        result = ([float(x) for x in vector], original_full_count, selected_full_count,
                  selected_full_count > MAX_TOKENS, selected_hash)
        embedding_cache[text_hash] = result
        return result

    vectors = []
    documents_seen: set[str] = set()
    input_receipts = []
    for row, original, selected in prepared_documents:
        text_hash = row["textHash"]
        values, original_count, selected_count, truncated, selected_hash = embed(original, selected, text_hash)
        if text_hash not in documents_seen:
            vectors.append({"textHash": text_hash, "selectedInputHash": selected_hash, "values": values,
                            "originalTokenCount": original_count, "selectedInputTokenCount": selected_count,
                            "originalWouldTruncate": original_count > MAX_TOKENS, "truncated": truncated})
            documents_seen.add(text_hash)
        input_receipts.append({"kind": "document", "id": row["documentId"], "textHash": text_hash,
                               "originalProfileHash": text_hash, "selectedInputHash": selected_hash,
                               "originalProfileBytes": len(original.encode("utf-8")),
                               "selectedInputBytes": len(selected.encode("utf-8")),
                               "originalFullProfileTokenCount": original_count,
                               "originalWouldTruncate": original_count > MAX_TOKENS,
                               "selectedInputTokenCount": selected_count, "truncated": truncated})
    query_vectors = []
    for row, original, selected in prepared_queries:
        values, original_count, selected_count, truncated, selected_hash = embed(original, selected, row["textHash"])
        query_vectors.append({"queryId": row["queryId"], "textHash": row["textHash"],
                              "selectedInputHash": selected_hash, "values": values,
                              "originalTokenCount": original_count, "selectedInputTokenCount": selected_count,
                              "originalWouldTruncate": original_count > MAX_TOKENS, "truncated": truncated})
        input_receipts.append({"kind": "query", "id": row["queryId"], "textHash": row["textHash"],
                               "selectedInputHash": selected_hash,
                               "originalTextBytes": len(original.encode("utf-8")),
                               "selectedInputBytes": len(selected.encode("utf-8")),
                               "originalFullProfileTokenCount": original_count,
                               "originalWouldTruncate": original_count > MAX_TOKENS,
                               "selectedInputTokenCount": selected_count, "truncated": truncated})
    report = {
        "status": "LOCAL_ONNX_EMBEDDINGS",
        "corpusSha256": corpus_sha,
        "model": {"provider": "onnxruntime-cpu", "modelId": REPO, "revision": REVISION,
                  "artifactSha256": MODEL_SHA256, "licenseId": "Apache-2.0", "dimension": DIMENSION},
        "settingsDetails": settings_core,
        "semanticInputProjectionVersion": MODEL_VIEW_POLICY_VERSION,
        "settings": {"normalization": settings_core["normalization"], "pooling": settings_core["pooling"],
                     "inputLimitTokens": MAX_TOKENS, "chunkerVersion": CHUNKER_VERSION,
                     "templateVersion": TEMPLATE_VERSION, "settingsHash": settings_hash},
        "runtime": {"artifactSha256": MODEL_SHA256, "artifactRevision": REVISION,
                    "artifactLicenseId": "Apache-2.0", "inputCount": len(embedding_cache),
                    "truncatedInputs": sum(1 for _, _, _, truncated, _ in embedding_cache.values() if truncated),
                    "python": sys.version.split()[0], "onnxruntime": ort.__version__,
                    "numpy": np.__version__, "tokenizers": tokenizers.__version__,
                    "executionProvider": "CPUExecutionProvider", "intraOpThreads": 1, "interOpThreads": 1,
                    "executionMode": "ORT_SEQUENTIAL", "graphOptimizationLevel": "ORT_ENABLE_ALL", "enableMemPattern": False,
                    "telemetryDisabled": True},
        "assets": {"revision": REVISION, "licenseId": "Apache-2.0",
                   "verifiedTotalBytes": sum(asset["bytes"] for asset in ASSETS), "digests": digests},
        "limits": {"corpusFileBytes": MAX_CORPUS_BYTES, "inputCount": MAX_INPUTS, "textBytesEach": MAX_TEXT_BYTES,
                   "combinedTextBytes": MAX_TOTAL_TEXT_BYTES, "tokensEach": MAX_TOKENS,
                   "wallSeconds": MAX_WALL_SECONDS, "memoryBytes": MAX_MEMORY_BYTES},
        "counts": {"documents": len(documents), "uniqueDocumentVectors": len(vectors), "queries": len(queries),
                   "totalInputTexts": len(documents) + len(queries), "uniqueInputHashes": len(embedding_cache),
                   "combinedTextBytes": total_text_bytes, "selectedCombinedTextBytes": selected_total_text_bytes,
                   "originalWouldTruncateInputs": sum(1 for _, original_count, _, _, _ in embedding_cache.values()
                                                       if original_count > MAX_TOKENS),
                   "truncatedInputs": sum(1 for _, _, _, truncated, _ in embedding_cache.values() if truncated)},
        "inputReceipts": input_receipts,
        "vectors": vectors,
        "queries": query_vectors,
    }
    sys.stdout.write(json.dumps(report, ensure_ascii=False, separators=(",", ":")) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Produce bounded local Phase 8 MiniLM vectors.")
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--download-only", action="store_true", help="Fetch and verify only the pinned public model assets.")
    parser.add_argument("--_worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--corpus-sha256", help=argparse.SUPPRESS)
    args = parser.parse_args()
    repo_root = args.repo.resolve()
    model_root, corpus_path, output_path = paths(repo_root)
    if args.download_only:
        if args._worker:
            parser.error("--download-only cannot be combined with worker mode")
        transferred = download_assets(model_root)
        print(json.dumps({"status": "PINNED_ASSETS_VERIFIED", "modelDirectory": str(model_root),
                          "downloadedOrExistingBytes": transferred, "maximumTransferBytes": MAX_DOWNLOAD_BYTES}, indent=2))
        return 0
    if args._worker:
        if not args.corpus_sha256:
            parser.error("worker mode requires its parent-bound corpus hash")
        worker_main(repo_root, args.corpus_sha256)
        return 0
    if args.corpus_sha256:
        parser.error("--corpus-sha256 is reserved for the isolated worker")
    execution = run_isolated(args, repo_root, model_root, corpus_path, output_path)
    print(json.dumps({"status": "LOCAL_ONNX_EMBEDDINGS_WRITTEN", "output": str(output_path), **execution}, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"local embedding smoke failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(2)
