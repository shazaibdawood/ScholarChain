"""Prepare or validate a bounded real Phase 5 v3 adjudication packet.

Preparation is offline.  ``--validate-events`` only accepts a strict JSON
agent message and checks it against the exported requests; it never contacts a
model.  Real execution, when separately authorized, must use the unchanged
Phase 2 launcher and an isolated curated directory created by ``--prepare``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path


MAX_REQUESTS = 3
REQUIRED_REQUEST_FIELDS = {"candidateId", "entityType", "sourceId", "targetId", "features", "sourceEvidence", "evidenceRefs"}
ALLOWED_DECISIONS = {"accept", "reject", "abstain"}
REASON_CODES = {
    "name_match", "coauthor_overlap", "affiliation_overlap",
    "identifier_agreement", "bibliographic_agreement", "name_disagreement",
    "bibliographic_disagreement", "insufficient_evidence",
}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_requests(path: Path) -> list[dict]:
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not rows or len(rows) > MAX_REQUESTS:
        raise SystemExit(f"real adjudication request count must be 1..{MAX_REQUESTS}")
    for row in rows:
        missing = REQUIRED_REQUEST_FIELDS - row.keys()
        if missing:
            raise SystemExit(f"request missing fields: {sorted(missing)}")
        if not isinstance(row["sourceEvidence"], dict) or not isinstance(row["evidenceRefs"], list):
            raise SystemExit("sourceEvidence must be an object and evidenceRefs must be an array")
        if not isinstance(row["candidateId"], str) or not row["candidateId"].strip():
            raise SystemExit("candidateId must be a nonempty string")
    candidate_ids = [row["candidateId"] for row in rows]
    if len(candidate_ids) != len(set(candidate_ids)):
        raise SystemExit("request candidate IDs must be unique")
    return rows


def prompt_for(requests: list[dict]) -> str:
    payload = json.dumps(requests, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return """You are performing bounded scholarly entity adjudication under phase5-provisional-v3. Use only supplied request evidence. Return ONLY one JSON array with exactly one object per request, preserving order. Every object MUST contain exactly these seven keys: candidateId, sourceId, targetId, decision, confidence, reasonCodes, evidenceRefs. Copy candidateId, sourceId, and targetId exactly from the request. decision MUST be one of accept, reject, abstain. confidence MUST be a number from 0 to 1. evidenceRefs MUST contain only supplied evidence references. reasonCodes MUST contain only these machine codes: name_match, coauthor_overlap, affiliation_overlap, identifier_agreement, bibliographic_agreement, name_disagreement, bibliographic_disagreement, insufficient_evidence.

Claim name_match only when nameSimilarity >= 0.8 and both exact source-field citations ending in .name are supplied and populated. Claim coauthor_overlap only when coauthorJaccard > 0 and both .coauthors fields are cited. Claim affiliation_overlap only when affiliationOverlap > 0 and both .affiliations fields are cited. Claim identifier_agreement only when an identifier_agreement_* feature is positive and both sides' ids, doi, or orcid fields are cited. Claim bibliographic_agreement only when BOTH title similarity >= 0.8 AND yearAgreement > 0, and both sides' title and year fields are cited. Claim name_disagreement only when nameSimilarity <= 0.2 is present and both names are cited. Claim bibliographic_disagreement only when an actual title similarity <= 0.2 or actual year distance > 1 is present and the relevant titles or years are cited. Missing features cannot establish disagreement. accept MUST have no disagreement codes; reject MUST have no positive codes; abstain MUST use exactly [insufficient_evidence]. If evidence is insufficient or a predicate cannot be established, abstain. Do not invent identifiers, citations, fields, predicates, or reasons. Do not include Markdown, commentary, private reasoning, or extra keys.

REQUESTS:\n""" + payload + "\n"


def has_field(refs: set[str], source_evidence: dict, identifier: str, field: str) -> bool:
    """Require an exact endpoint-field key and a nonempty supplied value."""
    suffix = f".{identifier}.{field}"
    direct = f"{identifier}.{field}"
    for ref in refs:
        exact = ref == direct or ref.endswith(suffix)
        if exact and str(source_evidence.get(ref, "")).strip():
            return True
    return False


def validate_reason_codes(response: dict, request: dict) -> None:
    reasons = response.get("reasonCodes")
    if not isinstance(reasons, list) or not reasons or any(code not in REASON_CODES for code in reasons):
        raise SystemExit("unsupported reason code")
    decision = response["decision"]
    features = request.get("features", {})
    refs = set(response.get("evidenceRefs", []))
    source_evidence = request.get("sourceEvidence", {})
    positive = {"name_match", "coauthor_overlap", "affiliation_overlap", "identifier_agreement", "bibliographic_agreement"}
    disagreement = {"name_disagreement", "bibliographic_disagreement"}
    if decision == "abstain" and reasons != ["insufficient_evidence"]:
        raise SystemExit("abstain requires exactly insufficient_evidence")
    if decision != "abstain" and "insufficient_evidence" in reasons:
        raise SystemExit("insufficient_evidence is abstention-only")
    if decision == "accept" and (set(reasons) & disagreement):
        raise SystemExit("accept cannot claim disagreement")
    if decision == "reject" and (set(reasons) & positive):
        raise SystemExit("reject cannot claim positive evidence")
    if "name_match" in reasons and not (features.get("nameSimilarity", 0) >= .8 and has_field(refs, source_evidence, request["sourceId"], "name") and has_field(refs, source_evidence, request["targetId"], "name")):
        raise SystemExit("name_match predicate or citations not established")
    if "coauthor_overlap" in reasons and not (features.get("coauthorJaccard", 0) > 0 and has_field(refs, source_evidence, request["sourceId"], "coauthors") and has_field(refs, source_evidence, request["targetId"], "coauthors")):
        raise SystemExit("coauthor_overlap predicate or citations not established")
    if "affiliation_overlap" in reasons and not (features.get("affiliationOverlap", 0) > 0 and has_field(refs, source_evidence, request["sourceId"], "affiliations") and has_field(refs, source_evidence, request["targetId"], "affiliations")):
        raise SystemExit("affiliation_overlap predicate or citations not established")
    identifier_fields = ("ids", "doi", "orcid")
    if "identifier_agreement" in reasons and not (any(value > 0 for key, value in features.items() if key.startswith("identifier_agreement_")) and any(has_field(refs, source_evidence, request["sourceId"], field) for field in identifier_fields) and any(has_field(refs, source_evidence, request["targetId"], field) for field in identifier_fields)):
        raise SystemExit("identifier_agreement predicate not established")
    bibliographic_fields = ("title", "year")
    if "bibliographic_agreement" in reasons and not (features.get("titleSimilarity", 0) >= .8 and features.get("yearAgreement", 0) > 0 and all(has_field(refs, source_evidence, request["sourceId"], field) and has_field(refs, source_evidence, request["targetId"], field) for field in bibliographic_fields)):
        raise SystemExit("bibliographic_agreement predicate not established")
    if "name_disagreement" in reasons and not ("nameSimilarity" in features and features["nameSimilarity"] <= .2 and has_field(refs, source_evidence, request["sourceId"], "name") and has_field(refs, source_evidence, request["targetId"], "name")):
        raise SystemExit("name_disagreement predicate or citations not established")
    title_disagreement = "titleSimilarity" in features and features["titleSimilarity"] <= .2 and has_field(refs, source_evidence, request["sourceId"], "title") and has_field(refs, source_evidence, request["targetId"], "title")
    year_disagreement = "yearDistance" in features and features["yearDistance"] > 1 and has_field(refs, source_evidence, request["sourceId"], "year") and has_field(refs, source_evidence, request["targetId"], "year")
    if "bibliographic_disagreement" in reasons and not (title_disagreement or year_disagreement):
        raise SystemExit("bibliographic_disagreement predicate not established")


def prepare(args: argparse.Namespace) -> None:
    requests = read_requests(args.requests)
    root = args.curated_dir.resolve()
    (root / "candidate").mkdir(parents=True, exist_ok=True)
    (root / "context").mkdir(parents=True, exist_ok=True)
    request_bytes = ("\n".join(json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":")) for x in requests) + "\n").encode()
    prompt = prompt_for(requests)
    (root / "context" / "requests.jsonl").write_bytes(request_bytes)
    (root / "prompt.md").write_text(prompt, encoding="utf-8")
    manifest = {
        "schema": "phase5-real-adjudication-v3",
        "status": "prepared; no request dispatched",
        "requested_model": "gpt-5.6-luna",
        "served_model_identity": "unverified",
        "auth_route": "existing ChatGPT subscription via accepted Phase 2 launcher; no API credentials",
        "request_count": len(requests),
        "request_sha256": sha256_bytes(request_bytes),
        "prompt_sha256": sha256_bytes(prompt.encode()),
        "policy_version": args.policy_version,
        "cache_version": args.cache_version,
        "candidate_ids": [x["candidateId"] for x in requests],
        "human_labels_included": False,
    }
    (root / "candidate" / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, indent=2))


def validate_events(args: argparse.Namespace) -> None:
    requests = read_requests(args.requests)
    by_id = {x["candidateId"]: x for x in requests}
    messages = []
    for line in args.events.read_text(encoding="utf-8").splitlines():
        try:
            event = json.loads(line)
            item = event.get("item", {})
            if item.get("type") == "agent_message" and isinstance(item.get("text"), str):
                messages.append(item["text"])
        except json.JSONDecodeError:
            continue
    if not messages:
        raise SystemExit("no agent_message JSON response found")
    raw = messages[-1].strip()
    try:
        responses = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid strict JSON response: {exc}")
    if not isinstance(responses, list) or len(responses) != len(requests):
        raise SystemExit("response must be an array with one object per request")
    expected_ids = [request["candidateId"] for request in requests]
    response_ids = [response.get("candidateId") if isinstance(response, dict) else None for response in responses]
    if response_ids != expected_ids:
        raise SystemExit("responses must cover request candidate IDs exactly once in request order")
    validated = []
    for response in responses:
        required = {"candidateId", "sourceId", "targetId", "decision", "confidence", "reasonCodes", "evidenceRefs"}
        if not isinstance(response, dict) or set(response) != required:
            raise SystemExit("response has malformed or extra keys")
        cid = response.get("candidateId")
        request = by_id.get(cid)
        if request is None or response.get("decision") not in ALLOWED_DECISIONS:
            raise SystemExit("foreign candidate ID or invalid decision")
        confidence = response.get("confidence")
        if isinstance(confidence, bool) or not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            raise SystemExit("invalid confidence")
        if response.get("sourceId") != request["sourceId"] or response.get("targetId") != request["targetId"]:
            raise SystemExit("source/target ID mismatch")
        if not set(response.get("evidenceRefs", [])) <= set(request["evidenceRefs"]):
            raise SystemExit("unsupported evidence reference")
        validate_reason_codes(response, request)
        validated.append(response)
    args.output.write_text(json.dumps({"status": "validated", "responses": validated, "raw_response_sha256": sha256_bytes(raw.encode())}, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": "validated", "count": len(validated), "output": str(args.output)}))


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--requests", type=Path, required=True)
    p.add_argument("--curated-dir", type=Path, required=True)
    p.add_argument("--policy-version", required=True)
    p.add_argument("--cache-version", required=True)
    p.set_defaults(func=prepare)
    v = sub.add_parser("validate-events")
    v.add_argument("--requests", type=Path, required=True)
    v.add_argument("--events", type=Path, required=True)
    v.add_argument("--output", type=Path, required=True)
    v.set_defaults(func=validate_events)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
