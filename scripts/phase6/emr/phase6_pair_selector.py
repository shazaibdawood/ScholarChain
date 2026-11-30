"""Bounded post-Phase4 selector for one real Phase6 query pair.

This is an operational input selector, not an implementation of Phase6's
connected-components or graph algorithms. To stay faithful when Phase6's
bounded component iteration has not converged, it admits only singleton
researcher/work components: IDs that have no accepted resolution edge.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Iterable, Mapping


POLICY = {
    "schema": "scholarchain.phase6-pair-selection-policy.v1",
    "algorithm": "lexicographically-smallest-actual-singleton-coauthor-edge",
    "resolution": "exclude-every-accepted-researcher-or-work-endpoint; do-not-reimplement-connected-components",
    "membership": "require-both-actual-author-paper-memberships-on-same-actual-work",
    "year": "use-minimum-nonnull-actual-work-year-when-present-else-pair-candidate-year",
    "window": "exact-label-and-inclusive-bounds-from-approved-config-template",
    "empty": "refuse; never emit-empty-selectedQueries-as-success",
    "inputCaps": {
        "authorPaperRows": 1_000_000,
        "workRows": 1_000_000,
        "pairCandidateRows": 500_000,
        "resolutionJsonBytes": 16 * 1024 * 1024,
        "resolutionDecisionRows": 1_000_000,
        "singleRetainedIdentifierBytes": 4096,
        "retainedIdentifierBytes": 64 * 1024 * 1024,
        "templateJsonBytes": 1024 * 1024,
    },
}
MAX_TEMPLATE_BYTES = 1024 * 1024
MAX_AUTHOR_PAPER_ROWS = 1_000_000
MAX_WORK_ROWS = 1_000_000
MAX_PAIR_CANDIDATE_ROWS = 500_000
MAX_RESOLUTION_BYTES = 16 * 1024 * 1024
MAX_RESOLUTION_DECISION_ROWS = 1_000_000
MAX_SINGLE_RETAINED_ID_BYTES = 4096
MAX_RETAINED_ID_BYTES = 64 * 1024 * 1024


def canonical_json_bytes(value: Any) -> bytes:
    """Canonical ASCII JSON used for the derived runtime documents."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")


def sha256_hex(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def policy_sha256() -> str:
    return sha256_hex(canonical_json_bytes(POLICY))


def _required_sha(value: Any, name: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name} must be a lowercase SHA-256 hex digest")
    return value


def _nonempty(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ValueError(f"{name} must be a nonempty, trimmed string")
    if any(ord(char) < 32 for char in value):
        raise ValueError(f"{name} contains a control character")
    if len(value.encode("utf-8")) > MAX_SINGLE_RETAINED_ID_BYTES:
        raise ValueError(f"{name} exceeds the {MAX_SINGLE_RETAINED_ID_BYTES}-byte text limit")
    return value


class _RetainedTextBudget:
    def __init__(self) -> None:
        self.bytes = 0

    def add(self, value: str, name: str) -> None:
        byte_count = len(value.encode("utf-8"))
        if byte_count > MAX_SINGLE_RETAINED_ID_BYTES:
            raise ValueError(f"{name} exceeds the {MAX_SINGLE_RETAINED_ID_BYTES}-byte identifier limit")
        if self.bytes + byte_count > MAX_RETAINED_ID_BYTES:
            raise ValueError(f"retained identifiers exceed the {MAX_RETAINED_ID_BYTES}-byte total limit")
        self.bytes += byte_count


def _bounded_rows(records: Iterable[Mapping[str, Any]], limit: int, name: str):
    """Consume a lazy iterator through the limit and at most one overflow row."""
    iterator = iter(records)
    for index in range(limit):
        try:
            yield index, next(iterator)
        except StopIteration:
            return
    try:
        next(iterator)
    except StopIteration:
        return
    raise ValueError(f"{name} exceeds its {limit}-row limit (stopped after the first excess row)")


def _year(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer year")
    return value


def _parse_object(
    raw: str, name: str, max_bytes: int = MAX_TEMPLATE_BYTES
) -> dict[str, Any]:
    if not isinstance(raw, str):
        raise ValueError(f"{name} must be raw UTF-8 JSON text")

    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"{name} contains duplicate JSON key {key!r}")
            result[key] = value
        return result

    def reject_constant(value: str) -> Any:
        raise ValueError(f"{name} contains invalid JSON constant {value}")

    try:
        encoded = raw.encode("utf-8", errors="strict")
        if len(encoded) > max_bytes:
            raise ValueError(f"{name} exceeds its {max_bytes}-byte limit")
        parsed = json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_constant)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise ValueError(f"{name} is not valid JSON") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"{name} must contain a JSON object")
    return parsed


def _accepted_resolution_endpoints(
    resolution: Mapping[str, Any], retained: _RetainedTextBudget
) -> tuple[set[str], set[str]]:
    accepted = resolution.get("accepted")
    if not isinstance(accepted, list):
        raise ValueError("resolution_json.accepted must be an array")
    researcher_endpoints: set[str] = set()
    work_endpoints: set[str] = set()
    total_decisions = 0
    for name in ("accepted", "rejected", "unresolved", "conflicts"):
        decisions = resolution.get(name, [])
        if not isinstance(decisions, list):
            raise ValueError(f"resolution_json.{name} must be an array")
        total_decisions += len(decisions)
    if total_decisions > MAX_RESOLUTION_DECISION_ROWS:
        raise ValueError(
            f"resolution JSON exceeds the {MAX_RESOLUTION_DECISION_ROWS}-decision limit"
        )
    for index, decision in enumerate(accepted):
        if not isinstance(decision, dict):
            raise ValueError(f"accepted[{index}] must be an object")
        source = _nonempty(decision.get("sourceId"), f"accepted[{index}].sourceId")
        target = _nonempty(decision.get("targetId"), f"accepted[{index}].targetId")
        is_work = source.startswith("work:") or target.startswith("work:")
        if is_work:
            for endpoint in (source, target):
                if endpoint not in work_endpoints:
                    retained.add(endpoint, f"accepted[{index}] endpoint")
                    work_endpoints.add(endpoint)
        elif (source.startswith("mention:") or source.startswith("researcher:")) and (
            target.startswith("mention:") or target.startswith("researcher:")
        ):
            for endpoint in (source, target):
                if endpoint not in researcher_endpoints:
                    retained.add(endpoint, f"accepted[{index}] endpoint")
                    researcher_endpoints.add(endpoint)
    return researcher_endpoints, work_endpoints


def _templates_and_window(
    config_template_utf8: str,
    binding_template_utf8: str,
    config_template_ref: Mapping[str, Any],
    binding_template_ref: Mapping[str, Any],
    window_label: str,
) -> tuple[dict[str, Any], dict[str, Any], int, int, dict[str, Any], dict[str, Any]]:
    config = _parse_object(config_template_utf8, "config_template_utf8")
    binding = _parse_object(binding_template_utf8, "binding_template_utf8")
    if "selectedQueries" not in config or config["selectedQueries"] != []:
        raise ValueError("config template must contain an empty top-level selectedQueries array")
    windows = config.get("windows")
    if not isinstance(windows, list) or not windows:
        raise ValueError("config template must contain its approved nonempty windows array")
    matches = [entry for entry in windows if isinstance(entry, dict) and entry.get("label") == window_label]
    if len(matches) != 1:
        raise ValueError("window_label must identify exactly one configured window")
    start = _year(matches[0].get("startYear"), "window.startYear")
    end = _year(matches[0].get("endYear"), "window.endYear")
    if start > end:
        raise ValueError("configured window has startYear greater than endYear")
    config_template_sha = sha256_hex(config_template_utf8.encode("utf-8"))
    binding_template_sha = sha256_hex(binding_template_utf8.encode("utf-8"))
    config_ref = _validate_template_ref(
        config_template_ref, config_template_utf8, config_template_sha, "config_template_ref"
    )
    binding_ref = _validate_template_ref(
        binding_template_ref, binding_template_utf8, binding_template_sha, "binding_template_ref"
    )
    if binding.get("configSha256") != config_template_sha:
        raise ValueError("binding template configSha256 must pin the exact config template bytes")
    if binding.get("runId") != config.get("runId"):
        raise ValueError("binding template runId must equal the immutable config runId")
    return config, binding, start, end, config_ref, binding_ref


def _validate_template_ref(
    reference: Mapping[str, Any], raw: str, actual_sha: str, name: str
) -> dict[str, Any]:
    if not isinstance(reference, Mapping):
        raise ValueError(f"{name} must be an immutable published reference")
    uri = _nonempty(reference.get("uri"), f"{name}.uri")
    version_id = _nonempty(reference.get("versionId"), f"{name}.versionId")
    ref_sha = _required_sha(reference.get("sha256"), f"{name}.sha256")
    byte_count = reference.get("bytes")
    if isinstance(byte_count, bool) or not isinstance(byte_count, int):
        raise ValueError(f"{name}.bytes must be an integer")
    raw_bytes = raw.encode("utf-8")
    if not uri.startswith("s3://") or ref_sha != actual_sha or byte_count != len(raw_bytes):
        raise ValueError(f"{name} must exactly bind the supplied template bytes to an S3 object version")
    return {
        "uri": uri,
        "versionId": version_id,
        "sha256": actual_sha,
        "bytes": len(raw_bytes),
        "rawUtf8": raw,
    }


def _validate_provenance(
    provenance: Mapping[str, Any]
) -> dict[str, str]:
    required = (
        "phase4RunId",
        "phase4OutputManifestSha256",
        "graphRelationInventorySha256",
        "resolutionSha256",
    )
    result: dict[str, str] = {}
    for name in required:
        value = provenance.get(name)
        if name.endswith("Sha256"):
            result[name] = _required_sha(value, f"phase4_provenance.{name}")
        else:
            result[name] = _nonempty(value, f"phase4_provenance.{name}")
    return result


def _row_provenance_run(row: Mapping[str, Any], name: str, expected_run_id: str) -> str:
    provenance = row.get("provenance")
    if not isinstance(provenance, Mapping):
        raise ValueError(f"{name}.provenance must be an object")
    source_run_id = _nonempty(provenance.get("runId"), f"{name}.provenance.runId")
    if source_run_id != expected_run_id:
        raise ValueError(f"{name}.provenance.runId does not match the bound Phase4 run")
    return _nonempty(provenance.get("sourceRecordId"), f"{name}.provenance.sourceRecordId")


def derive_phase6_inputs(
    config_template_utf8: str,
    binding_template_utf8: str,
    *,
    expected_policy_sha256: str,
    config_template_ref: Mapping[str, Any],
    binding_template_ref: Mapping[str, Any],
    authority_context: Mapping[str, Any],
    phase4_provenance: Mapping[str, Any],
    author_papers: Iterable[Mapping[str, Any]],
    work_rows: Iterable[Mapping[str, Any]],
    pair_candidates: Iterable[Mapping[str, Any]],
    resolution_json_utf8: str,
    window_label: str,
) -> dict[str, Any]:
    """Derive the one query pair from actual Phase4 JSONL-shaped records.

    Rows use Phase4's actual camelCase fields: author-paper ``mentionId`` and
    ``workId``; work ``workId``; pair-candidate ``mentionA``, ``mentionB``,
    ``workId`` and ``year``. Both pair endpoints must be actual authors of the
    same actual work. Accepted identity links cause conservative refusal for
    those endpoints, avoiding a second implementation of Phase6's bounded CC.
    """
    expected_policy_sha256 = _required_sha(expected_policy_sha256, "expected_policy_sha256")
    actual_policy_sha = policy_sha256()
    if expected_policy_sha256 != actual_policy_sha:
        raise ValueError("expected_policy_sha256 does not match the module-owned policy")

    config, binding, window_start, window_end, template_config, template_binding = (
        _templates_and_window(
            config_template_utf8,
            binding_template_utf8,
            config_template_ref,
            binding_template_ref,
            window_label,
        )
    )
    run_id = _nonempty(config.get("runId"), "config_template.runId")
    provenance = _validate_provenance(phase4_provenance)

    if not isinstance(authority_context, Mapping) or not authority_context:
        raise ValueError("authority_context must be a nonempty mapping")
    authority = dict(authority_context)
    for key in ("host", "app", "runId", "clusterId", "planSha256", "operation"):
        if key not in authority:
            raise ValueError(f"authority_context.{key} is required")
    _required_sha(authority["planSha256"], "authority_context.planSha256")
    if authority["runId"] != run_id:
        raise ValueError("authority_context.runId must equal the immutable config runId")
    for key in ("host", "app", "runId", "clusterId", "operation"):
        _nonempty(authority[key], f"authority_context.{key}")

    if not isinstance(resolution_json_utf8, str):
        raise ValueError("resolution_json_utf8 must be the actual raw UTF-8 resolution JSON")
    if len(resolution_json_utf8) > MAX_RESOLUTION_BYTES:
        raise ValueError(f"resolution JSON exceeds its {MAX_RESOLUTION_BYTES}-byte limit")
    try:
        resolution_raw = resolution_json_utf8.encode("utf-8", errors="strict")
    except UnicodeError as exc:
        raise ValueError("resolution_json_utf8 contains invalid Unicode text") from exc
    if len(resolution_raw) > MAX_RESOLUTION_BYTES:
        raise ValueError(f"resolution JSON exceeds its {MAX_RESOLUTION_BYTES}-byte limit")
    if sha256_hex(resolution_raw) != provenance["resolutionSha256"]:
        raise ValueError("resolution JSON raw SHA-256 does not match phase4_provenance.resolutionSha256")
    resolution_json = _parse_object(
        resolution_json_utf8, "resolution_json_utf8", max_bytes=MAX_RESOLUTION_BYTES
    )

    retained = _RetainedTextBudget()
    researcher_link_endpoints, work_link_endpoints = _accepted_resolution_endpoints(
        resolution_json, retained
    )

    author_membership: dict[tuple[str, str], set[str]] = {}
    for index, row in _bounded_rows(author_papers, MAX_AUTHOR_PAPER_ROWS, "author_papers"):
        row_name = f"author_papers[{index}]"
        mention = _nonempty(row.get("mentionId"), f"{row_name}.mentionId")
        work = _nonempty(row.get("workId"), f"{row_name}.workId")
        source_record_id = _row_provenance_run(row, row_name, provenance["phase4RunId"])
        key = (mention, work)
        membership_sources = author_membership.get(key)
        if membership_sources is None:
            retained.add(mention, f"{row_name}.mentionId")
            retained.add(work, f"{row_name}.workId")
            membership_sources = set()
            author_membership[key] = membership_sources
        if source_record_id not in membership_sources:
            retained.add(source_record_id, f"{row_name}.provenance.sourceRecordId")
            membership_sources.add(source_record_id)

    year_by_work: dict[str, int | None] = {}
    for index, row in _bounded_rows(work_rows, MAX_WORK_ROWS, "work_rows"):
        row_name = f"work_rows[{index}]"
        work = _nonempty(row.get("workId"), f"{row_name}.workId")
        _row_provenance_run(row, row_name, provenance["phase4RunId"])
        if work not in year_by_work:
            retained.add(work, f"{row_name}.workId")
            year_by_work[work] = None
        if "year" in row and row["year"] is not None:
            year = _year(row["year"], f"{row_name}.year")
            current = year_by_work[work]
            year_by_work[work] = year if current is None else min(current, year)
    existing_works = set(year_by_work)

    best_key: tuple[str, str, str, int] | None = None
    selected: dict[str, Any] | None = None
    for index, row in _bounded_rows(pair_candidates, MAX_PAIR_CANDIDATE_ROWS, "pair_candidates"):
        mention_a = _nonempty(row.get("mentionA"), f"pair_candidates[{index}].mentionA")
        mention_b = _nonempty(row.get("mentionB"), f"pair_candidates[{index}].mentionB")
        work = _nonempty(row.get("workId"), f"pair_candidates[{index}].workId")
        source_record_id = _row_provenance_run(
            row, f"pair_candidates[{index}]", provenance["phase4RunId"]
        )
        if mention_a == mention_b or work not in existing_works:
            continue
        if mention_a in researcher_link_endpoints or mention_b in researcher_link_endpoints:
            continue
        if work in work_link_endpoints:
            continue
        if (mention_a, work) not in author_membership or (mention_b, work) not in author_membership:
            continue
        pair_year = row.get("year")
        if pair_year is not None:
            pair_year = _year(pair_year, f"pair_candidates[{index}].year")
        actual_year = year_by_work[work] if year_by_work[work] is not None else pair_year
        if actual_year is None or not window_start <= actual_year <= window_end:
            continue

        canonical_a = "researcher:scholarchain:phase6:" + sha256_hex(mention_a.encode("utf-8"))
        canonical_b = "researcher:scholarchain:phase6:" + sha256_hex(mention_b.encode("utf-8"))
        researcher_a, researcher_b = sorted((canonical_a, canonical_b))
        canonical_work = "work:scholarchain:phase6:" + sha256_hex(work.encode("utf-8"))
        selection_key = (researcher_a, researcher_b, canonical_work, actual_year)
        candidate = {
            "source": researcher_a,
            "target": researcher_b,
            "workId": canonical_work,
            "year": actual_year,
            "windowLabel": window_label,
            "windowStart": window_start,
            "windowEnd": window_end,
            "nativeMentionA": mention_a,
            "nativeMentionB": mention_b,
            "nativeWorkId": work,
            "pairCandidateSourceRecordId": source_record_id,
            "authorPaperSourceRecordIds": [
                min(author_membership[(mention_a, work)]),
                min(author_membership[(mention_b, work)]),
            ],
        }
        if best_key is None or selection_key < best_key:
            best_key = selection_key
            selected = candidate

    if selected is None:
        raise ValueError("no eligible actual singleton coauthor pair in the configured window")
    for value in (
        selected["source"],
        selected["target"],
        selected["workId"],
        selected["nativeMentionA"],
        selected["nativeMentionB"],
        selected["nativeWorkId"],
        selected["pairCandidateSourceRecordId"],
        *selected["authorPaperSourceRecordIds"],
    ):
        retained.add(value, "selectedPair identifier")

    actual_config = copy.deepcopy(config)
    actual_config["selectedQueries"] = [{"source": selected["source"], "target": selected["target"]}]
    actual_config_bytes = canonical_json_bytes(actual_config)
    actual_config_sha = sha256_hex(actual_config_bytes)

    actual_binding = copy.deepcopy(binding)
    actual_binding["configSha256"] = actual_config_sha
    actual_binding_bytes = canonical_json_bytes(actual_binding)
    actual_binding_sha = sha256_hex(actual_binding_bytes)

    module_sha = sha256_hex(Path(__file__).read_bytes())
    return {
        "schema": "scholarchain.phase6-derived-inputs.v1",
        "authority": authority,
        "templateConfig": template_config,
        "templateExecutionBinding": template_binding,
        "selectorSourceSha256": module_sha,
        "selectionPolicySha256": actual_policy_sha,
        "selectedPair": selected,
        "phase4Outputs": provenance,
        "actualConfig": {
            "sha256": actual_config_sha,
            "bytes": len(actual_config_bytes),
            "rawUtf8": actual_config_bytes.decode("utf-8"),
        },
        "actualExecutionBinding": {
            "sha256": actual_binding_sha,
            "bytes": len(actual_binding_bytes),
            "rawUtf8": actual_binding_bytes.decode("utf-8"),
        },
        "jsonPathDiff": {
            "config": ["/selectedQueries"],
            "executionBinding": ["/configSha256"],
        },
    }
