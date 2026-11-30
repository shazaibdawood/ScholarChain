"""Independent verifier for an observed Phase 6 output package.

This verifier never creates or repairs output.  It requires a real manifest and
relation files supplied by the caller.  JSON/JSONL relation exports are
supported with the standard library; Parquet-only packages fail closed with a
clear message until an external inspector is supplied.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from pathlib import Path


REQUIRED_RELATIONS = {
    "nodes",
    "researchers",
    "works",
    "work-observations",
    "work-year-conflicts",
    "authorship-observations",
    "resolution-decisions",
    "source-validation",
    "source-integrity-violations",
    "edges",
    "metrics",
    "paths",
    "load-manifests",
}

SEMANTIC_CHECKS = {
    "duplicateCanonicalNodes",
    "invalidResearcherIds",
    "missingNativeWorkId",
    "missingResolutionFields",
    "invalidConfidence",
    "nonCanonicalEdges",
    "duplicateEdges",
    "unclassifiedIntegrityViolations",
    "orphanAuthorshipReferences",
    "orphanPairReferences",
    "missingWindowMetrics",
}
SEMANTIC_CHECK_ALIASES = {
    "duplicateCanonicalNodes": (("duplicateCanonicalNodes",),),
    "invalidResearcherIds": (("invalidResearcherIds",),),
    "missingNativeWorkId": (("missingNativeWorkId",), ("missingAuthorshipNativeWorkId", "missingWorkObservationNativeWorkId")),
    "missingResolutionFields": (("missingResolutionFields",), ("resolutionDecisionSchemaOrConfidence",)),
    "invalidConfidence": (("invalidConfidence",), ("resolutionDecisionSchemaOrConfidence",)),
    "nonCanonicalEdges": (("nonCanonicalEdges",), ("nonCanonicalOrSelfEdges",)),
    "duplicateEdges": (("duplicateEdges",), ("duplicateEdgesPerWindow",)),
    "unclassifiedIntegrityViolations": (("unclassifiedIntegrityViolations",), ("unclassifiedIntegrityRows",)),
    "orphanAuthorshipReferences": (("orphanAuthorshipReferences",), ("orphanAuthorshipWorkReferences",)),
    "orphanPairReferences": (("orphanPairReferences",), ("orphanPairResearcherReferences",)),
    "missingWindowMetrics": (("missingWindowMetrics",), ("missingResearcherWindowMetricCoverage",)),
}
MAX_COUNT = (1 << 63) - 1


class VerificationError(AssertionError):
    pass


def fail(message: str) -> None:
    raise VerificationError(message)


def parse_count(value: object, label: str) -> int:
    """Parse a canonical nonnegative signed-64-bit count without float coercion."""
    if isinstance(value, bool):
        fail(f"{label} is not a canonical nonnegative integer")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]*)", value):
        result = int(value)
    else:
        fail(f"{label} is not a canonical nonnegative integer")
    if result < 0 or result > MAX_COUNT:
        fail(f"{label} is outside signed 64-bit nonnegative range")
    return result


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        fail(f"cannot decode JSON {path}: {exc}")


def read_relation(path: Path, allow_parquet: bool = False) -> tuple[list[dict], list[str]]:
    """Read an observed JSON relation; reject Parquet-only input explicitly."""
    json_files = sorted(path.glob("*.json")) + sorted(path.glob("*.jsonl"))
    if not json_files:
        parquet = list(path.rglob("*.parquet"))
        if parquet:
            if allow_parquet:
                return [], []
            fail(f"relation {path.name} is Parquet-only; provide an independent JSON export or inspector")
        fail(f"relation directory has no JSON/JSONL or Parquet parts: {path}")
    rows: list[dict] = []
    for file in json_files:
        if file.suffix == ".jsonl":
            for line_no, line in enumerate(file.read_text(encoding="utf-8").splitlines(), 1):
                if line.strip():
                    value = json.loads(line)
                    if not isinstance(value, dict):
                        fail(f"{file}:{line_no} is not an object")
                    rows.append(value)
        else:
            value = read_json(file)
            if isinstance(value, list):
                rows.extend(value)
            elif isinstance(value, dict):
                rows.append(value)
            else:
                fail(f"relation file is not an object/list: {file}")
    columns = sorted({key for row in rows for key in row})
    return rows, columns


def require_fields(rows: list[dict], fields: set[str], relation: str) -> None:
    if not rows:
        return
    missing = fields - set().union(*(row.keys() for row in rows))
    if missing:
        fail(f"{relation} missing required fields: {sorted(missing)}")


def valid_researcher(value: object) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"researcher:[a-z][a-z0-9_-]{1,31}:.+", value))


def verify_manifest(manifest: dict, output_root: Path) -> dict[str, dict]:
    entries = manifest.get("relations") or manifest.get("rows")
    if not isinstance(entries, list):
        fail("manifest has no relations/rows array")
    by_relation: dict[str, dict] = {}
    for entry in entries:
        relation = entry.get("relation")
        if not isinstance(relation, str) or not relation:
            fail("manifest entry has no relation name")
        if relation in by_relation:
            fail(f"duplicate manifest relation: {relation}")
        parse_count(entry.get("row_count", entry.get("count")), f"manifest row count/{relation}")
        schema = entry.get("schema_json", entry.get("schema"))
        if isinstance(schema, str):
            try:
                json.loads(schema)
            except json.JSONDecodeError as exc:
                fail(f"invalid schema JSON for {relation}: {exc}")
        elif not isinstance(schema, (dict, list)):
            fail(f"manifest relation has no schema: {relation}")
        location = entry.get("source_location", entry.get("location", str(output_root / relation)))
        location_path = Path(location)
        if not location_path.is_absolute():
            location_path = output_root / location_path
        if not location_path.exists():
            fail(f"manifest location does not exist for {relation}: {location_path}")
        by_relation[relation] = {**entry, "_location": location_path}
    missing = REQUIRED_RELATIONS - set(by_relation)
    if missing:
        fail(f"manifest missing required relations: {sorted(missing)}")
    return by_relation


def schema_signature(schema: object) -> tuple:
    """Normalize Spark StructType JSON by names/types, ignoring order and reader nullability relaxation."""
    if isinstance(schema, str):
        try:
            schema = json.loads(schema)
        except json.JSONDecodeError as exc:
            fail(f"invalid schema JSON: {exc}")
    if not isinstance(schema, dict):
        fail("schema is not an object")
    if schema.get("type") != "struct" or not isinstance(schema.get("fields"), list):
        return (json.dumps(schema, sort_keys=True, separators=(",", ":")),)
    fields = []
    for field in schema["fields"]:
        if not isinstance(field, dict) or not isinstance(field.get("name"), str):
            fail("schema contains malformed field")
        field_type = field.get("type")
        fields.append((field["name"], json.dumps(field_type, sort_keys=True, separators=(",", ":"))))
    return tuple(sorted(fields))


def verify_relations(entries: dict[str, dict], allow_parquet: bool = False) -> dict[str, list[dict]]:
    relations: dict[str, list[dict]] = {}
    for name, entry in entries.items():
        rows, _ = read_relation(entry["_location"], allow_parquet=allow_parquet)
        if not rows and allow_parquet:
            relations[name] = []
            continue
        expected = parse_count(entry.get("row_count", entry.get("count")), f"manifest row count/{name}")
        if len(rows) != expected:
            fail(f"{name} observed {len(rows)} rows but manifest declares {expected}")
        relations[name] = rows
    return relations


def verify_inspector(report: dict, manifest: dict[str, dict]) -> None:
    if report.get("inspector") != "phase6-export-inspector-v1":
        fail("unexpected inspector report version")
    observed = report.get("relations")
    if not isinstance(observed, dict):
        fail("inspector report has no relations object")
    semantic = report.get("semanticChecks")
    if not isinstance(semantic, dict):
        fail("inspector report has no semanticChecks object")
    for name in sorted(SEMANTIC_CHECKS):
        candidate_group = next((group for group in SEMANTIC_CHECK_ALIASES[name] if all(candidate in semantic for candidate in group)), None)
        if candidate_group is None:
            fail(f"inspector report omitted semantic checks: {name}")
        for candidate in candidate_group:
            check = semantic[candidate]
            if check.get("observed") is not True:
                fail(f"semantic check was not observed: {candidate}")
            violations = parse_count(check.get("violations"), f"semantic violations/{candidate}")
            if violations != 0:
                fail(f"strict semantic invariant failed: {candidate}={violations}")
    for name, entry in manifest.items():
        if name not in observed:
            fail(f"inspector report omitted manifest relation: {name}")
        actual = parse_count(observed[name].get("actualCount"), f"inspector actual count/{name}")
        declared = parse_count(entry.get("row_count", entry.get("count")), f"manifest row count/{name}")
        if actual != declared:
            fail(f"inspector count mismatch for {name}: actual={actual}, manifest={declared}")
        schema = observed[name].get("schema")
        if not isinstance(schema, str):
            fail(f"inspector omitted schema for {name}")
        try:
            json.loads(schema)
        except json.JSONDecodeError as exc:
            fail(f"inspector schema is invalid for {name}: {exc}")
        manifest_schema = manifest[name].get("schema_json", manifest[name].get("schema"))
        if schema_signature(schema) != schema_signature(manifest_schema):
            fail(f"inspector schema disagrees with manifest for {name}")


def mapped(value: object, id_map: dict[str, str]) -> str:
    """Map actual canonical IDs to oracle symbols; id_map direction is actual -> oracle."""
    return id_map.get(str(value), str(value))


def window_of(row: dict) -> str:
    value = row.get("window_label")
    if value is None:
        value = row.get("window")
    if value is None:
        fail("bounded row has no window_label")
    return str(value)


def unique_rows(rows: list[dict], key_fn, label: str) -> dict:
    result = {}
    for row in rows:
        key = key_fn(row)
        if key in result:
            fail(f"duplicate bounded {label} key: {key}")
        result[key] = row
    return result


def verify_bounded_load_manifests(rows: dict[str, list[dict]], root_manifest: dict | list | None = None) -> None:
    """Check the bounded export's downstream destination rows against observed relations."""
    manifests = rows.get("load-manifests", [])
    if not manifests:
        fail("bounded oracle export has no load-manifests")
    require_fields(
        manifests,
        {"destination", "relation", "source_location", "row_count", "schema_json"},
        "load-manifests",
    )
    destinations = {row["destination"] for row in manifests}
    expected_destinations = {"neptune", "dynamodb", "s3", "s3vectors"}
    if destinations != expected_destinations:
        fail(f"load-manifests destinations disagree: {sorted(destinations)}")
    manifest_keys = unique_rows(manifests, lambda row: (row["destination"], row["relation"]), "load-manifests")
    # Empty optional dimensions are not emitted to a downstream destination in
    # the bounded fixture; every nonempty observed relation must be represented.
    observed_relations = {
        name
        for name, relation_rows in rows.items()
        if not name.startswith("_") and name != "load-manifests" and relation_rows
    }
    manifested_relations = {row["relation"] for row in manifests}
    if not observed_relations.issubset(manifested_relations):
        fail(f"load-manifests omitted emitted relations: {sorted(observed_relations - manifested_relations)}")
    for (_, relation), row in manifest_keys.items():
        if relation not in rows:
            fail(f"load-manifests names an unobserved relation: {relation}")
        row_count = parse_count(row["row_count"], f"load-manifest row count/{relation}")
        if row_count != len(rows[relation]):
            fail(f"load-manifests row count disagrees for {relation}")
        location = str(row["source_location"]).rstrip("/")
        if not location.endswith("/" + relation) and location != relation:
            fail(f"load-manifests source location disagrees for {relation}: {row['source_location']}")
        schema = row["schema_json"]
        if not isinstance(schema, str):
            fail(f"load-manifests schema_json is not a string for {relation}")
        try:
            parsed = json.loads(schema)
        except json.JSONDecodeError as exc:
            fail(f"load-manifests schema_json is invalid for {relation}: {exc}")
        if not isinstance(parsed, dict) or parsed.get("type") != "struct" or not isinstance(parsed.get("fields"), list):
            fail(f"load-manifests schema_json is not a StructType for {relation}")
        schema_fields = {field.get("name") for field in parsed["fields"] if isinstance(field, dict)}
        observed_fields = {key for observed in rows[relation] for key in observed}
        if not observed_fields.issubset(schema_fields):
            fail(f"load-manifests schema omits observed fields for {relation}: {sorted(observed_fields - schema_fields)}")
    if root_manifest is not None:
        root_by_relation = root_manifest_entries(root_manifest)
        for (_, relation), load_row in manifest_keys.items():
            root_row = root_by_relation.get(relation)
            if root_row is None:
                fail(f"root manifest omits load-manifest relation: {relation}")
            root_count = parse_count(root_row.get("count", root_row.get("row_count")), f"root manifest row count/{relation}")
            load_count = parse_count(load_row["row_count"], f"load-manifest row count/{relation}")
            if root_count != load_count:
                fail(f"root/load manifest row count disagrees for {relation}")
            root_location = root_row.get("location", root_row.get("source_location"))
            if not isinstance(root_location, str) or root_location.rstrip("/") != str(load_row["source_location"]).rstrip("/"):
                fail(f"root/load manifest location disagrees for {relation}")
            root_schema = root_row.get("schema", root_row.get("schema_json"))
            if schema_signature(root_schema) != schema_signature(load_row["schema_json"]):
                fail(f"root/load manifest schema disagrees for {relation}")


def root_manifest_entries(root_manifest: dict | list) -> dict[str, dict]:
    entries = root_manifest.get("relations") if isinstance(root_manifest, dict) else root_manifest
    if not isinstance(entries, list):
        fail("root manifest has no relations array for load-manifest reconciliation")
    root_by_relation = {}
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("relation"), str):
            fail("root manifest contains a malformed relation entry")
        relation = entry["relation"]
        if relation in root_by_relation:
            fail(f"root manifest has duplicate relation: {relation}")
        root_by_relation[relation] = entry
    return root_by_relation


def verify_load_manifest_metadata(payload: dict, root_manifest: dict | list) -> None:
    """Reconcile a bounded load-manifest metadata export without reading graph rows."""
    if not isinstance(payload, dict) or not isinstance(payload.get("load-manifests"), list):
        fail("--load-manifest-json must contain a load-manifests array")
    rows = payload["load-manifests"]
    if len(rows) > 1000:
        fail(f"load-manifest metadata exceeds safety cap: {len(rows)} > 1000")
    require_fields(rows, {"destination", "relation", "source_location", "row_count", "schema_json"}, "load-manifests")
    manifest_keys = unique_rows(rows, lambda row: (row["destination"], row["relation"]), "load-manifests")
    root_by_relation = root_manifest_entries(root_manifest)
    for (_, relation), load_row in manifest_keys.items():
        root_row = root_by_relation.get(relation)
        if root_row is None:
            fail(f"root manifest omits load-manifest relation: {relation}")
        root_count = parse_count(root_row.get("count", root_row.get("row_count")), f"root manifest row count/{relation}")
        load_count = parse_count(load_row["row_count"], f"load-manifest row count/{relation}")
        if root_count != load_count:
            fail(f"root/load manifest row count disagrees for {relation}")
        root_location = root_row.get("location", root_row.get("source_location"))
        if not isinstance(root_location, str) or root_location.rstrip("/") != str(load_row["source_location"]).rstrip("/"):
            fail(f"root/load manifest location disagrees for {relation}")
        root_schema = root_row.get("schema", root_row.get("schema_json"))
        if schema_signature(root_schema) != schema_signature(load_row["schema_json"]):
            fail(f"root/load manifest schema disagrees for {relation}")


def expected_edges_for_window(oracle: dict, window: str, work_years: dict[str, int]) -> dict[str, dict]:
    included = set(oracle["temporalWindows"][window]["includedWorks"])
    expected = {}
    for key, pair in oracle["pairEdges"].items():
        works = [work for work in pair["workIds"] if work in included]
        if works:
            if any(work not in work_years for work in works):
                fail(f"oracle fixture work years missing for {window}/{key}")
            expected[key] = {
                **pair,
                "jointPublicationCount": len(works),
                "firstCollaborationYear": min(work_years[work] for work in works),
                "lastCollaborationYear": max(work_years[work] for work in works),
            }
    return expected


def expected_components_for_window(oracle: dict, window: str) -> dict[str, int]:
    population = set(oracle["population"]["researchers"])
    included = set(oracle["temporalWindows"][window]["includedWorks"])
    edges = {key for key, pair in oracle["pairEdges"].items() if any(work in included for work in pair["workIds"])}
    parent = {node: node for node in population}

    def find(node: str) -> str:
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    for key in edges:
        left, right = key.split("|", 1)
        parent[find(left)] = find(right)
    sizes = {}
    for node in population:
        root = find(node)
        sizes[root] = sizes.get(root, 0) + 1
    return {"largestSize": max(sizes.values()), "singletonCount": sum(size == 1 for size in sizes.values()), "count": len(sizes), "populationCount": len(population)}


def read_fixture_work_years(root: Path) -> dict[str, int]:
    result = {}
    for path in sorted((root / "kind=work").glob("*.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            work_id = str(row.get("workId", ""))
            year = row.get("year")
            if work_id and isinstance(year, int):
                result[work_id.rsplit(":", 1)[-1]] = year
    if not result:
        fail(f"oracle fixture has no work-year records: {root}")
    return result


def value_from(row: dict, *names: str, required: bool = True):
    for name in names:
        if name in row:
            return row[name]
    if required:
        fail(f"bounded row is missing one of fields: {names}")
    return None


def same_number(actual: object, expected: object, label: str) -> None:
    if isinstance(expected, float) or isinstance(actual, float):
        if not isinstance(actual, (int, float)) or not math.isclose(float(actual), float(expected), rel_tol=1e-9, abs_tol=1e-9):
            fail(f"numeric mismatch for {label}: actual={actual!r}, expected={expected!r}")
    elif actual != expected:
        fail(f"value mismatch for {label}: actual={actual!r}, expected={expected!r}")


def _oracle_population(oracle: dict) -> set[str]:
    return set(oracle["population"]["researchers"])


def _window_rows(rows: list[dict], label: str) -> list[dict]:
    return [row for row in rows if window_of(row) == label]


def _derived_scope_rows(rows: list[dict], label: str, relation: str) -> list[dict]:
    """Select a derived relation by its declared single-window or temporal-pair scope."""
    if relation not in {"temporal-community-overlap", "temporal-component-overlap"}:
        return _window_rows(rows, label)
    selected = []
    for row in rows:
        previous = row.get("previous_window")
        current = row.get("current_window")
        if previous is None or current is None:
            if "window_label" in row:
                if str(row["window_label"]) == label:
                    selected.append(row)
                continue
            fail(f"{relation} row has no previous_window/current_window scope")
        if label in {str(previous), str(current)}:
            selected.append(row)
    return selected


def _community_partition(rows: list[dict], label: str, id_map: dict[str, str], relation: str) -> dict[str, str]:
    selected = _window_rows(rows, label)
    if not selected:
        fail(f"bounded {relation} omitted window {label}")
    partition = {}
    for row in selected:
        researcher = mapped(value_from(row, "researcher_id"), id_map)
        community = value_from(row, "community_id" if relation == "communities" else "component_id")
        if researcher in partition:
            fail(f"duplicate bounded {relation} researcher/window key: {label}/{researcher}")
        partition[researcher] = str(community)
    return partition


def _require_valid_community_exports(rows: dict[str, list[dict]], label: str) -> None:
    """Reject non-converged/invalid communities before validating derived relations."""
    communities = _window_rows(rows.get("communities", []), label)
    if not communities:
        fail(f"community validity metadata omitted window {label}")
    for row in communities:
        if row.get("converged") is not True:
            fail(f"community output is not converged for {label}")
        if "validity_status" not in row or str(row.get("validity_status")).lower() != "valid":
            fail(f"community output has non-validity status for {label}")
        if "valid" in row and row.get("valid") is not True:
            fail(f"community output is marked invalid for {label}")
        if "status" in row and str(row.get("status")).upper() != "VALID":
            fail(f"community output has non-VALID status for {label}")
        schedule_passes = row.get("schedule_passes")
        iterations = row.get("iterations")
        if isinstance(schedule_passes, bool) or not isinstance(schedule_passes, int) or schedule_passes < 0:
            fail(f"community output has invalid schedule_passes count for {label}")
        if isinstance(iterations, int) and not isinstance(iterations, bool) and schedule_passes > iterations:
            fail(f"community output schedule_passes exceeds iterations for {label}")
    for relation in ("community-edges", "participation", "semantic-summaries", "temporal-community-overlap", "temporal-component-overlap"):
        for row in _derived_scope_rows(rows.get(relation, []), label, relation):
            if "converged" in row and row.get("converged") is not True:
                fail(f"derived {relation} output is not converged for {label}")
            if "valid" in row and row.get("valid") is not True:
                fail(f"derived {relation} output is marked invalid for {label}")
            if "community_valid" in row and row.get("community_valid") is not True:
                fail(f"derived {relation} output is marked community-invalid for {label}")
            if "validity_status" in row and str(row.get("validity_status")).lower() != "valid":
                fail(f"derived {relation} output has non-validity status for {label}")


def _expected_team_ties(oracle: dict, window: str) -> dict[str, set[str]]:
    """Derive maximum-team ties from the oracle's work membership and window set."""
    included = set(oracle["temporalWindows"][window]["includedWorks"])
    expected = {}
    for researcher, metrics in oracle["metricsUnwindowed"].items():
        works = set(metrics.get("MWorkIds", ())) & included
        if works:
            expected[researcher] = works
    return expected


def _verify_maximum_team(rows: dict[str, list[dict]], oracle: dict, id_map: dict[str, str], work_id_map: dict[str, str], label_map: dict[str, str]) -> None:
    evidence_rows = rows.get("maximum-team-evidence", [])
    if not evidence_rows:
        fail("bounded oracle export has no maximum-team-evidence")
    for window in oracle["temporalWindows"]:
        observed_label = label_map.get(window, window)
        selected = _window_rows(evidence_rows, observed_label)
        actual = unique_rows(
            selected,
            lambda row: (mapped(value_from(row, "researcher_id"), id_map), mapped(value_from(row, "work_id"), work_id_map)),
            f"maximum-team-evidence/{window}",
        )
        expected_ties = _expected_team_ties(oracle, window)
        expected = {(researcher, work) for researcher, works in expected_ties.items() for work in works}
        if set(actual) != expected:
            fail(f"maximum-team-evidence tie set disagrees for {window}: actual={sorted(actual)}, expected={sorted(expected)}")
        expected_team_size = oracle["temporalWindows"][window]["metrics"]
        for (researcher, work), row in actual.items():
            coauthors = expected_team_size[researcher]["M"]
            same_number(value_from(row, "team_size"), coauthors + 1, f"maximum-team-evidence/{window}/{researcher}/{work}/team_size")
            same_number(value_from(row, "maximum_team_size"), coauthors + 1, f"maximum-team-evidence/{window}/{researcher}/{work}/maximum_team_size")


def _verify_coreness(rows: dict[str, list[dict]], oracle: dict, id_map: dict[str, str], label_map: dict[str, str]) -> None:
    observed = rows.get("coreness", [])
    if not observed:
        fail("bounded oracle export has no coreness")
    expected_by_window = {
        "inclusive2020to2023": {"r-a": 2, "r-b": 2, "r-c": 2, "r-d": 2, "r-f": 0},
        "inclusive2024to2025": {"r-a": 1, "r-b": 1, "r-c": 1, "r-d": 1, "r-f": 0},
    }
    for window, expected in expected_by_window.items():
        label = label_map.get(window, window)
        selected = _window_rows(observed, label)
        actual = unique_rows(selected, lambda row: mapped(value_from(row, "researcher_id"), id_map), f"coreness/{window}")
        if set(actual) != set(expected):
            fail(f"coreness researcher set disagrees for {window}")
        for researcher, expected_value in expected.items():
            same_number(value_from(actual[researcher], "coreness"), expected_value, f"coreness/{window}/{researcher}")


def _verify_communities_and_bridges(rows: dict[str, list[dict]], oracle: dict, id_map: dict[str, str], label_map: dict[str, str]) -> dict[str, dict[str, str]]:
    population = _oracle_population(oracle)
    communities = rows.get("communities", [])
    partitions = {}
    if not communities:
        fail("bounded oracle export has no communities")
    for window in oracle["temporalWindows"]:
        label = label_map.get(window, window)
        _require_valid_community_exports(rows, label)
        partition = _community_partition(communities, label, id_map, "communities")
        if set(partition) != population:
            fail(f"community population disagrees for {window}")
        sizes = {}
        for researcher, community in partition.items():
            sizes[community] = sizes.get(community, 0) + 1
        for row in _window_rows(communities, label):
            community = str(value_from(row, "community_id"))
            same_number(value_from(row, "community_size"), sizes[community], f"community size/{window}/{community}")
            if not isinstance(value_from(row, "converged"), bool):
                fail(f"community convergence flag is not boolean for {window}")
            iterations = value_from(row, "iterations")
            if not isinstance(iterations, int) or iterations < 0:
                fail(f"community iterations is invalid for {window}")
        converged = {row["converged"] for row in _window_rows(communities, label)}
        iterations = {row["iterations"] for row in _window_rows(communities, label)}
        if len(converged) != 1 or len(iterations) != 1:
            fail(f"community convergence metadata is inconsistent for {window}")
        partitions[label] = partition

    edges_by_window = {}
    for window in oracle["temporalWindows"]:
        label = label_map.get(window, window)
        edge_set = set()
        for row in _window_rows(rows.get("edges", []), label):
            left = mapped(value_from(row, "researcher_a"), id_map)
            right = mapped(value_from(row, "researcher_b"), id_map)
            edge_set.add(tuple(sorted((left, right))))
        edges_by_window[label] = edge_set

        actual_participation = unique_rows(
            _window_rows(rows.get("participation", []), label),
            lambda row: mapped(value_from(row, "researcher_id"), id_map),
            f"participation/{window}",
        )
        if set(actual_participation) != population:
            fail(f"participation population disagrees for {window}")
        partition = partitions[label]
        for researcher in sorted(population):
            neighbors = set()
            for left, right in edge_set:
                if researcher == left:
                    neighbors.add(right)
                elif researcher == right:
                    neighbors.add(left)
            neighbor_communities = {partition[neighbor] for neighbor in neighbors}
            own = partition[researcher]
            cross = {neighbor for neighbor in neighbors if partition[neighbor] != own}
            degree = len(neighbors)
            expected_pc = 0.0 if degree == 0 else 1.0 - sum((sum(partition[n] == community for n in neighbors) / degree) ** 2 for community in neighbor_communities)
            row = actual_participation[researcher]
            same_number(value_from(row, "degree"), degree, f"participation/{window}/{researcher}/degree")
            same_number(value_from(row, "participation_coefficient"), expected_pc, f"participation/{window}/{researcher}/coefficient")
            same_number(value_from(row, "distinct_neighbor_communities"), len(neighbor_communities), f"participation/{window}/{researcher}/distinct communities")
            same_number(value_from(row, "cross_community_degree"), len(cross), f"participation/{window}/{researcher}/cross degree")

        actual_community_edges = unique_rows(
            _window_rows(rows.get("community-edges", []), label),
            lambda row: tuple(sorted((mapped(value_from(row, "researcher_a"), id_map), mapped(value_from(row, "researcher_b"), id_map)))),
            f"community-edges/{window}",
        )
        expected_community_edges = {edge for edge in edge_set if partition[edge[0]] != partition[edge[1]]}
        if set(actual_community_edges) != expected_community_edges:
            fail(f"community bridge edge set disagrees for {window}")
        for edge, row in actual_community_edges.items():
            actual_left = mapped(value_from(row, "researcher_a"), id_map)
            actual_right = mapped(value_from(row, "researcher_b"), id_map)
            actual_labels = (str(value_from(row, "community_a")), str(value_from(row, "community_b")))
            expected_labels = (partition[actual_left], partition[actual_right])
            if actual_labels != expected_labels:
                fail(f"community bridge labels disagree for {window}/{edge}")
    return partitions


def _expected_overlap(partition_previous: dict[str, str], partition_current: dict[str, str]) -> dict[tuple[str, str], dict[str, int | float]]:
    result = {}
    for previous_community in set(partition_previous.values()):
        previous_members = {r for r, c in partition_previous.items() if c == previous_community}
        for current_community in set(partition_current.values()):
            current_members = {r for r, c in partition_current.items() if c == current_community}
            intersection = len(previous_members & current_members)
            if intersection:
                union = len(previous_members | current_members)
                result[(previous_community, current_community)] = {
                    "intersection_count": intersection,
                    "previous_size": len(previous_members),
                    "current_size": len(current_members),
                    "union_size": union,
                    "membership_jaccard": intersection / union,
                }
    return result


def _verify_temporal_overlaps(rows: dict[str, list[dict]], oracle: dict, partitions: dict[str, dict[str, str]], label_map: dict[str, str], relation: str, component_partitions: dict[str, dict[str, str]] | None = None) -> None:
    if relation == "temporal-community-overlap":
        partition_map = partitions
    else:
        partition_map = component_partitions
    if not partition_map:
        fail(f"bounded oracle export has no partitions for {relation}")
    observed = rows.get(relation, [])
    if not observed:
        fail(f"bounded oracle export has no {relation}")
    for previous_window, current_window in zip(oracle["temporalWindows"], list(oracle["temporalWindows"])[1:]):
        previous_label = label_map.get(previous_window, previous_window)
        current_label = label_map.get(current_window, current_window)
        expected = _expected_overlap(partition_map[previous_label], partition_map[current_label])
        actual = unique_rows(
            [row for row in observed if row.get("previous_window") == previous_label and row.get("current_window") == current_label],
            lambda row: (str(value_from(row, "previous_community_id")), str(value_from(row, "current_community_id"))),
            relation,
        )
        if set(actual) != set(expected):
            fail(f"{relation} membership pair set disagrees")
        for key, expected_values in expected.items():
            row = actual[key]
            for field, expected_value in expected_values.items():
                same_number(value_from(row, field), expected_value, f"{relation}/{key}/{field}")


def _verify_temporal_deltas(rows: dict[str, list[dict]], oracle: dict, id_map: dict[str, str], label_map: dict[str, str]) -> None:
    observed = rows.get("temporal-metric-deltas", [])
    if not observed:
        fail("bounded oracle export has no temporal-metric-deltas")
    metric_rows = rows.get("temporal-metrics", rows.get("metrics", []))
    participation = rows.get("participation", [])
    pairs = list(zip(oracle["temporalWindows"], list(oracle["temporalWindows"])[1:]))
    for previous_window, current_window in pairs:
        previous_label = label_map.get(previous_window, previous_window)
        current_label = label_map.get(current_window, current_window)
        actual = unique_rows(
            [row for row in observed if row.get("previous_window") == previous_label and row.get("current_window") == current_label],
            lambda row: mapped(value_from(row, "researcher_id"), id_map),
            f"temporal-metric-deltas/{previous_window}/{current_window}",
        )
        if set(actual) != _oracle_population(oracle):
            fail("temporal-metric-deltas researcher set disagrees")
        metric_by_window = {}
        for label in (previous_label, current_label):
            metric_by_window[label] = unique_rows(_window_rows(metric_rows, label), lambda row: mapped(value_from(row, "researcher_id"), id_map), f"metrics-for-deltas/{label}")
        participation_by_window = {}
        for label in (previous_label, current_label):
            participation_by_window[label] = unique_rows(_window_rows(participation, label), lambda row: mapped(value_from(row, "researcher_id"), id_map), f"participation-for-deltas/{label}")
        fields = ("P_r", "C_r", "T_r", "A_r", "M_r", "W_r", "participation_coefficient", "cross_community_degree", "distinct_neighbor_communities", "maximum_team_size")
        for researcher in sorted(_oracle_population(oracle)):
            row = actual[researcher]
            for field in fields:
                source = metric_by_window if field in {"P_r", "C_r", "T_r", "A_r", "M_r", "W_r", "maximum_team_size"} else participation_by_window
                previous_value = value_from(source[previous_label][researcher], field, required=False)
                current_value = value_from(source[current_label][researcher], field, required=False)
                if previous_value is None:
                    previous_value = 0.0 if field.endswith("coefficient") else 0
                if current_value is None:
                    current_value = 0.0 if field.endswith("coefficient") else 0
                same_number(value_from(row, f"previous_{field}"), previous_value, f"temporal delta previous/{researcher}/{field}")
                same_number(value_from(row, f"current_{field}"), current_value, f"temporal delta current/{researcher}/{field}")
                same_number(value_from(row, f"delta_{field}"), current_value - previous_value, f"temporal delta delta/{researcher}/{field}")


def verify_bounded_oracle(
    rows: dict[str, list[dict]],
    oracle: dict,
    id_map: dict[str, str],
    work_years: dict[str, int],
    work_id_map: dict[str, str] | None = None,
    root_manifest: dict | list | None = None,
) -> None:
    """Compare bounded synthetic rows numerically; never collect a full graph."""
    verify_bounded_load_manifests(rows, root_manifest)
    required_sections = {"edges", "components", "paths"}
    missing_sections = required_sections - set(rows)
    if missing_sections:
        fail(f"bounded oracle export missing required sections: {sorted(missing_sections)}")
    label_map = rows.get("_windowLabelMap", {})
    work_id_map = work_id_map or {}
    expected_windows = set(oracle["temporalWindows"])
    metric_rows = rows.get("temporal-metrics", rows.get("metrics", []))
    actual_windows = {window_of(row) for name in ("edges", "components", "paths") for row in rows[name]}
    actual_windows.update(window_of(row) for row in metric_rows)
    if actual_windows != {label_map.get(window, window) for window in expected_windows}:
        fail("bounded output window set disagrees with explicit oracle window map")

    metrics = rows.get("temporal-metrics", rows.get("metrics", []))
    if not metrics:
        fail("bounded oracle export has no temporal metrics")
    for window, expected_window in oracle["temporalWindows"].items():
        observed_label = label_map.get(window, window)
        selected = [row for row in metrics if window_of(row) == observed_label]
        expected_metrics = expected_window["metrics"]
        actual_metrics = unique_rows(selected, lambda row: mapped(row.get("researcher_id"), id_map), f"metrics/{window}")
        if set(actual_metrics) != set(expected_metrics):
            fail(f"bounded temporal researcher set disagrees for {window}")
        for researcher, expected in expected_metrics.items():
            row = actual_metrics[researcher]
            aliases = {"P": ("P_r", "publication_count"), "C": ("C_r", "distinct_coauthor_count"), "T": ("T_r", "total_coauthor_occurrences"), "A": ("A_r", "average_coauthors_per_paper"), "M": ("M_r", "maximum_coauthors_on_one_paper"), "W": ("W_r", "weighted_degree")}
            for key, names in aliases.items():
                actual = next((row[name] for name in names if name in row), None)
                if actual != expected[key]:
                    fail(f"temporal metric mismatch for {window}/{researcher}/{key}")

    edges = rows["edges"]
    for window, _ in oracle["temporalWindows"].items():
        observed_label = label_map.get(window, window)
        selected = [row for row in edges if window_of(row) == observed_label]
        actual_edges = unique_rows(selected, lambda row: "|".join(sorted((mapped(row.get("researcher_a"), id_map), mapped(row.get("researcher_b"), id_map)))), f"edges/{window}")
        expected_edges = expected_edges_for_window(oracle, window, work_years)
        if set(actual_edges) != set(expected_edges):
            fail(f"bounded edge pair set disagrees for {window}")
        for key, expected in expected_edges.items():
            row = actual_edges[key]
            if row.get("joint_publication_count") != expected["jointPublicationCount"] or row.get("first_year") != expected["firstCollaborationYear"] or row.get("last_year") != expected["lastCollaborationYear"]:
                fail(f"edge mismatch for {window}/{key}")

    components = rows["components"]
    for window in oracle["temporalWindows"]:
        selected = [row for row in components if window_of(row) == label_map.get(window, window)]
        if not selected:
            fail(f"bounded components omitted {window}")
        sizes = [int(row["component_size"]) for row in selected]
        expected = expected_components_for_window(oracle, window)
        if max(sizes) != expected["largestSize"] or sum(size == 1 for size in sizes) != expected["singletonCount"] or len(set(row["component_id"] for row in selected)) != expected["count"] or len(selected) != expected["populationCount"]:
            fail(f"bounded component summary disagrees for {window}")

    paths = rows["paths"]
    for window in oracle["temporalWindows"]:
        selected = [row for row in paths if window_of(row) == label_map.get(window, window)]
        actual_paths = unique_rows(selected, lambda row: f"{mapped(row.get('source_id'), id_map)}->{mapped(row.get('target_id'), id_map)}", f"paths/{window}")
        if set(actual_paths) != set(oracle["paths"]):
            fail(f"bounded path query set disagrees for {window}")
        for key, expected in oracle["paths"].items():
            row = actual_paths[key]
            raw_status = str(row.get("status", "")).upper()
            normalized_status = {"SELFQUERY": "SELF", "MISSINGTARGET": "MISSING_TARGET_NODE", "MISSINGSOURCE": "MISSING_SOURCE_NODE", "SEARCHLIMITEXHAUSTED": "SEARCH_LIMIT_EXHAUSTED"}.get(raw_status, raw_status)
            if normalized_status != expected["status"]:
                fail(f"path status mismatch for {window}/{key}")
            actual_hops = row.get("hops", row.get("length"))
            if actual_hops is not None and actual_hops != expected.get("length", 0):
                fail(f"path hop mismatch for {window}/{key}")

    _verify_maximum_team(rows, oracle, id_map, work_id_map, label_map)
    _verify_coreness(rows, oracle, id_map, label_map)
    partitions = _verify_communities_and_bridges(rows, oracle, id_map, label_map)
    component_partitions = {}
    for window in oracle["temporalWindows"]:
        label = label_map.get(window, window)
        partition = _community_partition(rows.get("components", []), label, id_map, "components")
        if set(partition) != _oracle_population(oracle):
            fail(f"component population disagrees for {window}")
        component_partitions[label] = partition
    _verify_temporal_deltas(rows, oracle, id_map, label_map)
    _verify_temporal_overlaps(rows, oracle, partitions, label_map, "temporal-community-overlap")
    _verify_temporal_overlaps(rows, oracle, partitions, label_map, "temporal-component-overlap", component_partitions)


def verify_semantics(
    relations: dict[str, list[dict]],
    oracle: dict | None,
    bounded: dict | None = None,
    id_map: dict[str, str] | None = None,
    work_years: dict[str, int] | None = None,
    work_id_map: dict[str, str] | None = None,
    root_manifest: dict | list | None = None,
) -> None:
    nodes = relations.get("nodes", [])
    node_keys = [(row.get("node_id"), row.get("node_type")) for row in nodes]
    if any(node_id is None or node_type is None for node_id, node_type in node_keys):
        fail("nodes contains a missing node_id/node_type")
    if len(node_keys) != len(set(node_keys)):
        fail("nodes contains duplicate canonical node IDs")

    researchers = relations.get("researchers", [])
    if researchers:
        require_fields(researchers, {"researcher_id", "native_identity"}, "researchers")
        if any(not valid_researcher(row.get("researcher_id")) for row in researchers):
            fail("researchers contains an invalid canonical researcher ID")

    observations = relations.get("authorship-observations", [])
    require_fields(observations, {"native_work_id"}, "authorship-observations")
    work_observations = relations.get("work-observations", [])
    require_fields(work_observations, {"native_work_id"}, "work-observations")

    decisions = relations.get("resolution-decisions", [])
    require_fields(decisions, {"source_id", "target_id", "confidence", "features", "reason_codes", "provenance_ref"}, "resolution-decisions")
    if any(not (0 <= row["confidence"] <= 1) for row in decisions if isinstance(row.get("confidence"), (int, float))):
        fail("resolution-decisions contains confidence outside [0,1]")

    edges = relations.get("edges", [])
    edge_keys = []
    for row in edges:
        a, b = row.get("researcher_a"), row.get("researcher_b")
        if not isinstance(a, str) or not isinstance(b, str) or a >= b:
            fail("edges contains a non-canonical or self pair")
        edge_keys.append((a, b, row.get("window_label", row.get("window_start"))))
    if len(edge_keys) != len(set(edge_keys)):
        fail("edges contains duplicate undirected pair/window rows")

    integrity = relations.get("source-integrity-violations", [])
    for row in integrity:
        if not row.get("reason"):
            fail("source-integrity-violations contains an unclassified violation")

    if oracle:
        if oracle.get("oracleVersion") != "phase6-fixture-oracle-v2":
            fail("unexpected oracle version; refusing to compare against stale hand-checks")
        required = {"population", "pairEdges", "metricsUnwindowed", "paths", "temporalWindows"}
        if not required.issubset(oracle):
            fail(f"oracle missing required sections: {sorted(required - set(oracle))}")
        if bounded is not None:
            if work_years is None:
                fail("bounded oracle verification requires fixture work years")
            verify_bounded_oracle(bounded, oracle, id_map or {}, work_years, work_id_map, root_manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_root", type=Path)
    parser.add_argument("--manifest", type=Path, required=True, help="observed load-manifest JSON")
    parser.add_argument("--oracle", type=Path, help="explicit bounded synthetic oracle JSON")
    parser.add_argument("--no-oracle", action="store_true", help="inspect actual scalar output without synthetic oracle comparison")
    parser.add_argument("--inspector-report", type=Path, help="scalar Parquet inspector JSON report")
    parser.add_argument("--bounded-json", type=Path, help="bounded synthetic row export keyed by relation")
    parser.add_argument("--load-manifest-json", type=Path, help="metadata-only JSON export keyed by load-manifests; reconciled to --manifest without graph-row collection")
    parser.add_argument("--id-map", type=Path, help="optional oracle-id to observed-id mapping JSON")
    parser.add_argument("--window-map", type=Path, help="oracle-window label to observed-window label JSON")
    parser.add_argument("--oracle-fixture-root", type=Path, default=Path("datasets/phase6/synthetic/graph-export/schema_version=1"), help="read-only bounded fixture used for expected work years")
    args = parser.parse_args()
    if not args.output_root.is_dir():
        fail(f"output root does not exist: {args.output_root}")
    manifest = read_json(args.manifest)
    entries = verify_manifest(manifest, args.output_root)
    if args.inspector_report:
        verify_inspector(read_json(args.inspector_report), entries)
    if args.load_manifest_json:
        verify_load_manifest_metadata(read_json(args.load_manifest_json), manifest)
    relations = verify_relations(entries, allow_parquet=bool(args.inspector_report))
    if args.oracle and args.no_oracle:
        fail("--oracle and --no-oracle are mutually exclusive")
    oracle = read_json(args.oracle) if args.oracle else None
    bounded = read_json(args.bounded_json) if args.bounded_json else None
    raw_id_map = read_json(args.id_map) if args.id_map else None
    if isinstance(raw_id_map, dict) and "actualResearcherIdToOracleSymbol" in raw_id_map:
        id_map = raw_id_map.get("actualResearcherIdToOracleSymbol", {})
        work_id_map = raw_id_map.get("actualWorkIdToOracleSymbol", {})
    else:
        id_map = raw_id_map
        work_id_map = {}
    if oracle is not None and bounded is None:
        fail("semantic/oracle verification requires --bounded-json; inspector counts alone cannot prove metrics or graph behavior")
    if bounded is not None and args.window_map:
        bounded["_windowLabelMap"] = read_json(args.window_map)
    work_years = read_fixture_work_years(args.oracle_fixture_root) if oracle is not None else {}
    verify_semantics(relations, oracle, bounded, id_map, work_years, work_id_map, manifest)
    print(json.dumps({"status": "PASS", "relations": len(relations), "rows": sum(map(len, relations.values())), "oracle": oracle is not None}, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except VerificationError as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        raise SystemExit(1)
