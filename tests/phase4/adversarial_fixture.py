"""Bounded synthetic Phase 4 fixture generator and output validator.

Count wire contract: JSON integer fields remain numeric; Scala Long values
emitted through ujson may be canonical decimal strings. The validator accepts
only integral JSON integers or canonical decimal digit strings and rejects
booleans, floats, and noncanonical text.
"""
from __future__ import annotations
import argparse, gzip, hashlib, json
from pathlib import Path
from typing import Iterable
from uuid import UUID

RUN_ID = "run-12345678-1234-4234-8234-123456789abc"
SNAPSHOT = "synthetic-phase4-v1"
OBSERVED_AT = "2026-01-01T00:00:00Z"
POLICY = "phase4-bounded-v1"
FEATURES = "phase4-features-v1"

def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()

def _sidecar(path: Path, url: str, records: int) -> dict:
    return {"schemaVersion": 1, "source_url": url, "snapshot": SNAPSHOT,
            "runId": RUN_ID, "retrieved_at": OBSERVED_AT,
            "output_sha256": _sha(path), "output_bytes": path.stat().st_size,
            "records": records}

def _record(key: str, authors: Iterable[str], title: str, year: int) -> str:
    tags = [f'<article key="{key}">']
    tags += [f"<author>{a}</author>" for a in authors]
    tags += [f"<title>{title}</title>", f"<year>{year}</year>", "</article>"]
    return "".join(tags)

def generate_fixture(root: Path) -> Path:
    """Create only synthetic files; no network access and no datasets/ writes."""
    root.mkdir(parents=True, exist_ok=True)
    records = [
        _record("fixture/zero", [], "Authorless multiline\nwork", 2020),
        _record("fixture/zero-twin", [], "Authorless multiline\nwork", 2020),
        _record("fixture/one", ["Solo"], "One author", 2021),
        _record("fixture/two", ["Ada", "张伟"], "Two authors", 2022),
        _record("fixture/three", ["Ada Lovelace", "张伟", "Ada Lovelace"], "Repeated Unicode", 2023),
        _record("fixture/five", ["A", "B", "C", "D", "E"], "Five authors", 2024),
        _record("fixture/common-a", [f"Common Name {i}" for i in range(6)], "Common A", 2024),
        _record("fixture/common-b", [f"Common Name {i}" for i in range(6)], "Common B", 2024),
        _record("fixture/giant", [f"Giant Author {i}" for i in range(1000)], "Giant team", 2024),
        '<article key="fixture/missing-title"><author>Missing</author></article>',
        '<article><title>Missing key</title></article>',
        '<article key="fixture/malformed"><title>Broken</article>',
    ]
    sources = {"dblp": root / "dblp.xml", "openalex": root / "openalex.json",
               "crossref": root / "crossref.json", "orcid": root / "orcid.json"}
    sources["dblp"].write_text("<dblp>\n" + "\n".join(records) + "\n</dblp>", encoding="utf-8")
    sources["openalex"].write_text(json.dumps({"results": [
        {"id": "https://openalex.org/W910001", "display_name": "Duplicate DOI", "publication_year": 2022,
         "doi": "https://doi.org/10.5555/fixture.1", "authorships": [{"author": {"id": "https://openalex.org/A1", "display_name": "Common Name"}}]},
        {"id": "https://openalex.org/W910002", "display_name": "Conflict title", "publication_year": 2024,
         "doi": "https://doi.org/10.5555/fixture.1", "authorships": [{"author": {"id": "https://openalex.org/A2", "display_name": "Common Name"}}]},
    ]}, ensure_ascii=False), encoding="utf-8")
    sources["crossref"].write_text(json.dumps({"message": {"items": [
        {"DOI": "10.5555/fixture.1", "title": ["Crossref conflicting title"], "published": {"date-parts": [[2025]]}, "author": [{"given": "Common", "family": "Name"}]},
        {"DOI": "10.5555/fixture.2", "title": ["Crossref unique"], "published": {"date-parts": [[2025]]}, "author": [{"given": "Ada", "family": "Lovelace"}]},
    ]}}, ensure_ascii=False), encoding="utf-8")
    sources["orcid"].write_text(json.dumps({"orcid": "0000-0002-1694-233X", "person": {"name": {"given-names": {"value": "Ada"}, "family-name": {"value": "Lovelace"}}}}, ensure_ascii=False), encoding="utf-8")
    counts = {"dblp": len(records), "openalex": 2, "crossref": 2, "orcid": 1}
    sidecars = {}
    for name, path in sources.items():
        sidecar = root / f"{name}.sidecar.json"
        sidecar.write_text(json.dumps(_sidecar(path, f"https://fixture.invalid/{name}/{SNAPSHOT}", counts[name]), indent=2) + "\n", encoding="utf-8")
        sidecars[name] = sidecar
    # The Hadoop runtime consumes Linux absolute paths; source files remain
    # checked-in under tests/phase4/fixtures for reproducible local staging.
    linux_root = "/repo/tests/phase4/fixtures"
    linux_sources = {k: f"{linux_root}/{v.name}" for k, v in sources.items()}
    linux_sidecars = {k: f"{linux_root}/{v.name}" for k, v in sidecars.items()}
    manifest = {"schemaVersion": 1, "runId": RUN_ID, "snapshot": SNAPSHOT, "observedAt": OBSERVED_AT,
                "sources": {k: {"path": str(linux_sources[k]), "sidecar": str(linux_sidecars[k])} for k in sources}}
    manifest_path = root / "input-manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    config = root / "phase4.conf"
    config.write_text("\n".join([
        f'runId = "{RUN_ID}"', f'snapshot = "{SNAPSHOT}"', f'dblpInput = "{linux_sources["dblp"]}"',
        f'openAlexInput = "{linux_sources["openalex"]}"', f'crossrefInput = "{linux_sources["crossref"]}"',
        f'orcidInput = "{linux_sources["orcid"]}"', 'outputRoot = "/out/adversarial"',
        f'observedAt = "{OBSERVED_AT}"', 'schemaVersion = 1', f'featureVersion = "{FEATURES}"',
        f'policyVersion = "{POLICY}"', 'maxInputBytes = 262144', 'maxRecords = 100',
        'maxRecordBytes = 131072', 'splitBytes = 65536', 'maxBlockSize = 3', 'maxTeamSize = 10',
        'partitions = 2', 'compression = true', f'inputManifest = "{linux_root}/{manifest_path.name}"',
        f'dblpSidecar = "{linux_sidecars["dblp"]}"', f'openAlexSidecar = "{linux_sidecars["openalex"]}"',
        f'orcidSidecar = "{linux_sidecars["orcid"]}"', f'crossrefSidecar = "{linux_sidecars["crossref"]}"',
        ""]), encoding="utf-8")
    return config

def _jsonl(root: Path):
    for path in sorted(p for p in root.rglob("part-*") if not p.name.endswith(".crc")):
        directory_kind = next((part.removeprefix("kind=") for part in path.parts if part.startswith("kind=")), None)
        raw = gzip.open(path, "rt", encoding="utf-8") if path.suffix == ".gz" else path.open(encoding="utf-8")
        with raw as stream:
          for line in stream:
            if "\t" in line:
                key, payload = line.split("\t", 1)
                yield key, json.loads(payload)
            else:
                payload = json.loads(line)
                # Final graph export stores the kind in its partition directory.
                # Keep payload kind as a fallback for transitional fixtures.
                yield directory_kind or payload.get("kind", ""), payload.get("record", payload)

def _count(value, field: str) -> int:
    if isinstance(value, bool):
        raise AssertionError(f"{field} must be integral, not boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit() and (value == "0" or not value.startswith("0")):
        return int(value)
    raise AssertionError(f"{field} must be an integer or canonical decimal string: {value!r}")

def validate_output(output: Path, processing_run_id: str | None = None) -> None:
    processing_run_id = processing_run_id or RUN_ID
    UUID(processing_run_id.removeprefix("run-"))
    keyed = list(_jsonl(output))
    assert keyed, f"no graph-export JSONL records under {output}"
    teams = [r for k, r in keyed if k == "team"]
    pairs = [r for k, r in keyed if k == "pair-candidate"]
    candidates = [r for k, r in keyed if k == "match-candidate"]
    exact = [r for k, r in keyed if k == "exact-index"]
    rejects = [r for k, r in keyed if k == "reject"]
    profiles = [r for k, r in keyed if k == "profile"]
    reports = [r for k, r in keyed if k == "block-report"]
    def source_id(record: dict) -> str:
        return record.get("provenance", {}).get("sourceRecordId", "")
    giant = [r for r in teams if r.get("authorCount") == 1000]
    assert giant and all(r.get("authorMentionIds") for r in giant)
    team_counts = {source_id(r): r.get("authorCount") for r in teams}
    assert team_counts.get("fixture/zero") == 0
    assert team_counts.get("fixture/zero-twin") == 0
    assert team_counts.get("fixture/one") == 1
    assert team_counts.get("fixture/two") == 2
    assert team_counts.get("fixture/three") == 3
    assert team_counts.get("fixture/five") == 5
    assert not [r for r in pairs if source_id(r).endswith("fixture/giant")]
    zero_ids = {team_counts.get("fixture/zero"), team_counts.get("fixture/zero-twin")}
    zero_work_ids = {r.get("workId") for r in teams if source_id(r).endswith("fixture/zero") or source_id(r).endswith("fixture/zero-twin")}
    expected = {
        "fixture/two": {(0, 1)},
        "fixture/three": {(0, 1), (0, 2), (1, 2)},
        "fixture/five": {(0, 1), (0, 2), (0, 3), (0, 4), (1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)},
    }
    for source, positions in expected.items():
        actual = [r for r in pairs if source_id(r).endswith(source)]
        assert {tuple(sorted((r["authorPositionA"], r["authorPositionB"]))) for r in actual} == positions
        assert all(r.get("year") in ({2022} if source == "fixture/two" else {2023} if source == "fixture/three" else {2024}) for r in actual)
        assert all(r.get("provenance", {}).get("snapshotVersion") == SNAPSHOT and
                   r.get("provenance", {}).get("runId") == processing_run_id and
                   r.get("provenance", {}).get("observedAt") == OBSERVED_AT and
                   r.get("provenance", {}).get("policyVersion") == POLICY for r in actual)
    assert any(_count(r.get("excluded"), "block.excluded") >= 3 for r in reports), "missing oversized-block report"
    assert any(r.get("entityType") == "Work" for r in candidates), "missing work MatchCandidate"
    assert any(r.get("entityType") == "Work" and {r.get("sourceWorkId"), r.get("targetWorkId")} == zero_work_ids for r in candidates), "missing authorless same-title WorkCandidate"
    researcher = [r for r in candidates if r.get("entityType") == "Researcher"]
    assert researcher, "missing researcher MatchCandidate"
    profile_mentions = {p.get("mention", {}).get("mentionId") for p in profiles}
    assert profile_mentions
    assert any((r.get("sourceMentionId") in profile_mentions or r.get("targetMentionId") in profile_mentions) and
               (r.get("sourceWorkId") is None or r.get("targetWorkId") is None) for r in researcher), "missing profile candidate without work ref"
    assert profiles and all("work" not in p and "workId" not in p for p in profiles), "ORCID profile fabricated a work"
    assert rejects and all(r.get("reason") == "malformed-or-unsupported" and r.get("schemaVersion") == 1 for r in rejects)
    doi = [r for r in exact if r.get("identifier") == "exact:doi:10.5555/fixture.1"]
    assert doi and doi[0].get("conflict") is True
    refs = [json.loads(ref) if isinstance(ref, str) else ref for ref in doi[0].get("refs", [])]
    assert _count(doi[0].get("count"), "exact-index.count") >= 3
    assert len(refs) >= 3 and all(ref.get("entityKind") == "work" and ref.get("ref") and ref.get("sourceRecordId") and "title" in ref and "year" in ref and "provenance" in ref for ref in refs)
    manifest = next((p / "input-manifest.json" for p in (output, *output.parents)
                     if (p / "input-manifest.json").exists()), None)
    if manifest is not None:
        obj = json.loads(manifest.read_text(encoding="utf-8"))
        # Acquired manifests predate the synthetic run fields; validate those
        # fields only when the manifest contract supplies them.
        if "runId" in obj or "snapshot" in obj:
            assert obj.get("runId") == RUN_ID and obj.get("snapshot") == SNAPSHOT
    summary = output.parent / "summary.json"
    assert summary.exists(), "missing pipeline summary"
    summary_obj = json.loads(summary.read_text(encoding="utf-8"))
    assert summary_obj.get("status") == "SUCCEEDED"
    assert summary_obj.get("runId") == processing_run_id
    counters = summary_obj.get("counters", {})
    assert _count(counters.get("PAIR_EXCLUDED"), "summary.PAIR_EXCLUDED") >= 499500
    assert _count(counters.get("DUPLICATE_RECORDS"), "summary.DUPLICATE_RECORDS") > 0
    assert _count(counters.get("CONFLICT_RECORDS"), "summary.CONFLICT_RECORDS") > 0
    assert _count(counters.get("OVERSIZED_BLOCK"), "summary.OVERSIZED_BLOCK") > 0

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("generate", "validate"))
    parser.add_argument("path", type=Path)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    if args.command == "generate":
        print(generate_fixture(args.path))
    else:
        validate_output(args.path, args.run_id)
        print("phase4 adversarial output validation passed")
