"""Generate bounded Phase 4 repair fixtures without touching prior fixtures."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from itertools import permutations

RUN_ID = "run-12345678-1234-4234-8234-123456789abc"
SNAPSHOT = "synthetic-repair01-v1"
OBSERVED_AT = "2026-01-01T00:00:00Z"
POLICY = "phase4-bounded-v1"
FEATURES = "phase4-features-v1"


def provenance(source_id: str, *, source: str = "synthetic") -> dict:
    return {
        "sourceType": "Dblp" if source == "dblp" else "ScholarChain",
        "sourceName": "repair-01",
        "sourceRecordId": source_id,
        "snapshotVersion": SNAPSHOT,
        "sourceUri": "https://fixture.invalid/repair-01",
        "schemaVersion": 1,
        "runId": RUN_ID,
        "derivation": "repair-01-fixture",
        "policyVersion": POLICY,
        "parentIds": [],
        "observedAt": OBSERVED_AT,
    }


def mention(mid: str, name: str, seq: int, affiliations: list[str]) -> dict:
    return {
        "mentionId": mid,
        "displayName": name,
        "sequence": seq,
        "affiliations": affiliations,
        "externalIds": {},
        "provenance": provenance(mid),
    }


def work(wid: str, title: str, year: int, names: list[str], affs: list[str], *, source_id: str | None = None) -> dict:
    authors = [mention(f"mention:dblp:{source_id or wid}:{i}", n, i, [affs[i]]) for i, n in enumerate(names)]
    return {
        "workId": wid,
        "source": "Dblp",
        "sourceRecordId": source_id or wid,
        "title": title,
        "normalizedTitle": title.lower(),
        "year": year,
        "venueId": None,
        "authors": authors,
        "provenance": provenance(wid, source="dblp"),
        "externalIds": {"dblp": wid},
    }


def entity(w: dict, *, source: str = "work") -> dict:
    return {
        "work": w,
        "mentions": w["authors"],
        "metadata": None,
        "source": source,
        "provenance": w["provenance"],
        "schemaVersion": 1,
    }


def source_inputs(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    authors12 = [f"Author {i:02d}" for i in range(12)]
    authors20 = [f"Researcher {i:02d}" for i in range(20)]
    dblp = "<dblp>\n"
    for key, title, year, authors in [
        ("repair/team12", "Twelve author retained work", 2022, authors12),
        ("repair/team20", "Twenty author retained work", 2023, authors20),
    ]:
        dblp += f'<article key="{key}">' + "".join(f"<author>{a}</author>" for a in authors)
        dblp += f"<title>{title}</title><year>{year}</year></article>\n"
    dblp += '<article key="repair/missing-title"><author>Missing Title</author></article>\n'
    dblp += '<article><title>Missing Key</title></article>\n'
    dblp += '<article key="repair/malformed"><title>Broken</article>\n</dblp>\n'
    (root / "dblp.xml").write_text(dblp, encoding="utf-8")

    valid_oa = {
        "id": "https://openalex.org/W910001",
        "display_name": "Valid OA repair record",
        "publication_year": 2024,
        "authorships": [{"author": {"id": "https://openalex.org/A910001", "display_name": "OA Author"},
                         "institutions": [{"id": "https://openalex.org/I910001", "display_name": "UIC"}]}],
    }
    invalid_oa = {"display_name": "Missing OA identifier", "publication_year": 2024}
    invalid_oa_schema = {"id": "https://openalex.org/W910002", "publication_year": 2024}
    (root / "openalex.json").write_text(json.dumps({"results": [valid_oa, invalid_oa, invalid_oa_schema]}, ensure_ascii=False), encoding="utf-8")
    valid_cr = {"DOI": "10.5555/repair.1", "title": ["Valid CR record"], "published": {"date-parts": [[2024]]},
                "author": [{"given": "CR", "family": "Author"}]}
    invalid_cr = {"title": ["Missing DOI"]}
    invalid_cr_schema = {"DOI": "10.5555/repair.2", "published": {"date-parts": [[2024]]}}
    (root / "crossref.json").write_text(json.dumps({"message": {"items": [valid_cr, invalid_cr, invalid_cr_schema]}}, ensure_ascii=False), encoding="utf-8")
    (root / "orcid.json").write_text('{bad-json', encoding="utf-8")


def candidate_permutations(root: Path) -> None:
    names = ["Ada Lovelace", "Grace Hopper"]
    a = work("work:dblp:repair/conflict", "Deterministic title A", 2024, names, ["UIC", "MIT"], source_id="repair/conflict")
    b = work("work:dblp:repair/conflict", "Deterministic title B", 2025, names, ["UIC", "Stanford"], source_id="repair/conflict")
    distinct = work("work:dblp:repair/distinct", "Second distinct work", 2023, ["Grace Hopper", "Katherine Johnson"], ["MIT", "NASA"], source_id="repair/distinct")
    exact = entity(a)
    conflict = entity(b)
    other = entity(distinct)
    # Same multiset, with an exact duplicate, a conflicting same-ID record, and a distinct work.
    rows = [exact, exact, conflict, other]
    for i, order in enumerate((rows, [other, conflict, exact, exact], [exact, other, exact, conflict])):
        (root / f"candidates-order-{i}.jsonl").write_text(
            "\n".join("b:repair\t" + json.dumps(x, ensure_ascii=False, sort_keys=True) for x in order) + "\n",
            encoding="utf-8",
        )
    expected = {
        "runId": RUN_ID,
        "policyVersion": POLICY,
        "multisetSize": 4,
        "exactDuplicateCount": 1,
        "conflictingRecordCount": 1,
        "workIds": sorted({a["workId"], distinct["workId"]}),
        "researcherMentionIds": sorted({x["mentionId"] for x in a["authors"] + b["authors"]}),
    }
    (root / "candidate-expectations.json").write_text(json.dumps(expected, indent=2) + "\n", encoding="utf-8")


def write_candidate_v2(root: Path) -> None:
    """Upgrade preserved permutations with explicit required Option/schema fields."""
    for i in range(3):
        src = root / f"candidates-order-{i}.jsonl"
        out = root / f"candidates-v2-order-{i}.jsonl"
        lines = []
        for line in src.read_text(encoding="utf-8").splitlines():
            key, raw = line.split("\t", 1)
            e = json.loads(raw)
            w = e.get("work")
            if w is not None:
                w.setdefault("doi", None); w.setdefault("arxivId", None)
                w.setdefault("abstractTextRef", None); w.setdefault("schemaVersion", 1)
                for m in w.get("authors", []): m.setdefault("schemaVersion", 1)
            lines.append(key + "\t" + json.dumps(e, ensure_ascii=False, sort_keys=True))
        out.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_candidate_v3(root: Path) -> None:
    """Sanitize mention IDs to the core grammar while preserving V2 payloads."""
    for i in range(3):
        src = root / f"candidates-v2-order-{i}.jsonl"
        out = root / f"candidates-v3-order-{i}.jsonl"
        lines = []
        for line in src.read_text(encoding="utf-8").splitlines():
            key, raw = line.split("\t", 1); e = json.loads(raw); w = e["work"]
            for n in w.get("authors", []):
                old = n["mentionId"]
                safe = old.replace("/", "_")
                n["mentionId"] = safe
                n["provenance"]["sourceRecordId"] = safe
            lines.append(key + "\t" + json.dumps(e, ensure_ascii=False, sort_keys=True))
        out.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_candidate_v4(root: Path) -> None:
    """Sanitize every nested mention occurrence, including BlockEntity.mentions."""
    def walk(x):
        if isinstance(x, dict):
            if isinstance(x.get("mentionId"), str):
                safe = x["mentionId"].replace("/", "_")
                x["mentionId"] = safe
                if isinstance(x.get("provenance"), dict):
                    x["provenance"]["sourceRecordId"] = safe
            for value in x.values(): walk(value)
        elif isinstance(x, list):
            for value in x: walk(value)
    for i in range(3):
        src = root / f"candidates-v3-order-{i}.jsonl"; out = root / f"candidates-v4-order-{i}.jsonl"
        lines = []
        for line in src.read_text(encoding="utf-8").splitlines():
            key, raw = line.split("\t", 1); e = json.loads(raw); walk(e)
            lines.append(key + "\t" + json.dumps(e, ensure_ascii=False, sort_keys=True))
        out.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(path: str) -> None:
    root = Path(path)
    source_inputs(root)
    candidate_permutations(root)
    (root / "expectations.json").write_text(json.dumps({
        "runId": RUN_ID, "snapshot": SNAPSHOT, "policyVersion": POLICY,
        "featureVersion": FEATURES, "teamWarningThreshold": 4,
        "teams": {"work:dblp:repair/team12": {"authors": 12, "pairs": 66, "year": 2022}, "work:dblp:repair/team20": {"authors": 20, "pairs": 190, "year": 2023}},
        "rejects": {"missingKey": 3, "schemaFailure": 5, "malformedEnvelope": 1, "total": 8},
    }, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--v2-only", action="store_true")
    parser.add_argument("--v3-only", action="store_true")
    parser.add_argument("--v4-only", action="store_true")
    args = parser.parse_args()
    if args.v4_only: write_candidate_v4(args.path)
    elif args.v3_only: write_candidate_v3(args.path)
    elif args.v2_only: write_candidate_v2(args.path)
    else: main(str(args.path))
