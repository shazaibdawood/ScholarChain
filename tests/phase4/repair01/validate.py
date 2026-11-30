"""Fail-closed validators for actual Phase 4 repair outputs."""
from __future__ import annotations
import argparse, gzip, json
from collections import Counter
from itertools import combinations
from pathlib import Path

def canon(x): return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

def records(root: Path):
    paths = sorted(root.rglob("part-*") if root.is_dir() else [root])
    for path in paths:
        if path.name.endswith(".crc"): continue
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8") as stream:
            for line in stream:
                if not line.strip(): continue
                bits = line.split("\t", 1); payload = json.loads(bits[-1])
                key = bits[0] if len(bits) == 2 else ""
                kind = next((x.removeprefix("kind=") for x in path.parts if x.startswith("kind=")), key)
                yield kind, payload

def same_multiset(a, b): assert Counter(canon(x) for x in a) == Counter(canon(x) for x in b)
def integer(v):
    assert (isinstance(v, int) and not isinstance(v, bool)) or (isinstance(v, str) and v.isdigit() and (v == "0" or not v.startswith("0"))), v
    return int(v)

def candidate_contract(a, b, expected):
    same_multiset(a, b); assert a, "candidate output empty"
    assert {x.get("entityType") for x in a} >= {"Work", "Researcher"}
    for x in a:
        assert all(k in x for k in ("candidateId", "features", "provenance")), x
        assert x.get("sourceWorkId") or x.get("sourceMentionId"), x
        assert x.get("targetWorkId") or x.get("targetMentionId"), x
        assert x["features"] and x["provenance"].get("runId") == expected["runId"]
        assert x["provenance"].get("policyVersion") == expected["policyVersion"]
    marked = [x for x in a if any(str(y).startswith(("conflict:", "conflict-ref:")) for y in x["provenance"].get("parentIds", []))]
    assert marked, "missing conflict markers in provenance.parentIds"

def pipeline(root, expected_path, run_id):
    expected = json.loads(expected_path.read_text(encoding="utf-8")); graph = root / "graph-export"; rows = list(records(graph))
    teams = [r for k,r in rows if k in ("team", "rawteam") or "authorCount" in r]
    pairs = [r for k,r in rows if k in ("pair-candidate", "pair") or "authorPositionA" in r]
    papers = [r for k,r in rows if k in ("author-paper", "authorpaper") or "authorPosition" in r]
    assert teams and pairs and papers
    for wid, spec in expected["teams"].items():
        ts = [r for r in teams if r.get("workId") == wid]; assert len(ts) == 1
        t = ts[0]; mentions = t["authorMentionIds"]; assert t["authorCount"] == spec["authors"]
        assert len(mentions) == spec["authors"] == len(set(mentions))
        assert len([r for r in papers if r.get("workId") == wid]) == spec["authors"]
        ps = [r for r in pairs if r.get("workId") == wid]; assert len(ps) == spec["pairs"]
        ids = set()
        for p in ps:
            pos = tuple(sorted((p["authorPositionA"], p["authorPositionB"]))); ids.add(pos)
            assert pos in set(combinations(range(spec["authors"]), 2)) and pos[0] < pos[1]
            assert p["mentionA"] == mentions[p["authorPositionA"]] and p["mentionB"] == mentions[p["authorPositionB"]]
            assert p["mentionA"] < p["mentionB"] and p["year"] == spec["year"]
            q = p["provenance"]; assert q["snapshotVersion"] == expected["snapshot"] and q["runId"] == run_id and q["policyVersion"] == expected["policyVersion"]
        assert ids == set(combinations(range(spec["authors"]), 2))
    summary = json.loads((root / "summary.json").read_text(encoding="utf-8")); c = summary["counters"]
    assert c["PAIR_EMITTED"] == 256 and c["PAIR_EXCLUDED"] == 0 and c["OVERSIZED_TEAM"] >= 2
    assert c["MISSING_KEY"] == expected["rejects"]["missingKey"] and c["SCHEMA_FAILURE"] == expected["rejects"]["schemaFailure"] and c["REJECTED_RECORDS"] == expected["rejects"]["total"]

def candidates(out0, out1, out2, expected):
    def load(p): return list(records(p))
    a,b,c = load(out0),load(out1),load(out2); same_multiset(a,b); same_multiset(a,c)
    ca = [r for k,r in a if r.get("candidateId") or k.startswith("candidate:")]
    cb = [r for k,r in b if r.get("candidateId") or k.startswith("candidate:")]
    candidate_contract(ca, cb, expected)
    reports = [r for k,r in a if k.startswith("block-report:variant:")]
    assert len(reports) >= 2, "missing structured conflict variant reports"
    for report in reports:
        assert report.get("entityId") == "work:dblp:repair/conflict", report
        assert report.get("variantSha256") and report.get("canonicalRecord"), report
        record = report.get("record", {})
        assert record.get("work", {}).get("workId") == report["entityId"], report
        assert record.get("provenance") and integer(report.get("observations", 0)) >= 1, report
    assert sum(integer(r["observations"]) for r in reports) == 3
    assert len({r["variantSha256"] for r in reports}) == 2

if __name__ == "__main__":
    p = argparse.ArgumentParser(); s = p.add_subparsers(dest="mode", required=True)
    x=s.add_parser("pipeline"); x.add_argument("root", type=Path); x.add_argument("expectations", type=Path); x.add_argument("run_id")
    x=s.add_parser("candidates"); x.add_argument("out0", type=Path); x.add_argument("out1", type=Path); x.add_argument("out2", type=Path); x.add_argument("expectations", type=Path)
    a=p.parse_args()
    if a.mode == "pipeline": pipeline(a.root,a.expectations,a.run_id)
    else: candidates(a.out0,a.out1,a.out2,json.loads(a.expectations.read_text(encoding="utf-8")))
