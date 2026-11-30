#!/usr/bin/env python3
"""Build an independent, deterministic graph-reference table from public DBLP records."""
from __future__ import annotations
import collections
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INPUT = ROOT.parent / "dblp-connected-papers.json"
OUTPUT = ROOT / "graph-reference.json"


def build() -> dict:
    data = json.loads(INPUT.read_text(encoding="utf-8"))
    assert data["schema"] == "bounded-public-dblp-collaboration-v1"
    assert data["identityPolicy"] == "exact-source-display-name-heuristic; not globally resolved researcher identities"
    papers = sorted(data["records"], key=lambda p: p["sourceRecordId"])
    by_id = {p["sourceRecordId"]: p for p in papers}
    assert len(by_id) == len(papers)

    author_papers: dict[str, list[dict]] = collections.defaultdict(list)
    adjacency: dict[str, set[str]] = collections.defaultdict(set)
    edge_works: dict[tuple[str, str], set[str]] = collections.defaultdict(set)
    all_authors: set[str] = set()
    for paper in papers:
        names = sorted(set(paper["authors"]))
        all_authors.update(names)
        for name in names:
            author_papers[name].append(paper)
            adjacency[name]  # retain isolates
        for i, left in enumerate(names):
            for right in names[i + 1:]:
                adjacency[left].add(right)
                adjacency[right].add(left)
                edge_works[(left, right)].add(paper["sourceRecordId"])
                edge_works[(right, left)].add(paper["sourceRecordId"])

    # Components in the author-only undirected coauthor graph; singleton authors count as size 1.
    comp_size: dict[str, int] = {}
    unseen = set(all_authors)
    while unseen:
        start = min(unseen)
        stack = [start]
        members = set()
        unseen.remove(start)
        while stack:
            node = stack.pop()
            members.add(node)
            for neighbor in sorted(adjacency[node]):
                if neighbor in unseen:
                    unseen.remove(neighbor)
                    stack.append(neighbor)
        for name in members:
            comp_size[name] = len(members)

    metrics = []
    for name in sorted(all_authors):
        works = sorted(author_papers[name], key=lambda p: p["sourceRecordId"])
        distinct_coauthors = set()
        total_occurrences = 0
        max_coauthors = -1
        max_team_works = []
        for p in works:
            coauthors = sorted(set(p["authors"]) - {name})
            distinct_coauthors.update(coauthors)
            total_occurrences += len(coauthors)
            if len(coauthors) > max_coauthors:
                max_coauthors = len(coauthors)
                max_team_works = [p]
            elif len(coauthors) == max_coauthors:
                max_team_works.append(p)
        pub_count = len(works)
        max_coauthors = max(0, max_coauthors)
        metrics.append({
            "authorKey": name,
            "identityBasis": "exact source display-name string; heuristic only",
            "P_publications": pub_count,
            "C_distinctCoauthors": len(distinct_coauthors),
            "T_totalCoauthorOccurrences": total_occurrences,
            "A_averageCoauthorsPerPaper": total_occurrences / pub_count if pub_count else 0.0,
            "M_maxCoauthorsOnOnePaper": max_coauthors,
            "W_weightedDegree": total_occurrences,
            "componentSizeAuthors": comp_size[name],
            "maxTeamAuthorCount": max_coauthors + 1,
            "maxTeamWorks": [{"sourceRecordId": p["sourceRecordId"], "title": p["title"], "sourceUrl": p["sourceUrl"], "authorCount": len(set(p["authors"]))} for p in max_team_works],
        })
        assert metrics[-1]["W_weightedDegree"] == metrics[-1]["T_totalCoauthorOccurrences"]
        assert metrics[-1]["C_distinctCoauthors"] <= metrics[-1]["W_weightedDegree"]
        assert metrics[-1]["M_maxCoauthorsOnOnePaper"] + 1 == max(len(set(p["authors"])) for p in works)

    top3 = sorted(metrics, key=lambda m: (-m["C_distinctCoauthors"], m["authorKey"]))[:3]
    # Deterministic two projected-hop path (A-B-C), with separate supporting papers and no direct A-C edge.
    path = None
    for middle in sorted(all_authors):
        neighbors = sorted(adjacency[middle])
        for i, left in enumerate(neighbors):
            for right in neighbors[i + 1:]:
                if right in adjacency[left]:
                    continue
                left_work = min(edge_works[(left, middle)])
                right_work = min(edge_works[(middle, right)])
                if left_work == right_work:
                    continue
                path = {
                    "kind": "two-hop path in author-only coauthor projection",
                    "identityBasis": "exact source display-name strings; heuristic only",
                    "authors": [left, middle, right],
                    "edges": [
                        {"from": left, "to": middle, "supportingWork": {"sourceRecordId": left_work, "title": by_id[left_work]["title"], "sourceUrl": by_id[left_work]["sourceUrl"]}},
                        {"from": middle, "to": right, "supportingWork": {"sourceRecordId": right_work, "title": by_id[right_work]["title"], "sourceUrl": by_id[right_work]["sourceUrl"]}},
                    ],
                    "projectedHops": 2,
                    "bipartiteAuthorWorkHops": 4,
                }
                break
            if path:
                break
        if path:
            break
    assert path is not None
    assert path["edges"][0]["supportingWork"]["sourceRecordId"] != path["edges"][1]["supportingWork"]["sourceRecordId"]
    assert path["authors"][2] not in adjacency[path["authors"][0]]

    source_sha = hashlib.sha256(INPUT.read_bytes()).hexdigest()
    return {
        "schema": "scholarchain.reference-graph-metrics.v1",
        "artifactType": "reference-calculation; not a system LLM answer or gold community labels",
        "source": {"file": "../dblp-connected-papers.json", "sha256": source_sha, "recordCount": len(papers), "sourceSnapshot": "DBLP 2026-11-01", "identityPolicy": data["identityPolicy"]},
        "definitions": {
            "P_publications": "count of distinct bundled works listing the exact source display-name string",
            "C_distinctCoauthors": "number of distinct other exact source display-name strings co-occurring on any bundled work",
            "T_totalCoauthorOccurrences": "sum of coauthor counts across each listed work, counting repeated coauthors again on another work",
            "A_averageCoauthorsPerPaper": "T divided by P",
            "M_maxCoauthorsOnOnePaper": "largest number of distinct coauthor strings on one of this author's works",
            "W_weightedDegree": "sum of per-work coauthor counts; equals T",
            "componentSizeAuthors": "number of author-name nodes in this author's component in the undirected author-only coauthor projection; isolated names count as 1",
            "maxTeamWorks": "all tied works where this author has the largest observed team, with authorCount including the focal author",
        },
        "scopeCaveat": "All author nodes are exact source display-name strings. Repeated strings are heuristic joins, not verified global researcher identities. No community gold labels are supplied.",
        "cohortSummary": {"papers": len(papers), "authors": len(metrics), "authorshipEdges": sum(len(set(p["authors"])) for p in papers), "authorProjectionComponents": len(set(comp_size.values())) if False else None},
        "top3ByDistinctCoauthors": top3,
        "twoHopPath": path,
        "authors": metrics,
    }


def main() -> None:
    result = build()
    # Number of distinct component roots, computed from each component's size partition.
    sizes = collections.Counter(m["componentSizeAuthors"] for m in result["authors"])
    result["cohortSummary"]["authorProjectionComponents"] = sum(count // size for size, count in sizes.items())
    assert result["cohortSummary"]["papers"] == 676
    assert result["cohortSummary"]["authors"] == 1602
    assert result["cohortSummary"]["authorshipEdges"] == 2969
    OUTPUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps({"output": OUTPUT.name, "authors": len(result["authors"]), "top3": result["top3ByDistinctCoauthors"], "path": result["twoHopPath"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
