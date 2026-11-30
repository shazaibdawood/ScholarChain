#!/usr/bin/env python3
"""Recompute bounded cohort graph metrics from the bundled bibliographic records."""
from __future__ import annotations

import collections
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def load_records(filename: str, expected_schema: str) -> dict:
    data = json.loads((ROOT / filename).read_text(encoding="utf-8"))
    assert data["schema"] == expected_schema
    assert data["recordCount"] == len(data["records"])
    return data


def analyze(data: dict) -> dict:
    records = data["records"]
    # Use exact bundled author display strings as graph nodes; no identity resolution.
    display_names = collections.Counter()
    team_sizes = collections.Counter()
    pair_weights = collections.Counter()
    work_by_doi = {p["sourceRecordId"]: p for p in records}
    for paper in records:
        authors = paper["authors"]
        team_sizes[len(authors)] += 1
        display_names.update(authors)
        for i, left in enumerate(sorted(set(authors))):
            for right in sorted(set(authors))[i + 1 :]:
                pair_weights[(left, right)] += 1

    # Bipartite connected components, including isolated works.
    parent: dict[str, str] = {}

    def find(node: str) -> str:
        parent.setdefault(node, node)
        if parent[node] != node:
            parent[node] = find(parent[node])
        return parent[node]

    def union(left: str, right: str) -> None:
        a, b = find(left), find(right)
        if a != b:
            parent[b] = a

    for paper in records:
        work_node = "work:" + paper["sourceRecordId"]
        find(work_node)
        for name in sorted(set(paper["authors"])):
            union(work_node, "author:" + name)

    component_count = len({find(node) for node in parent})

    # Coauthor adjacency is the one-mode projection. Each edge is annotated by
    # the work that supports it, so a 2-edge projected route maps to 4 bipartite hops.
    adjacency: dict[str, dict[str, list[str]]] = collections.defaultdict(lambda: collections.defaultdict(list))
    for paper in records:
        names = sorted(set(paper["authors"]))
        for i, left in enumerate(names):
            for right in names[i + 1 :]:
                adjacency[left][right].append(paper["sourceRecordId"])
                adjacency[right][left].append(paper["sourceRecordId"])

    # Find deterministic shortest projected path of exactly two coauthor links
    # whose links are supported by different papers. This is a useful cross-paper
    # witness; authors remain source display names, not verified researcher IDs.
    witness = None
    for start in sorted(display_names):
        queue = collections.deque([start])
        parent_path = {start: None}
        path_works: dict[str, tuple[str, ...]] = {start: ()}
        while queue and witness is None:
            node = queue.popleft()
            for neighbor in sorted(adjacency[node]):
                if neighbor in parent_path:
                    continue
                edge_work = min(adjacency[node][neighbor])
                parent_path[neighbor] = node
                path_works[neighbor] = path_works[node] + (edge_work,)
                if len(path_works[neighbor]) == 2 and path_works[neighbor][0] != path_works[neighbor][1]:
                    nodes = [neighbor]
                    while parent_path[nodes[-1]] is not None:
                        nodes.append(parent_path[nodes[-1]])
                    nodes.reverse()
                    witness = {"authors": nodes, "supportingWorks": list(path_works[neighbor])}
                    break
                queue.append(neighbor)
        if witness is not None:
            break

    path_detail = None
    if witness:
        path_detail = {"kind": "two projected coauthor edges across two works",
                       "authors": witness["authors"],
                       "works": [{"sourceRecordId": doi, "title": work_by_doi[doi]["title"],
                                  "sourceUrl": work_by_doi[doi]["sourceUrl"]}
                                 for doi in witness["supportingWorks"]],
                       "projectedCoauthorHops": 2,
                       "bipartiteAuthorWorkHops": 4}

    return {
        "recordCount": len(records),
        "workNodes": len(records),
        "distinctExactDisplayNames": len(display_names),
        "authorWorkEdges": sum(len(p["authors"]) for p in records),
        "authorsAppearingOnMultipleWorks": sum(count > 1 for count in display_names.values()),
        "maxWorksPerDisplayName": max(display_names.values(), default=0),
        "bipartiteConnectedComponents": component_count,
        "teamSizeCounts": dict(sorted(team_sizes.items())),
        "maxTeamSize": max(team_sizes, default=0),
        "projectedCoauthorPairEdgesWithMultiplicity": sum(pair_weights.values()),
        "distinctProjectedCoauthorPairs": len(pair_weights),
        "maxSharedWorksPerCoauthorPair": max(pair_weights.values(), default=0),
        "shortestTwoWorkPathWitness": path_detail,
    }


def main() -> None:
    dblp = load_records("dblp-connected-papers.json", "bounded-public-dblp-collaboration-v1")
    crossref = load_records("crossref-papers.json", "bounded-public-crossref-collaboration-v1")
    assert dblp["identityPolicy"] == "exact-source-display-name-heuristic; not globally resolved researcher identities"
    assert "no cross-record author identity resolution" in crossref["identityPolicy"]
    d, c = analyze(dblp), analyze(crossref)

    # Regression expectations for these frozen bounded selections.
    assert (d["recordCount"], d["authorWorkEdges"], d["distinctExactDisplayNames"],
            d["authorsAppearingOnMultipleWorks"], d["bipartiteConnectedComponents"], d["maxTeamSize"]) == (676, 2969, 1602, 529, 1, 34)
    assert d["shortestTwoWorkPathWitness"] is not None
    assert d["shortestTwoWorkPathWitness"]["projectedCoauthorHops"] == 2
    assert d["shortestTwoWorkPathWitness"]["bipartiteAuthorWorkHops"] == 4
    assert c["recordCount"] == 24 and c["authorWorkEdges"] == 82
    assert c["distinctExactDisplayNames"] == 82 and c["authorsAppearingOnMultipleWorks"] == 0
    assert c["bipartiteConnectedComponents"] == 24 and c["projectedCoauthorPairEdgesWithMultiplicity"] == 390

    print(json.dumps({"dblp": d, "crossref": c,
                      "identityCaveat": "Exact source display-name equality is only a graph-linking heuristic; it does not establish globally canonical researcher identity."},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
