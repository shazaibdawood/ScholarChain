# Bounded scholarly collaboration metadata cohorts

This folder contains two small public-safe selections of bibliographic metadata and a deterministic, dependency-free graph analysis over those bundled records. The script performs no network or cloud calls.

## Files

- `dblp-connected-papers.json` — 676 DBLP title/author records in one component selected from an existing 10,000-record prepared cohort.
- `crossref-papers.json` — all 24 records in the existing acquired Crossref DOI cohort.
- `analyze_public_cohorts.py` — recomputes record counts, author/work edges, exact-name frequencies, team sizes, projected coauthor pair weights, bipartite components, and a shortest two-work coauthor path witness. It checks bounded-cohort invariants and identity-policy caveats.

Run from this directory with Python 3:

```text
python analyze_public_cohorts.py
```

## Selection and identity policy

The DBLP records derive from the existing prepared `paper-title-metadata` cohort, labelled `DBLP 2026-11-01`. The input cohort contained 10,000 rows. The selected set is its largest connected component after linking papers only when their source-listed author display strings are exactly equal. The bundled records preserve DBLP keys, titles, years, author strings, source URLs, projection-fragment hashes and offsets, title-unit hashes, and source artifact hashes. The prepared corpus' source projection SHA-256 is `49b0c7824de65f3eff3080d947f0fa75ec12372b4e3682b3a9554afc749a2d9e`; the title inventory SHA-256 is `39e699984c20b1bee3e1959f09a21db7914dbf35834379949565cf7df79a141a`. The prepared 10,000-row input file SHA-256 recorded by its inventory report is `15745abef36703f33f9306614132fc9b090391ec9b25e9cda1dc827e67d77a67`.

The identity policy is `exact-source-display-name-heuristic; not globally resolved researcher identities`. Exact spelling equality is used only to produce an explicitly heuristic graph. It can merge distinct people with matching names or split one person represented by different strings. No canonical researcher ID, entity-resolution result, or identity confidence is claimed. The shortest-path witness is therefore a path through exact display-name nodes, not proof that the named people are the same researchers across records.

The Crossref cohort includes all 24 locally acquired DOI bibliographic records. It preserves each DOI, title, year, author display strings, DOI URL, retrieval time, and per-record raw response/transformed record/provenance descriptor hashes. Its source descriptors state: “Crossref metadata terms; public bibliographic metadata only.” The cohort has 82 author/work links and no exact author-name string repeated across different records, so it supports within-paper team analysis but no cross-paper paths under exact-name linkage.

## Source and license notes

The repository dataset manifest identifies DBLP metadata as CC0 1.0, also notes legacy ODC-BY material, and says exact-snapshot terms should be verified before redistribution. This package retains bibliographic metadata only; the local source record does not establish a fresh independent license review for every fragment in this selected snapshot. DBLP's metadata source is [dblp.org](https://dblp.org/).

The Crossref acquisition provenance descriptors characterize the returned material as public bibliographic metadata under Crossref metadata terms. See [Crossref's API documentation](https://www.crossref.org/documentation/retrieve-metadata/rest-api/).

## Bounded results

The bundled DBLP selection has 676 works, 1,602 exact display-name nodes, 2,969 author/work edges, and 529 display-name strings on multiple works. Its largest listed team has 34 author entries. The script computes the full team-size distribution and weighted coauthor adjacency. Its witness has two projected coauthor edges supported by two different works (four author/work hops in the bipartite graph).

The Crossref selection has 24 works, 82 author/work edges, and a largest listed team of 26 authors on “The PRISMA 2020 statement: an updated guideline for reporting systematic reviews” (DOI `10.1136/bmj.n71`). It has 24 bipartite components under exact author strings.

These are bounded selections, not representative samples, complete acquisitions, or complete scholarly graphs. The package does not include abstracts, full text, private identifiers, local machine paths, cloud state, or credentials. Source hashes and fragment offsets bind the included values to the recorded local source artifacts; they do not by themselves reproduce the complete upstream acquisitions or prove global identity.
