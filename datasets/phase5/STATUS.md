# Phase 5 dataset-engineer handoff

Status: **prepared; human labeling outstanding**.

## Availability assessment

The accepted Phase 4 input inspection reports 12 source works, 14 mentions
(including one profile-only mention), and 60 candidate occurrences, which
collapse to only 18 work and 28 researcher unordered pairs. Separate synthetic
repair fixtures are not counted. The acquired Phase 4 material cannot support
the required 200-pair final set.

The bounded public acquisition therefore uses two official metadata endpoints:

* OpenAlex works: 200 records from the public works endpoint, canonical transformed-file SHA-256 (raw response checksum unavailable at the acquisition boundary)
  `2b08887c2c9044fabff7d070b665f04c713bcc7ca3ff9a0dd2b34bcce5a683dd`.
* Crossref works: 200 records from the public works endpoint, canonical transformed-file SHA-256 (raw response checksum unavailable at the acquisition boundary)
  `cb09db4030a6c11593cedaf758f7948a67af67b2f1abb6d6d923d492f6095753`.

Each request is bounded to 200 records and 2 MiB. Retrieval date, URL, headers,
schema, byte count, checksum, terms, and transformation lineage are in the
source provenance sidecars. No full dump, credential, or paid API was used.

The predeclared `acquisition-plan.json` then fetched 24 Crossref DOI endpoints
for distinct frozen OpenAlex works. The packet builder reads their transformed
envelopes and produced 22 cross-source shared-DOI work examples; raw response
hashes and transformed envelope hashes are separate in `sources/crossref-doi/`.

## Packet schema and counts

`review/pairs.jsonl` and `review/annotation.csv` contain 360 unique unordered
pair IDs: 120 work pairs and 240 researcher pairs. There are 0 development
rows and 360 final-evaluation rows. A recommended balanced subset marks 120
work plus 120 researcher rows (240 total); remaining researcher rows are
reserve. Every row carries both source evidence
objects, source IDs, category, and a source-basis note. `review/review.html` is
the readable packet. The CSV fields `annotation_status`, `human_choice`, and
`human_rationale` are empty for every row; no machine result is represented as
a human label.

The split is frozen with no development component before resolver tuning.
Repeated
author contexts make complete entity/record disjointness difficult for this
compact public sample; the packet manifest records that limitation. A final
evaluation claim requires the human to audit overlap and retain only defensible
rows if needed.

`review/resolver-input/pair-source-map.jsonl` is the explicit resolver handoff:
it maps each pair to typed source IDs and complete source evidence while
excluding all human fields. `SCHEMA.md` requires the entity-resolution owner to
adapt these source references to the accepted core input contract; no canonical
identity is fabricated by the dataset package.

## Reproduction

```text
python datasets/phase5/acquire_phase5.py
python datasets/phase5/build_review_packet.py
```

The OpenAlex response exposed a public rate-limit accounting header showing a
nominal per-request cost; no payment or credential was supplied by this work.
The acquisition is therefore bounded but should not be refreshed without the
human gate if the environment treats that header as billable usage.

The browser packet uses a frozen packet hash in its local-storage key, pair-ID
keyed progress, 20-row pagination, recommended/reserve filtering, CSV and JSON
export, and CSV/JSON import. `reviewed` status is retained only when a human
choice, rationale, reviewer identity, and date are all supplied; otherwise it
is cleared on save. The generated CSV schema is
`pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at`.
