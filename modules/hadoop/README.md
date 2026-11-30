# Phase 4 Hadoop pipeline

`Phase4LocalMain <phase4.conf>` is the local executable entry point and requires `frameworkName=local`. For sealed remote or local configuration use `Phase4Main <config-uri> <expected-sha256> <expected-bytes>`; it verifies length and SHA-256 through HadoopFS, parses the verified JSON config before execution, and disables environment overrides. It supports HadoopFS/EMRFS URIs and local file URIs. It loads one explicit HOCON configuration, verifies all four source inputs, sidecars, the input manifest path, byte bounds, record bounds, and SHA-256 values, then refuses an existing `run=<runId>/snapshot=<snapshot>` root. Failed roots are retained; retries require a new run UUID. Sidecars supply source URL, source run ID, retrieved time, and immutable provenance. Malformed `SCHOLARCHAIN_HADOOP_*` overrides fail closed.

## Job contracts

| Job | Input format and mapper value | Mapper key/value | Reducer output |
|---|---|---|---|
| normalize DBLP | `DblpInputFormat`, XML `Text` | canonical work key / normalized JSON | `Text` key + JSONL |
| normalize OpenAlex/Crossref/ORCID | unsplittable whole-file JSON | source key / normalized JSON | `Text` key + JSONL |
| exact identifiers | `KeyValueTextInputFormat`, normalized JSON | `exact:<namespace>:<canonical>` / evidence JSON | bounded index JSON |
| blocking | `KeyValueTextInputFormat`, normalized JSON | `b:<name/context>` / `BlockEntity` JSON | bounded entities and reports |
| candidates | `KeyValueTextInputFormat`, `BlockEntity` JSON | block key / `BlockEntity` JSON | work and researcher `MatchCandidate` records |
| teams | `KeyValueTextInputFormat`, all normalized paths | work key / team records | teams, papers, pairs |
| graph export | `KeyValueTextInputFormat`, normalized and derived paths | `kind|stableID` / JSON | JSON-only kind partitions |

All jobs use the configured reducer count and Hadoop hash partitioning. Mapper and reducer intermediates use Gzip when `compression` is true. Final files are `schema_version=1/kind=<kind>/part-*` JSON payloads without tab keys; tab key/value data is intermediate only.

Exact indexing canonicalizes DOI, arXiv, OpenAlex, Semantic Scholar, ORCID, and supported namespaces. Each identifier retains bounded lexicographically smallest structured references, records observed and excluded counts, and marks contradictory bibliographic signatures as conflicts. This is collision evidence only and never an identity decision.

Blocking retains lexicographically smallest references independent of arrival order. Candidate IDs can occur through multiple blocks; multiplicity is evidence and does not merge researchers. Candidate features are name similarity, initial similarity, title similarity, year distance, year agreement, venue overlap, affiliation overlap, coauthor Jaccard, same-source. Missing year distance is `-1`; agreement is `0` unless both years exist and agree. Empty title similarity is `0`.

Author context is capped by `maxTeamSize` before shuffle. Context exclusions and oversized blocks are versioned provenance reports. Team export preserves every retained work and author-paper row, and streams the complete n*(n-1)/2 pair set for every retained team; `maxTeamSize` is warning-only for pair generation and `PAIR_EXCLUDED` remains zero for retained teams.

DBLP uses the split-aware reader with a bounded lexical scan from each split prefix. External whole-file JSON input is unsplittable and reads from byte zero; this bounds memory and supports exact hashing but is slower for large files. Whole-file Gzip inputs are unsupported. `Phase4LocalMain` is a local launcher; `Phase4Main` is the packaged sealed-config entry point. The verified Phase 4 bundle is intended for local or YARN execution through the approved Hadoop runner; S3/YARN execution is an operational deployment path and is not claimed as executed here.

Portable tests do not start Hadoop. The actual gate invokes deployable `Phase4Main` from the verified bundle with a sealed configuration, then validates job statuses, counters, JSON kind directories, provenance, bounds, and expected source coverage. `Phase4LocalIntegrationMain` remains an additional local development harness.

The bounded candidate repair harness is `Phase4RepairCandidateMain <fixture> <output> <reducers> <gzip:true|false> <maxBlockSize> <maxRecords> <maxInputBytes> <runId> <snapshot> <featureVersion> <policyVersion>`. The fixture contains key/tab/`BlockEntity` JSON values. It checks fixture byte bounds, sets explicit local framework/run metadata, configures mapper and output Gzip codecs, runs the real candidate mapper, partitioner, shuffle and `CandidateReducerV2`, and refuses an existing output path. Candidate retention is independent of value arrival order: nested JSON object keys are canonicalized, only typed `provenance.runId` is normalized for stable fingerprints, full canonical variants are retained internally, and the representative is selected by `(stableCanonical, fullCanonical)` ordering. Exact duplicate counts, observation counts, conflict fingerprints and stable variant references are carried into candidate provenance. Conflicting variants also emit bounded, versioned `block-report:variant` records containing the stable canonical record, structured full `BlockEntity`, and typed provenance. The production reducer uses the existing `phase4.maxRecords` as both observation and unique-variant bound and fails closed on overflow. `PublicationTeamExpander` streams all n*(n-1)/2 pairs through an iterator; `maxTeamSize` is an oversized warning threshold and does not suppress retained-paper pairs.

Wire types: Hadoop counters and large count, excluded, total, retained, and observed fields are emitted as decimal JSON strings; Spark consumers must parse them as Long. Summary aggregate counters are numeric JSON values. Venue overlap is token Jaccard over normalized venue IDs; affiliation and coauthor overlaps use corresponding normalized token sets.

External normalization rejects carry explicit versioned reason codes. Missing identifiers increment `MISSING_KEY`; malformed JSON, missing required non-identifier fields, per-record schema failures, and unsupported sources increment `SCHEMA_FAILURE`. Each rejected record increments exactly one classification counter, including whole-envelope parse failures and per-record rejects in mixed envelopes.
