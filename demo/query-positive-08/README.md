# Crossref positive case 08

This folder records one measured local positive query against the acquired 24-record Crossref cohort. The runner reported HTTP 200 in 67.174 seconds. The query returned four verified claims: three typed `DistinctCoauthorCount` metric claims and one PRISMA 2020 descriptive-context claim. Each metric is 25 and independently matches the exact-name count recomputed from the Crossref input whose SHA-256 is recorded in `validation.json`. The metric names resolve through the query's IdentityDecision evidence.

The single cited semantic text item resolves to Crossref DOI [10.1136/bmj.n71](https://doi.org/10.1136/bmj.n71); its local text hash, byte count, source proof, and loaded semantic-index hash were checked. The text contains title, authors, year, and DOI metadata, not an abstract, and is marked untrusted descriptive text. One of one cited semantic sources resolved for this case; this is a per-case source check, not a general precision estimate.

The cohort reference independently reports a largest work team of 26 authors for PRISMA 2020. That work yields 325 unique unordered author pairs (`26 choose 2`); the sum of within-work pairs over all 24 cohort records is 390. These graph reference values are separate from the returned distinct-coauthor metric claims.

Both model traces bind by SHA-256 to the actual local provider traces: `ollama-local`, requested and served model `llama3.2:1b`, successful HTTP status, positive token counts, elapsed time, and opaque response hashes. The public model projection omits raw prompts and raw provider response bodies. Its synthesis alias map binds the four wire evidence aliases to the four evidence IDs cited by returned claims. The GET evidence readback matched the persisted response bytes, and the audit receipt matched the stored audit artifact hash and byte count.

## Scope

This is one positive-case integration result (`requestFulfillmentCount` 1 of 1), not an overall acceptance-suite pass, a human answer-quality study, or a full Crossref/DBLP result. Unsupported-query and path-query acceptance remain separate cases. Author links use exact normalized names within this bounded cohort; homonyms are not globally resolved. The source cohort is not a global collaboration graph. `artifact-manifest.json` records hashes and byte counts for the included files.
