# ScholarChain — partial final report candidate v03

**Status: partial implementation and partial AWS demonstration.** This report describes verified work and current limits; it is not a claim of full project completion or final submission receipt.

**Student:** Shazaib Dawood (sdawo2@uic.edu), solo submission. The student is the sole student contributor and accepts 100% responsibility for project direction, decisions, review, and narration. This does not claim authorship of professor-provided assignment or starter material, upstream code, or dependencies. The course project builds on the upstream public ScholarChain repository, credited at https://github.com/0x1DOCD00D/ScholarChain; existing licenses are preserved. AI tools assisted implementation and audit; they are not human team members.

**Deadline:** November 30, 2026, 6:00 PM CST. The repository URL must be submitted in the designated Microsoft Teams Project-Assignments response. No assignment receipt is claimed.

## 1. Problem and motivation

ScholarChain explores scholarly collaboration by connecting publication and researcher records, building a temporal coauthorship graph, and returning evidence-backed explanations. It is designed to preserve identity uncertainty and source lineage while making collaboration measures searchable. See the [project README](../README.md).

## 2. Research questions and metrics

The project targets collaboration breadth and team size, direct and indirect coauthorship connections, and researchers who bridge communities. Intended measures include collaborators, repeated work, publication and team size, paths and components, and community bridge measures. These remain research goals; the current AWS evidence does not answer them at scale.

## 3. Data and licensing

DBLP is the required seed; the design supports complementary OpenAlex, ORCID, Crossref, or Semantic Scholar metadata. Dataset manifests should bind the actual snapshot, selection, license, checksum, schema, size, and staleness. The public repository contains schemas and selected fixtures; this report does not infer full multi-source integration from design documents.

## 4. Agentic software factory

The workflow uses an orchestrator, named ownership, scoped edits, deterministic checks, independent review, and human decision gates. It includes legacy Claude role artifacts and Codex instruction/config artifacts; Claude and Codex are interchangeable workflow clients in this project context. The public [ownership map](../docs/agents.md) is design documentation. File presence does not prove active native hook enforcement or full workflow acceptance.

## 5. Ownership and authority

Roles divide implementation, testing, infrastructure, deployment, evaluation, and documentation work. The intent is to keep one writer accountable for each artifact class and require human decisions for sensitive, costly, destructive, or ambiguous actions. Operational enforcement remains distinct from documented policy.

## 6. Human review and repair gates

The student directed and reviewed the work; AI-assisted findings did not authorize infrastructure changes. Plan31 is designated as the final execution attempt and is in progress. The material packet is not approved or applied in this report; the final outcome is pending verified receipts and report refresh.

## 7. Hadoop pipeline

The actual Plan30 AWS run completed nine Hadoop jobs successfully. It processed 10,009 input records and retained 24 artifacts totaling 275,374,878 bytes. Reported counters include 34,335 author-paper emissions and 69,440 pair emissions; pair emissions are not unique edges or entity-resolution candidate volume. The cluster terminated at 17:28:30.672 UTC. The public-safe [Plan30 status summary](../submission/evidence/plan30-status-summary.public-safe.v01.json) contains the selected fields and source-record hashes.

## 8. Entity resolution

A historical reviewed ledger covered 120 Work and 120 Researcher records. It accepted 22 Work and 19 Researcher records, with unresolved cases retained as conflict/fallback rather than relabeled negatives. These are reviewed-cohort coverage counts, not population accuracy or held-out performance. The public [local evaluation notes](../docs/phase16-local-evaluation.md) describe denominator limits.

## 9. Graph analytics

Spark was not submitted in Plan30. No Plan30 Spark graph output or cluster graph metric is claimed. The retained graph decoded to about 3.44 GB, above the 2 GiB bound; the resolver data was about 3.264 GB and 1.95 million records, above its 512 MiB and 1 million-record bounds. The integrated pipeline therefore remains incomplete. The project's [README](../README.md) describes intended graph questions and measures.

## 10. Storage architecture

The design assigns durable raw and curated artifacts to S3, graph traversals to Neptune, keyed operational state to DynamoDB, and semantic retrieval to S3 Vectors. These choices match storage to access pattern. The retained evidence does not establish that every backend was populated and queried in Plan30.

## 11. Vector and optional search

S3 Vectors is intended for semantic context with source pointers; OpenSearch is an optional hot or hybrid search layer. No Plan30 vector readback or OpenSearch comparison is claimed.

## 12. Runtime collaboration analysis

The intended query flow resolves a researcher, retrieves graph and semantic evidence, fuses results, verifies claims, and prepares a cited answer. Local contracts and model-free probes do not demonstrate model-backed inference. Inference and generated-answer-quality evaluation remain pending.

## 13. Service and API

A saved local Docker probe ran with networking disabled: health and readiness returned 200; unauthenticated metrics returned 401; authenticated metrics returned 200. This is local model-free contract evidence. It is not a deployed ECS service or live application query. See the [Phase10 local notes](../docs/phase10-local.md).

## 14. Infrastructure and Plan31

Plan31 is the designated final attempt; its final reviewed plan and execution results are pending. A prior saved plan summary reported 3 creates, 1 update, 3 Terraform cloud deletes, and 200 no-ops. The three deletes were two old EMR alarms and the terminated cluster's scaling policy, not merely local metadata. Refresh this section from the final Plan31 receipt before release. The intended publication scope is seven application images across seven repositories, with a bounded ECS verification only if approved; these are not yet outcome claims here.

## 15. Build, deployment, and reproduction

A fresh anonymous clone of public commit 671d7bbdcf95d8c2e5ca7a6f5d706fcf6c67c56e passed sbt compile offline on JDK 17 and pinned sbt 1.11.7: seven modules, 102 Scala and 4 Java sources, exit code 0 in 136 seconds. Source/build inputs were checked against qualified revision 463d6a7beeee4b522de26031c022d5bb4d80a67a. Tests and sbt check were not run in this compile. See the safe [compile summary](../submission/evidence/public-commit-compile-summary.public-safe.v01.json). Historical local qualification at the earlier revision separately records 731/731 check executions, package evidence, and 13 model-free probe groups.

## 16. Security

The design emphasizes least privilege, secret separation, bounded operations, and human review. Public evidence should omit credentials, private filesystem paths, private histories, and raw evaluator materials. Documented safeguards are not presented as proof of effective runtime enforcement.

## 17. Elasticity

The project calls for synchronized scale-out and scale-in evidence, including latency, throughput, errors, recovery, and cost. No verified elasticity series is included here; Hadoop job success is not a scaling result.

## 18. Retrieval and answer evaluation

The student reports two supplied CSVs of 62 cases each, human-first and GPT-checked for relevance. Original pre-GPT files are unavailable and judgment changes are unverified. The November 21 report's ratings-pending entry remains an earlier record; no case-set mapping is asserted. Relevance judgments are not generated-answer ratings. Generated-answer-quality ratings remain pending, and untouched independent human judgments are not verified. Raw rating and evaluator materials are not included in this public-safe report bundle.

## 19. Factory evaluation

Local qualification verifies bounded checks, not population rates of agent acceptance, ownership violations, interventions, or repair iterations. The [local evaluation notes](../docs/phase16-local-evaluation.md) give the supported scope.

## 20. Cost

The gross-before-credit cap is $25. Actual cumulative gross billing is unknown. The Plan30 66-cent figure is a bounded resource-lifecycle proxy, not the project invoice. The current CloudFormation model's $22.88 is conditional context, not incurred cost or authorization. No total spend is asserted.

## 21. Execution boundary

Plan30 produced Hadoop outputs, but Spark was not submitted. The data-fit limits prevented claiming completion of the integrated graph pipeline. Plan31 remains a separate final attempt whose outcome must be recorded from actual receipts.

## 22. Validity

This report combines a bounded AWS Hadoop run, historical local cohorts, local qualification, fresh-clone compilation, and user-reported relevance provenance. Their denominators and scopes differ. Missing billing, generated-answer ratings, or deployment evidence is unknown or pending, not zero or success.

## 23. Limitations

There is no Plan30 Spark result, full-scale integrated pipeline, verified deployed application, model inference, measured elasticity, generated-answer-quality rating, or reconciled invoice. Plan31 publication and ECS evidence must be added only after verified execution.

## 24. Lessons

Bind each claim to its source and scope. A local check is not a deployment; a plan is not an apply; an emission counter is not another metric; and a lifecycle estimate is not an invoice. Preserve historical evaluation records while stating what their provenance does and does not establish.

## 25. Reproduction and cleanup

Clone the public repository and follow the [README setup and run instructions](../README.md). The bounded compile is recorded above; tests and full check are not claimed. Plan30 cluster termination is verified, but account-wide resource absence, final billing, and cleanup closure are not. Retained artifacts remain subject to their recorded retention deadline.

## Evidence and release handoff

This report is a candidate for reports/final-report.md. Its links target existing public-stage files plus the two safe projections supplied alongside this report under submission/evidence/. Before publication, verify each relative link after staging, refresh Plan31 with actual receipts, and preserve the $25 gross cap. Submit the repository URL in the designated Teams assignment and record the actual receipt. No raw rating/evaluator source or private evidence paths are included.



