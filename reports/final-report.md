# ScholarChain — partial final report

**Submission update:** the public repository and final narrated video's [Google Drive link](https://drive.google.com/file/d/1PJkL6yrJaeJwbA6sQLPQJ83MyyGlawU-/view) are attached to Teams Course project. Fresh UI verification showed **Turned in — November 30, 2026 at 6:40 PM**. Drive permission readback confirms Anyone with the link, Viewer, without search discovery. See [the final receipt](../submission/evidence/final-submission-receipt.public-safe.json); earlier 4:01 PM statements below refer to the original submission. This receipt is not a grade or acceptance of full project completion.

**Status: partial implementation and partial AWS demonstration.** This report describes verified work and current limits; it is not a claim of full project completion or final submission receipt.

**Final AWS and video update:** one actual Fargate task completed the bounded graph/vector/model query. Its owned CloudWatch application summary reports Answered, four internally verified claims, PRISMA context, two model trace references, HTTP 200 query/evidence and matching response/readback hashes, in 75.744 seconds. Both pinned containers exited zero and the task reached STOPPED. See [the retained public proof](../submission/evidence/aws-real-query.public-safe.json). The full cloud response bytes were not exported; the model-container log readback was unavailable. This is a self-contained 24-paper query on AWS, not Neptune/S3 Vectors integration or full-scale completion. Execution used standing human fast-track authorization and Root technical plan review; separate personal review of this actual plan is not claimed. Conditional cost is $24.52 with prior reserves retained; actual gross billing remains unknown. The [final narrated video](../demo/ScholarChain-final-narrated.mp4) uses all eleven supplied voice recordings and appends the archived AWS proof. Historical statements below describe the earlier checkpoints; this update supersedes their absence-of-AWS-query and narration-pending statements.

**Student:** Shazaib Dawood (sdawo2@uic.edu), solo submission. The student is the sole student contributor and accepts 100% responsibility for project direction, decisions, review, and narration. This does not claim authorship of professor-provided assignment or starter material, upstream code, or dependencies. The course project builds on the upstream public ScholarChain repository, credited at https://github.com/0x1DOCD00D/ScholarChain; existing licenses are preserved. AI tools assisted implementation and audit; they are not human team members.
### Individual contribution table

The student is the sole student contributor and remains responsible for the project. This table assigns responsibility and credit; it does not claim that every line of code was handwritten or estimate labor percentages.

| Area required by the README | Student contribution and accountability | AI / agent assistance and limits |
|---|---|---|
| Architecture | Set the project goals, system boundaries, evidence standards, risk limits, and final design decisions. | Assisted with design alternatives, code, and audits; no claim that every planned backend or workflow is operational. |
| Prompting | Supplied objectives, constraints, task direction, and acceptance criteria; reviewed and selected final task instructions. | Drafted or refined implementation and analysis prompts. The public source does not contain a complete prompt archive. |
| Ratification | Retains human decision authority and made explicitly recorded decisions. Ratification is claimed only where a human record exists; the inactive Phase 1 policy is not represented as ratified. | Offered recommendations and prepared records; tools cannot ratify, approve deployment, or substitute for professor decisions. |
| Implementation review | Reviewed work and evidence, directed corrections and scope changes, and owns the submission decisions. | Assisted implementation and bounded checks. This report does not attribute all source lines to the student or claim full independent review of every phase. |
| Datasets | Chose and constrained data scope; reviewed source and licensing evidence and the resulting quality/fit limitations. | Assisted with acquisition, parsing, manifests, and bounded analyses. Full integration of every designed dataset is not claimed. |
| Experiments | Set run boundaries and stop decisions; reviewed the bounded AWS and local results and their limitations. | Assisted with scripts, execution, measurements, and structural audits. No unsupported quality or scaling results are claimed. |
| Documentation | Directed and reviewed the final report, evidence index, and release materials; owns the accuracy of submitted claims. | Assisted with drafting, synthesis, and link/hash preparation. Human review remains the student's responsibility. |
| Demonstration | Responsible for the final presentation and narration. Evidence-viewer screen footage and a captioned silent backup are captured and published; recorded human narration remains pending. | Assisted with the scene plan and evidence viewer; no generated or staged footage is presented as a real execution. |

**Manual-versus-agent disclosure.** The student manually supplied scope, priorities, constraints, risk decisions, human review, and release accountability. AI assistants contributed implementation, analysis, checks, evidence aggregation, and documentation support under that direction. Available records do not provide a complete task-by-task authorship or time ledger, so no human/AI work-share percentage is asserted. AI tools are not listed as team members.

**Submission deadline:** November 30, 2026, 8:00 PM CST, as subsequently confirmed by the student and displayed in the assignment UI. An earlier instructor post stated 6 PM; the repository URL was submitted before both times. The designated Microsoft Teams Course project assignment shows Turned in with the public repository URL attached. The receipt displays November 30, 2026, at 4:01 PM; the timezone is not labeled. The URL submission is verified; a grade or professor acceptance is not. See the [public-safe receipt summary](../submission/evidence/teams-submission-summary.public-safe.v01.json).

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

The student directed and reviewed the work. Plan31 is the designated final execution attempt. Verified records show all seven application-image ECR publications/readbacks passed, Terraform apply succeeded, and post-state inventory verified 204 resources at state serial 349. The first runtime attempt stopped during output discovery because a required Terraform output was unavailable; it made no ECS or RunTask call. After correcting the output-read working directory only, one RunTask used the same approved task definition and verification image. The container exited 0 and emitted health 200, readiness 200, unauthenticated metrics 401, and authenticated metrics 200 before defensive stop; the task reached STOPPED. The first-attempt refusal remains preserved. The controller result remains REFUSED_OR_INCOMPLETE because its status parser omitted AWS DEPROVISIONING, despite the direct task and log evidence. This is a bounded synthetic health/auth smoke test, not an integrated query or continuously running service.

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

The bounded local query now runs this flow with actual model inference: planner, name-based resolution, graph metrics, semantic retrieval, evidence construction, synthesis and claim verification all succeeded. The first successful call took 67.174 seconds over 24 real Crossref papers and returned three verified distinct-coauthor-count claims plus real PRISMA 2020 paper context. Independent checks recomputed 25 coauthors for each returned researcher (Steve McDonald, Joanne E McKenzie and Asbjørn Hróbjartsson), validated the text/hash and exact evidence readback, and bound both actual Ollama model traces and their token usage. MiniLM performs real vector retrieval; llama3.2:1b plans the request and selects evidence through short aliases mapped back to full evidence IDs. The application renders deterministic fact text. This is a bounded local demonstration, not AWS graph/vector-store integration or a human-rated answer-quality evaluation. The successful repeat is shown in the [actual query video segment](../demo/live-query-video-receipt.json).

## 13. Service and API

A saved local Docker probe ran with networking disabled: health and readiness returned 200; unauthenticated metrics returned 401; authenticated metrics returned 200. This is local model-free contract evidence. It is not a deployed ECS service or live application query. See the [Phase10 local notes](../docs/phase10-local.md).

## 14. Infrastructure and Plan31

Plan31 produced seven application-image publications/readbacks across seven ECR repositories, with no operator image. Terraform apply succeeded: 3 resources added, 1 changed, and 3 destroyed. The post-state inventory verified 204 resources at serial 349. See the [public-safe Plan31 progress summary](../submission/evidence/plan31-progress.public-safe.v01.json). After the initial output-discovery refusal, one RunTask was submitted using the same approved task and image after correcting only the output-read working directory. Direct task/log evidence records exit 0 and HTTP health/readiness 200, unauthorized metrics 401, and authorized metrics 200 before defensive stop; final task status was STOPPED. The controller reports REFUSED_OR_INCOMPLETE because its status whitelist omitted DEPROVISIONING; that incident is preserved and not treated as application failure. This supports a bounded AWS synthetic health/auth smoke test only. It is not an integrated query, a continuously running service, or model inference. See [public-safe AWS smoke-test projection](../submission/evidence/aws-synthetic-health.public-safe.v01.json).

## 15. Build, deployment, and reproduction

The working query source is public at commit 79856ba14ba42811c742aad317b228a5a3b1dd34. A clean fresh clone passed `sbt compile` with JDK 17.0.20.1, sbt 1.11.7 and Scala 3.7.4: seven modules, 106 Scala and four Java sources, zero compiler errors or warnings. The network-disabled Docker invocation used the pinned cached toolchain, read-only source and separate writable build output; Docker wall time was 458.4 seconds and sbt reported 249 seconds. Tests and full check were not run. See [the actual compile summary](../submission/evidence/working-source-compile.public-safe.json) and [log](../submission/evidence/working-source-compile.log). Subsequent changes through bbe3a89 were documentation-only; a Git diff over modules, prompts, build.sbt and project confirmed unchanged compilation inputs. [Portable execution instructions](../demo/standalone-query/README.md) provide a downloadable application image, pinned model setup, exact question and selftest. The image recipe alone is not a clean source-build recipe. Earlier checkpoint 671d7bb separately passed its own compile; historical qualification at the older source revision records 731/731 checks and 13 model-free probe groups. Those historical checks are not relabeled as tests of the changed source.

## 16. Security

The design emphasizes least privilege, secret separation, bounded operations, and human review. Public evidence should omit credentials, private filesystem paths, private histories, and raw evaluator materials. Documented safeguards are not presented as proof of effective runtime enforcement.

## 17. Elasticity

A separate real local Spark attempt over 676 DBLP records reached two active executors and 2,396 completed tasks with zero failed tasks in its intermediate UI snapshot. [The sanitized counters](../submission/evidence/spark-executor-intermediate.public-safe.json) include input and shuffle bytes. This establishes distributed execution activity only; it does not establish a completed pipeline or elastic scaling. Source-name identity remains heuristic.

The project calls for synchronized scale-out and scale-in evidence, including latency, throughput, errors, recovery, and cost. No verified elasticity series is included here; Hadoop job success is not a scaling result.

## 18. Retrieval and answer evaluation

The successful [bounded local query evidence package](../demo/query-positive-08/README.md) publishes its exact request, response and byte-identical evidence readback, a 14-check independent validation, and allowlisted actual model invocation metadata. Both model calls returned HTTP 200 with positive token counts; aliases map to the exact cited evidence IDs. All three deterministic counts match independently recomputed source metrics and the cited semantic text resolves to the real PRISMA DOI. This is one case, not a general accuracy or human-quality estimate.

A fresh local CPU run generated 10,000 actual 384-dimensional normalized MiniLM vectors from distinct DBLP title/author/year metadata texts. All unique IDs, text hashes, finite dimensions and ten shard hashes passed verification. Six exact-title/paraphrase smoke probes ranked their expected record first; the portable CLI independently embedded a real question and searched the full corpus. This is smoke evidence rather than human-rated quality, and is neither S3 Vectors ingestion nor abstract embedding. The [portable bundle and actual receipts](../demo/vectors-10k/README.md) are publicly downloadable. Eight inputs reached the model's 256-token truncation limit.

The human-reported process is that humans reviewed first and GPT checked afterward. A structural audit now confirms that both supplied post-GPT CSVs bind to all 62 frozen packet cases and candidate IDs; their labels agree across 62/62 cases. Each file contains 17 zero, 2 one, 4 two, and 39 unknown ratings. This is file agreement only, not independent-human reliability. The mapping has 16 ambiguities; 44 cases lack an observed rank, while 18 have one or more. Those gaps prevent a complete relevance reduction. The supplied metadata describes AI-generated repeat reviews and does not disprove the earlier reported human pass. Original pre-GPT files are unavailable, so judgment changes remain unverified. The November 21 ratings-pending entry is preserved as an earlier record. These relevance files do not evaluate generated-answer quality, which remains pending. Raw rating and evaluator materials are not included; see the [public-safe structural summary](../submission/evidence/relevance-structure-summary.public-safe.v01.json).

## 19. Factory evaluation

Local qualification verifies bounded checks, not population rates of agent acceptance, ownership violations, interventions, or repair iterations. The [local evaluation notes](../docs/phase16-local-evaluation.md) give the supported scope.

## 20. Cost

The gross-before-credit cap is $25; actual cumulative gross billing and final invoice remain unknown. A single estimated Cost Explorer response for November reports $4.768216688 usage before credits and -$4.7682168482 credits. The response has no authoritative ingestion cutoff and recent charges may lag; it is not a final invoice or reliable gross total. The $0.01 request charge is known; the conditional model context is now $23.37 after that request, not incurred project cost or authorization. The earlier $23.36 figure predates it. Plan30 66-cent lifecycle proxy remains bounded. No remaining balance is inferred. See [public-safe cost observation](../submission/evidence/cost-observation.public-safe.v01.json) and [Cost Explorer pricing](https://aws.amazon.com/aws-cost-management/aws-cost-explorer/pricing/).

## 21. Execution boundary

Plan30 produced Hadoop outputs, but Spark was not submitted. The data-fit limits prevented claiming completion of the integrated graph pipeline. Plan31 ECR publication and Terraform apply are verified. One bounded AWS runtime smoke-test task completed with the recorded health/auth statuses and then stopped. A separate integrated local graph/vector/model query and browser repeat succeeded; a persistent AWS query service is not established.

## 22. Validity

This report combines a bounded AWS Hadoop run, historical local cohorts, local qualification, fresh-clone compilation, a genuine bounded local graph/vector/model query, and user-reported relevance provenance. Their denominators and scopes differ. Gross billing and generated-answer ratings remain unknown/pending. Infrastructure apply and a bounded AWS runtime health/auth smoke test are verified; persistent AWS query service evidence remains absent.

## 23. Limitations

There is no Plan30 Spark result, full-scale integrated pipeline, persistent AWS application service, measured successful elasticity, generated-answer-quality rating, or reconciled invoice. Integrated model inference is now demonstrated locally over 24 real papers, with deterministic metric and source checks; it is not a full-scale cloud result. Plan31 ECR publication and infrastructure apply succeeded; one bounded AWS synthetic health/auth smoke test passed before the task stopped.

## 24. Lessons

Bind each claim to its source and scope. A local check is not a deployment; a plan is not an apply; an emission counter is not another metric; and a lifecycle estimate is not an invoice. Preserve historical evaluation records while stating what their provenance does and does not establish.

## 25. Reproduction and cleanup

Clone the public repository and follow the [README setup and run instructions](../README.md). The bounded compile is recorded above; tests and full check are not claimed. Plan30 cluster termination is verified, but account-wide resource absence, final billing, and cleanup closure are not. Retained artifacts remain subject to their recorded retention deadline.

## D03 phase evidence and release handoff

The [public-safe course-phase index](D03-PHASE-STATUS-PROVENANCE-INDEX.v04.md) summarizes selected phase status and source hashes. It is not a complete archive of prompts, role reports, human gates, repairs, or commits. Missing records are called out rather than inferred.

## Submission and video status

The public repository URL was turned in through the designated Teams Course project assignment at the displayed time of 4:01 PM on November 30, 2026 (timezone not labeled). This is a submission receipt, not a grade or full-project acceptance. The latest intended pre-deadline revision is identifiable in GitHub history. A captioned silent backup video is published in [demo/](../demo/README.md). It shows recorded evidence-viewer scenes, not live cloud console footage; the student's narration remains pending.
