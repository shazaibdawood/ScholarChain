# Phase 9 local runtime guide

This page describes the repository's local Phase 9 runtime candidate. It does not change the course requirements in the Phase 9 section of [README.md](../README.md). Local implementation and validation receipts are owned by the Phase 9 run record; this page is design and reproduction guidance, not a test report or acceptance decision.

## Runtime shape

The source tree implements nine named RAG responsibilities followed by a required audit boundary (ten responsibilities in total):

1. `QueryPlannerAgent` maps question text to a typed `QueryPlan`.
2. `ResearcherResolverAgent` reads candidate identities while preserving unresolved and ambiguous outcomes.
3. `CollaborationMetricsAgent` reads and ranks stored metrics.
4. `PathFinderAgent` requests direct collaborators and bounded path searches.
5. `CommunityAnalystAgent` reads community/component and bridge evidence.
6. `SemanticContextAgent` optionally retrieves descriptive context through the accepted semantic retrieval path.
7. `EvidenceBuilderAgent` assembles typed evidence and explicit missing-evidence entries.
8. `AnswerSynthesisAgent` selects supplied fact IDs; factual text is rendered from typed facts.
9. `ClaimVerificationAgent` checks claims against the evidence bundle.
10. The workflow appends a `RuntimeAuditRecord` and reads it back before returning an answer or abstention.

`modules/core` owns shared query, metric, evidence, claim and audit records. `modules/storage` owns read ports, bounded graph traversal and local audit persistence. `modules/rag` composes those ports and owns planning, synthesis, grounding and verification. The dependency direction is core contracts → storage adapters/ports → RAG composition; services are not part of this local Phase 9 workflow. See [the runtime contract notes](agent-runs/phase-09/local-20261116/contracts.md) and [the implementation source](../modules/rag/src/main/scala/edu/uic/scholarchain/rag/RuntimeWorkflow.scala).

## Model contracts and limits

Prompt text and strict schemas are versioned separately: [planner prompt](../prompts/runtime/query-planner-v1.md), [planner schema](../prompts/schemas/query-plan-v1.json), [synthesis prompt](../prompts/runtime/answer-synthesis-v1.md), and [synthesis schema](../prompts/schemas/answer-fact-selection-v1.json). The reviewed prompt text is also embedded in `RuntimePromptCatalog` for runtime use. Contract identifiers are `query-planner/v1` with `query-plan-json/v1`, and `answer-synthesis/v1` with `answer-fact-selection/v1`. `BoundedJsonModelStage` rejects non-object, malformed, missing-field, unknown-field and schema-invalid output; it applies input/output/token limits, bounded attempts, a deadline and a shared concurrency cap. Provider-reported token usage and served model ID remain optional. Missing usage is recorded as unknown.

The planner may emit only the typed `QueryOperation` and metric enums. It does not produce executable database queries. The workflow currently declines unsupported multi-filter requests, graph operations combined with topic/institution/venue filters, and filters without a supported ranking operation. Graph operations require a time window; a configured default is disclosed in the answer. Rankings preserve metric identity and stored rank ordering, with researcher ID as the deterministic tie-breaker. Distinct coauthors, coauthor occurrences, weighted degree, maximum team size, average team size and bridge score remain separate metrics.

Neptune traversal uses fixed parameterized researcher/adjacency templates, bounded paging, deterministic breadth-first search and explicit expansion/depth/deadline limits. A direct edge proves a one-hop shortest path. A longer globally-shortest claim, or a no-path result, requires complete source coverage and exhausted search; the local accepted producer subset does not establish global coverage. Candidate paths and semantic text are not shortest-path proof. Truncated, partial, missing and failed reads remain distinct outcomes. Semantic retrieval routes only across the five accepted Phase 8 index definitions; the query text cannot choose an index or filter. Retrieved descriptions remain untrusted context.

Audit records include request/trace/query identifiers, plan, resolved IDs, evidence IDs, metric bindings, graph run, prompt/model versions, available usage, measured latency, stage outcomes, verification/disposition and answer hash. The local audit adapter uses a bounded file write with atomic publication and exact readback. It is not DynamoDB or a live cloud audit implementation. An audit append/readback failure suppresses the answer result.

## Reproduction

Run commands from the repository root in PowerShell. Each check runner requires a fresh label and refuses to overwrite its output directory. These are the authorized local check entry points; use their scoped task names rather than invoking AWS or paid services.

```powershell
.\scripts\phase9-build\run-local-check.ps1 -Task 'core/test' -Label fresh-core
.\scripts\phase9-build\run-local-check.ps1 -Task 'storage/test' -Label fresh-storage
.\scripts\phase9-build\run-local-check.ps1 -Task 'rag/test' -Label fresh-rag
.\scripts\phase9-build\run-local-check.ps1 -Task 'root/Test/testOnly edu.uic.scholarchain.rag.Phase9IntegrationSuite' -Label fresh-integration
.\scripts\phase9-build\run-local-check.ps1 -Task 'root/Test/runMain edu.uic.scholarchain.rag.Phase9Benchmark' -Label fresh-benchmark
.\scripts\phase9-build\run-local-check.ps1 -Task 'storage/StorageAwsContract/compile' -Label fresh-aws-contract-compile
```

The AWS contract task is an offline compile-only target and does not execute cloud calls. The full integration and benchmark tasks are wrapped with the repository's fixture/build runner; inspect generated receipts for exact scope and status. The benchmark fixture has versioned expectations, but scripted providers do not measure language understanding or answer quality. A first frozen expectation set was invalidated before scoring; only a separately frozen complete version may be used. Human quality labels remain pending. Format only the current Phase 9 Scala change set with `scripts/phase9-build/format-source-files.ps1 -Label fresh`; the helper explicitly excludes the preexisting Phase 4 adversarial-suite modification. Formatting is not test evidence.

## Evidence and limitations

The current accepted producer fixture contains 14 researcher records, all unresolved, conflicting or fallback decisions. Exact-name matching does not promote them to confirmed identities, so this fixture can demonstrate truthful uncertainty, not identity quality. Some supported synthetic examples are explicitly synthetic. Average team size is absent from the accepted producer data and must remain missing; maximum team size is distinct from a researcher's maximum coauthors metric. Metrics requiring topic/institution/venue scopes without a matching stored scope fail closed.

Use the run-specific test-results and HANDOFF receipts for actual status; this design guide does not itself assert pass/fail or acceptance. The installed Ollama model is embedding-only (`nomic-embed-text`); injected/scripted provider behavior establishes contract behavior only, not genuine language-model quality. Served worker/runtime model identities are unverified when the host does not expose them.

Phase 9 local work does not discharge the outstanding Phase 6 eleven-job EMR and instructor-sequencing gate, Phase 7 live AWS validation, or Phase 8 live ingestion/evaluation (at least 10,000 meaningful vectors, or genuine instructor approval for a smaller corpus, plus readback, performance, counts, cost and separately approved cleanup). No live cloud correctness, performance or cost claim follows from this local guide.

The orchestrator's run-specific handoff, exact test receipts, independent review and unsigned human gate belong under [`docs/agent-runs/phase-09/local-20261116/`](agent-runs/phase-09/local-20261116/). Those records, when completed, govern reported status; this design guide does not substitute for them.
