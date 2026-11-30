# ScholarChain project facts

This file is shared project policy, not a runtime capability grant. Ownership and routing are canonical in [docs/agents.md](docs/agents.md); each run supplies its own work order. The human-only protected audit-chat boundary applies to every worker, script, connector, and helper.

ScholarChain is a Scala 3, Hadoop, Spark, AWS, and Graph-RAG scholarly collaboration system. The module boundaries and artifact owners are defined in [docs/agents.md](docs/agents.md); this file contains shared facts only, while per-run instructions belong in work orders.

## Shared laws

- Keep `modules/core` contracts stable and dependency-light; Hadoop and Spark consume core records, storage adapters own cloud SDK boundaries, RAG owns retrieval and evidence bundles, and services own HTTP composition.
- Dependency direction is one-way: `modules/core` may depend only on approved lightweight contracts; `modules/hadoop`, `modules/entity-resolution`, and `modules/spark` consume core; `modules/storage` consumes core and owns cloud adapters; `modules/rag` consumes core, storage ports, and evidence contracts; `modules/services` composes module APIs and must not embed algorithms or infrastructure. No module may reach around its owner or create a reverse dependency.
- Every behavior change has feature tests owned by the changed module owner; cross-module and adversarial tests belong to test-engineer in the designated territories. Hadoop owns its module integration tests. `sbt check` is the repository definition of done; the build is intentionally implemented in Phase 2, so it cannot pass in Phase 1.
- Record provenance for dataset transformations, graph metrics, retrieval evidence, prompt versions, model versions, and runtime claims. Never present an inferred result as a source fact.
- Store secrets in AWS Secrets Manager or approved local placeholders. Never commit credentials or read secret files. All AWS infrastructure is Terraform; undocumented cloud-console mutation is prohibited.
- Human decisions, constitutional ratification, destructive operations, deployment, expensive scale changes, and ambiguous ownership remain human-owned through the orchestrator.

## Model and orchestration policy

The main orchestrator is requested as GPT-6.1 Sol. It uses fresh worker contexts and explicitly requests `gpt-6-luna` for every implementation, validation, and review specialist with medium reasoning; if a requested model is unavailable, stop and report rather than silently substituting; a requested model setting is not runtime proof and must be reported as unverified unless the launcher exposes identity. Specialists use hub-and-spoke routing, never spawn or message other specialists, and return the structured report contract. The protected audit chat is human-only and must never be discovered, accessed, or used for review transfer.

## Control plane

The ownership and lifecycle authority is [docs/agents.md](docs/agents.md). Factory files are prepared by `factory-engineer` and become active only after human ratification and a fresh session. The native Codex authority amendment is a proposal in that document; no native adapter is active in this session. Claude-format files alone do not prove Codex discovery, tool exclusion, or reviewer isolation.

## Import and verification commands

@docs/agents.md

Run `bash .claude/hooks/validate-agent-files.sh` for offline factory declarations and `VALIDATE_AGENT_FILES_MODE=strict bash .claude/hooks/validate-agent-files.sh` after hook executable modes are established. Run `sbt check` for implementation completion once Phase 2 creates the build; focused feature tests supplement that gate. The formatter is `scalafmt`; missing formatting tools must be reported and cannot count as formatting success. No Phase 1 build success is implied. Project prerequisites are Git, Bash, Python 3, and scalafmt for formatting; Phase 2 supplies JVM/sbt/Scala versions.
