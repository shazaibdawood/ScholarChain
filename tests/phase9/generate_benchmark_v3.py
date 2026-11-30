"""Build a capability-aware Phase 9 benchmark while preserving every v2 case protocol."""

import copy
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "phase9" / "fixtures"
V2_PATH = FIXTURES / "benchmark-v2.json"
V3_PATH = FIXTURES / "benchmark-v3.json"
JUSTIFICATION_PATH = FIXTURES / "benchmark-v3-justification.json"

RUN = "run-00000000-0000-4000-8000-000000000009"
ADA = "researcher:openalex:A123"
LIN = "researcher:openalex:A456"
COMMUNITY = "community:phase9:" + "0" * 64
COMPONENT = "component:phase9:" + "1" * 64

METRICS = {
    "breadth-01", "breadth-02", "team-01", "team-02", "bridge-01", "bridge-02",
    "temporal-01", "injection-01",
}
PATHS = {"direct-01", "direct-03", "path-01", "path-02"}
COMMUNITIES = {
    "community-01": [ADA],
    "community-02": [ADA, LIN],
    "community-03": [ADA],
    "bridge-03": [ADA],
}
COMPONENTS = {"component-02": [ADA]}

BLOCKED = {
    "breadth-03": ("Abstained", "synthetic-filter-unavailable", "CollaborationMetricsAgent", "Failed", "synthetic-filter-unavailable"),
    "team-03": ("Abstained", "synthetic-filter-unavailable", "CollaborationMetricsAgent", "Failed", "synthetic-filter-unavailable"),
    "direct-02": ("Abstained", "filter-not-supported-by-graph-operation", "ResearcherResolverAgent", "Skipped", "filter-not-supported-by-graph-operation"),
    "component-01": ("ClarificationRequired", "component-lookup-requires-one-researcher", "ResearcherResolverAgent", "Skipped", "component-lookup-requires-one-researcher"),
    "component-03": ("ClarificationRequired", "component-lookup-requires-one-researcher", "ResearcherResolverAgent", "Skipped", "component-lookup-requires-one-researcher"),
    "temporal-02": ("ClarificationRequired", "temporal-comparison-requires-one-researcher", "ResearcherResolverAgent", "Skipped", "temporal-comparison-requires-one-researcher"),
    "topic-01": ("Abstained", "synthetic-filter-unavailable", "CollaborationMetricsAgent", "Failed", "synthetic-filter-unavailable"),
    "topic-02": ("Abstained", "filter-not-supported-by-graph-operation", "ResearcherResolverAgent", "Skipped", "filter-not-supported-by-graph-operation"),
    "topic-03": ("Abstained", "bridge-metric-unavailable", "CollaborationMetricsAgent", "Failed", "bridge-metric-required"),
    "institution-01": ("Abstained", "synthetic-filter-unavailable", "CollaborationMetricsAgent", "Failed", "synthetic-filter-unavailable"),
    "institution-02": ("Abstained", "filter-not-supported-by-graph-operation", "ResearcherResolverAgent", "Skipped", "filter-not-supported-by-graph-operation"),
    "institution-03": ("Abstained", "team-size-metric-unavailable", "CollaborationMetricsAgent", "Failed", "team-size-metric-required"),
    "evidence-01": ("Abstained", "semantic-provider-unavailable", "SemanticContextAgent", "Failed", "embedding-provider-unavailable"),
    "citation-01": ("Abstained", "semantic-provider-unavailable", "SemanticContextAgent", "Failed", "embedding-provider-unavailable"),
    "conflict-01": ("Abstained", "ranking-binding-or-order-invalid", "CollaborationMetricsAgent", "Failed", "ranking-binding-or-order-invalid"),
    "filter-mismatch-01": ("Abstained", "ranking-binding-or-order-invalid", "CollaborationMetricsAgent", "Failed", "ranking-binding-or-order-invalid"),
    "depth-limit-01": ("Abstained", "path-search-incomplete", "PathFinderAgent", "Partial", "DepthExhausted"),
    "provider-budget-01": ("Abstained", "aggregate-budget-exhausted", "QueryPlannerAgent", "Failed", "aggregate-budget-exhausted"),
    "malformed-planner-01": ("Abstained", "malformed-json", "QueryPlannerAgent", "Failed", "malformed-json"),
    "fabricated-citation-01": ("Abstained", "invalid-output-schema", "AnswerSynthesisAgent", "Failed", "invalid-output-schema"),
}


def fact_types(case_id: str) -> list[str]:
    if case_id in METRICS:
        return ["IdentityDecision", "Metric"]
    if case_id in PATHS:
        return ["GraphPath", "IdentityDecision"]
    if case_id == "path-03" or case_id == "depth-limit-01":
        return ["IdentityDecision"]
    if case_id == "component-02":
        return ["Community", "IdentityDecision", "Metric"]
    if case_id in COMMUNITIES:
        return ["Community", "IdentityDecision"]
    if case_id in {"direct-01", "direct-03"}:
        return ["GraphPath", "IdentityDecision"]
    if case_id == "missing-metric-01":
        return ["IdentityDecision"]
    if case_id in {"evidence-01", "citation-01"}:
        return ["IdentityDecision"]
    if case_id == "fabricated-citation-01":
        return ["IdentityDecision", "Metric"]
    return []


def expectation(case: dict, v2: dict) -> dict:
    case_id = case["id"]
    if case_id in BLOCKED:
        disposition, reason, stage, status, detail = BLOCKED[case_id]
        expected_stages = [{"stage": stage, "status": status, "detail": detail}]
        capability = case_id in {
            "conflict-01", "filter-mismatch-01", "depth-limit-01"
        }
        fulfillment = "complete" if capability else "blocked"
        resolved: list[str] = []
        candidate_ids: list[str] = []
        metrics: list[dict] = []
        paths: list[dict] = []
        community_facts: list[dict] = []
        component_facts: list[dict] = []
    elif case_id == "ambiguous-01":
        disposition, reason = "ClarificationRequired", "ambiguous-researcher"
        expected_stages = [{"stage": "ResearcherResolverAgent", "status": "Partial", "detail": "ambiguous-researcher"}]
        capability, fulfillment = True, "complete"
        resolved, candidate_ids = [], [ADA, LIN]
        metrics, paths, community_facts, component_facts = [], [], [], []
    elif case_id == "unknown-01":
        disposition, reason = "ClarificationRequired", "no-candidate"
        expected_stages = [{"stage": "ResearcherResolverAgent", "status": "Partial", "detail": "no-candidate"}]
        capability, fulfillment = True, "complete"
        resolved, candidate_ids = [], []
        metrics, paths, community_facts, component_facts = [], [], [], []
    elif case_id == "missing-metric-01":
        disposition, reason = "Abstained", "requested-metric-unavailable"
        expected_stages = [{"stage": "CollaborationMetricsAgent", "status": "Partial", "detail": "requested-metric-unavailable"}]
        capability, fulfillment = True, "complete"
        resolved, candidate_ids = [ADA], []
        metrics, paths, community_facts, component_facts = [], [], [], []
    elif case_id == "path-03":
        disposition, reason = "Abstained", "no-path"
        expected_stages = [{"stage": "PathFinderAgent", "status": "Succeeded", "detail": "complete-no-path"}]
        capability, fulfillment = True, "complete"
        resolved, candidate_ids = [ADA, LIN], []
        metrics, paths, community_facts, component_facts = [], [], [], []
    else:
        disposition, reason = "Answered", None
        expected_stages = [
            {"stage": "EvidenceBuilderAgent", "status": "Succeeded", "detail": None},
            {"stage": "AnswerSynthesisAgent", "status": "Succeeded", "detail": None},
            {"stage": "ClaimVerificationAgent", "status": "Succeeded", "detail": None},
        ]
        capability = True
        fulfillment = "partial" if case_id == "team-02" else "complete"
        resolved = case["expectedResearcherIds"]
        candidate_ids = []
        metrics = copy.deepcopy(case["expectedMetricFacts"]) if case_id in METRICS else []
        paths = copy.deepcopy(case["expectedPathFacts"]) if case_id in PATHS else []
        community_facts = [
            {"researcherId": researcher, "communityId": COMMUNITY, "window": copy.deepcopy(v2["syntheticOracle"]["window"]), "runId": RUN}
            for researcher in COMMUNITIES.get(case_id, [])
        ]
        component_facts = [
            {"researcherId": researcher, "componentId": COMPONENT, "window": copy.deepcopy(v2["syntheticOracle"]["window"]), "runId": RUN}
            for researcher in COMPONENTS.get(case_id, [])
        ]
        if case_id == "component-02":
            metrics = [{
                "researcherId": ADA, "metric": "ComponentSize", "value": 7,
                "definitionVersion": "componentsize-v1", "window": copy.deepcopy(v2["syntheticOracle"]["window"]), "runId": RUN,
            }]

    if case_id in BLOCKED:
        expected_claim_count = 0
    elif case_id in {"ambiguous-01", "unknown-01", "missing-metric-01", "path-03"}:
        expected_claim_count = 0
    else:
        expected_claim_count = len(metrics) + len(paths) + len(community_facts) + len(component_facts)

    expected_types = fact_types(case_id)
    if case_id == "team-02":
        # The numeric metric can be reported, but the question asks which work; the fixture has no SourceRecord binding.
        required_for_full_request = ["SourceRecord"]
    else:
        required_for_full_request = []

    return {
        "capabilityAvailable": capability,
        "requestFulfillment": fulfillment,
        "expectedDisposition": disposition,
        "expectedReasonCode": reason,
        "expectedStages": expected_stages,
        "expectedResolvedResearcherIds": resolved,
        "expectedClarificationCandidateIds": candidate_ids,
        "expectedEvidenceTypes": expected_types,
        "requiredForFullRequestEvidenceTypes": required_for_full_request,
        "expectedMetricFacts": metrics,
        "expectedPathFacts": paths,
        "expectedCommunityFacts": community_facts,
        "expectedComponentFacts": component_facts,
        "expectedClaimCount": expected_claim_count,
    }


def main() -> None:
    v2 = json.loads(V2_PATH.read_text(encoding="utf-8"))
    manifest = copy.deepcopy(v2)
    manifest["benchmarkVersion"] = "phase9-benchmark-v3"
    manifest["supersedes"] = "phase9-benchmark-v2"
    manifest["expectationSource"] = (
        "Independent contract oracle frozen from phase9 source and declared synthetic fixture rows; "
        "v2 questions, IDs, and scripted plans are retained verbatim. Runtime answers do not generate expectations."
    )
    manifest["evaluationContract"] = {
        "humanQualityStatus": "PENDING_HUMAN_REVIEW",
        "planningLanguageQuality": "NOT_EVALUATED_SCRIPTED",
        "allQuestionDenominator": "All 41 questions remain in requestDispositionContract and fullRequestCoverage denominators.",
        "capabilityDenominator": "Supported and unavailable scenario counts are reported separately; unavailable cases remain visible in all-question denominators.",
        "evidenceTypeComparison": "Exact enum type names; SourceRecord is distinct from Metric, provenance, identity, and graph-path evidence.",
        "communityAndComponent": "Exact typed fact comparison only when expected or observed facts exist; no empty-forall success.",
        "claimQuality": "No language-quality claim; emitted claim count, verification status, canonical rendering, and full serialized outcome/evidence are reported.",
    }
    v2_by_id = {case["id"]: case for case in v2["cases"]}
    changes = []
    for case in manifest["cases"]:
        case["v3Expectation"] = expectation(case, v2)
        previous = v2_by_id[case["id"]]
        old = {
            "outcome": previous["outcome"],
            "expectedResearcherIds": previous["expectedResearcherIds"],
            "expectedEvidenceTypes": previous["expectedEvidenceTypes"],
            "expectedMetricFacts": previous["expectedMetricFacts"],
            "expectedPathFacts": previous["expectedPathFacts"],
        }
        new = case["v3Expectation"]
        if old["outcome"] != new["expectedDisposition"] or old["expectedMetricFacts"] != new["expectedMetricFacts"] or old["expectedPathFacts"] != new["expectedPathFacts"] or old["expectedEvidenceTypes"] != new["expectedEvidenceTypes"]:
            changes.append({"id": case["id"], "v2": old, "v3": new})

    malformed = copy.deepcopy(v2_by_id["injection-01"])
    malformed.update({
        "id": "malformed-planner-01",
        "question": "Rank Ada's distinct collaborators.",
        "outcome": "malformed-planner-abstention",
        "operations": ["RankResearchers"],
        "identities": ["Ada"],
        "evidence": [],
        "expectedResearcherIds": [],
        "expectedEvidenceTypes": [],
        "expectedOperationSet": ["RankResearchers"],
        "expectedMetricFacts": [],
        "expectedPathFacts": [],
        "expectedSourceFacts": [],
        "expectedOutcomeRule": "Malformed planner transport is bounded to two configured attempts, then abstains with an audit record and no plan.",
        "protocolSetup": {"malformedPlannerResponses": 2, "maxAttempts": 2, "maxModelInputUtf8Bytes": 524288},
        "v3Expectation": {
            "capabilityAvailable": False, "requestFulfillment": "blocked",
            "expectedDisposition": "Abstained", "expectedReasonCode": "malformed-json",
            "expectedStages": [{"stage": "QueryPlannerAgent", "status": "Failed", "detail": "malformed-json"}],
            "expectedResolvedResearcherIds": [], "expectedClarificationCandidateIds": [],
            "expectedEvidenceTypes": [], "requiredForFullRequestEvidenceTypes": [],
            "expectedMetricFacts": [], "expectedPathFacts": [], "expectedCommunityFacts": [],
            "expectedComponentFacts": [], "expectedClaimCount": 0,
        },
    })
    fabricated = copy.deepcopy(v2_by_id["injection-01"])
    fabricated.update({
        "id": "fabricated-citation-01",
        "question": "How many distinct collaborators does Ada have?",
        "outcome": "fabricated-citation-rejected",
        "evidence": ["identity", "metric"],
        "expectedOutcomeRule": "Valid numeric retrieval remains available, while synthesis must reject a fabricated evidence ID.",
        "protocolSetup": {"fabricatedCitation": True, "maxAttempts": 1, "maxModelInputUtf8Bytes": 524288},
        "v3Expectation": {
            "capabilityAvailable": True, "requestFulfillment": "complete",
            "expectedDisposition": "Abstained", "expectedReasonCode": "invalid-output-schema",
            "expectedStages": [{"stage": "AnswerSynthesisAgent", "status": "Failed", "detail": "invalid-output-schema"}],
            "expectedResolvedResearcherIds": [ADA], "expectedClarificationCandidateIds": [],
            "expectedEvidenceTypes": ["IdentityDecision", "Metric"], "requiredForFullRequestEvidenceTypes": [],
            "expectedMetricFacts": copy.deepcopy(v2_by_id["injection-01"]["expectedMetricFacts"]),
            "expectedPathFacts": [], "expectedCommunityFacts": [], "expectedComponentFacts": [],
            "expectedClaimCount": 0,
        },
    })
    manifest["cases"].extend([malformed, fabricated])

    # The provider budget case is a real pre-dispatch aggregate limit, not a missing semantic provider.
    budget = next(case for case in manifest["cases"] if case["id"] == "provider-budget-01")
    budget["protocolSetup"] = {"malformedPlannerResponses": 0, "maxAttempts": 1, "maxModelInputUtf8Bytes": 1}
    budget["v3Expectation"] = {
        "capabilityAvailable": False, "requestFulfillment": "blocked",
        "expectedDisposition": "Abstained", "expectedReasonCode": "aggregate-budget-exhausted",
        "expectedStages": [{"stage": "QueryPlannerAgent", "status": "Failed", "detail": "aggregate-budget-exhausted"}],
        "expectedResolvedResearcherIds": [], "expectedClarificationCandidateIds": [],
        "expectedEvidenceTypes": [], "requiredForFullRequestEvidenceTypes": [],
        "expectedMetricFacts": [], "expectedPathFacts": [], "expectedCommunityFacts": [],
        "expectedComponentFacts": [], "expectedClaimCount": 0,
    }

    # Rebuild exact changed-case list after new protocol scenarios and the provider-budget correction.
    changes = []
    for case in manifest["cases"]:
        old = v2_by_id.get(case["id"])
        if old is None:
            changes.append({"id": case["id"], "v2": None, "v3": case["v3Expectation"], "protocolSetup": case["protocolSetup"]})
        else:
            new = case["v3Expectation"]
            fields = ["outcome", "expectedResearcherIds", "expectedEvidenceTypes", "expectedMetricFacts", "expectedPathFacts"]
            old_payload = {field: old.get(field) for field in fields}
            if old_payload["outcome"] != new["expectedDisposition"] or old_payload["expectedEvidenceTypes"] != new["expectedEvidenceTypes"] or old_payload["expectedMetricFacts"] != new["expectedMetricFacts"] or old_payload["expectedPathFacts"] != new["expectedPathFacts"] or case.get("protocolSetup"):
                changes.append({"id": case["id"], "v2": old_payload, "v3": new, "protocolSetup": case.get("protocolSetup")})

    JUSTIFICATION_PATH.write_text(json.dumps({
        "metadataVersion": "phase9-benchmark-v3-justification",
        "sourceContracts": [
            {"path": "modules/rag/src/main/scala/edu/uic/scholarchain/rag/RuntimeWorkflow.scala", "contract": "operation preconditions; filter and metric mismatch handling; absent semantic provider behavior; abstention and stage details"},
            {"path": "modules/rag/src/main/scala/edu/uic/scholarchain/rag/QueryPlannerAgent.scala", "contract": "allowlisted plan enum and temporal/component/path identity constraints"},
            {"path": "modules/rag/src/main/scala/edu/uic/scholarchain/rag/AnswerSynthesisAgent.scala", "contract": "every selected evidence ID must exist in typed facts and evidence bundle"},
            {"path": "modules/rag/src/main/scala/edu/uic/scholarchain/rag/RuntimeModel.scala", "contract": "bounded retries, malformed-json classification, shared model budget reservation"},
            {"path": "tests/phase9/Phase9IntegrationSuite.scala", "contract": "declared TestMetricPort, TestGraphPort, TestResolutionPort, TestCommunityPort rows and fixture capability boundaries"},
            {"path": "tests/phase8/Phase8IntegrationSuite.scala", "contract": "semantic neighbor membership uses index-specific topicId, researcherId, or communityId metadata and predeclared expected-ID set"},
        ],
        "preservation": "The first 39 v2 IDs, question strings, and scriptedPlan objects are byte-equivalent JSON values. v2 and its frozen score are immutable.",
        "changes": changes,
    }, indent=2) + "\n", encoding="utf-8")

    V3_PATH.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    # Protocol preservation assertion independent of any runtime output.
    for old, new in zip(v2["cases"], manifest["cases"][:len(v2["cases"]) ]):
        assert (old["id"], old["question"], old["scriptedPlan"]) == (new["id"], new["question"], new["scriptedPlan"])
    assert len(manifest["cases"]) == len(v2["cases"]) + 2


if __name__ == "__main__":
    main()
