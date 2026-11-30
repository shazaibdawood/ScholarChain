"""Create a source-corrected v4 oracle without changing any v3 inputs."""

import copy
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "phase9" / "fixtures"
V3_PATH = FIXTURES / "benchmark-v3.json"
V4_PATH = FIXTURES / "benchmark-v4.json"
JUSTIFICATION_PATH = FIXTURES / "benchmark-v4-justification.json"
ADA = "researcher:openalex:A123"
LIN = "researcher:openalex:A456"


def main() -> None:
    v3 = json.loads(V3_PATH.read_text(encoding="utf-8"))
    manifest = copy.deepcopy(v3)
    manifest["benchmarkVersion"] = "phase9-benchmark-v4"
    manifest["supersedes"] = "phase9-benchmark-v3"
    manifest["expectationSource"] = (
        "Independent source-corrected contract oracle. All 41 v3 questions, IDs, scripted plans, setup, "
        "and numeric expectations are retained; only observed-order-independent metric comparison and four "
        "source-derived preemption/resolution expectations are corrected. Runtime outputs did not generate oracles."
    )
    manifest["evaluationContract"]["fullRequestFulfillment"] = (
        "Only an expected Answered case can satisfy a complete request, and the actual disposition must be Answered. "
        "All 41 remain in the denominator; partial/unavailable and safe abstention cases remain visible separately."
    )
    manifest["evaluationContract"]["metricComparison"] = (
        "Typed JSON values compared recursively with object key order ignored; numeric values, IDs, run, definition, and window remain exact."
    )

    by_id = {case["id"]: case for case in manifest["cases"]}
    corrections = []
    for case in manifest["cases"]:
        case["v4Expectation"] = copy.deepcopy(case["v3Expectation"])

    for case_id in ("evidence-01", "citation-01"):
        expected = by_id[case_id]["v4Expectation"]
        expected["expectedResolvedResearcherIds"] = [ADA]
        corrections.append({
            "id": case_id,
            "correction": "Ada resolves before semantic retrieval fails; preserve the successfully resolved identity in audit expectations.",
            "source": "RuntimeWorkflow.scala resolves named identities before SemanticContext retrieval; these plans request RankResearchers then SemanticContext.",
        })

    depth = by_id["depth-limit-01"]["v4Expectation"]
    depth["expectedResolvedResearcherIds"] = [ADA, LIN]
    corrections.append({
        "id": "depth-limit-01",
        "correction": "Both path endpoints resolve before bounded path search returns DepthExhausted.",
        "source": "RuntimeWorkflow.scala resolves both shortest-path names before PathFinderAgent; PathFinder reports partial DepthExhausted.",
    })

    institution = by_id["institution-03"]["v4Expectation"]
    institution["expectedReasonCode"] = "multiple-filters-unsupported"
    institution["expectedStages"] = [{
        "stage": "ResearcherResolverAgent", "status": "Skipped", "detail": "multiple-filters-unsupported"
    }]
    corrections.append({
        "id": "institution-03",
        "correction": "The multiple-filter guard runs before identity resolution or TeamSize metric-type validation; expect that guard's abstention.",
        "source": "RuntimeWorkflow.scala checks multiFilter first and chooses multiple-filters-unsupported before TeamSize metric handling.",
    })

    JUSTIFICATION_PATH.write_text(json.dumps({
        "metadataVersion": "phase9-benchmark-v4-justification",
        "preservation": "v3 fixture remains unchanged. v4 retains all 41 IDs, question strings, scriptedPlan values, protocolSetup values, and numeric fact expectations.",
        "metricComparatorCorrection": "Metric facts are compared as recursively canonicalized JSON objects. This removes insertion-order sensitivity without changing any expected values or fields.",
        "fulfillmentCorrection": "Full request fulfillment requires both expected and observed Answered disposition. Clarifications, safe abstentions, and blocked requests count only toward contract correctness, not answer fulfillment.",
        "sourceContracts": [
            "modules/rag/src/main/scala/edu/uic/scholarchain/rag/RuntimeWorkflow.scala: staged identity-resolution order, semantic retrieval after resolution, precondition guard order, bounded path-stage outcome.",
            "modules/rag/src/main/scala/edu/uic/scholarchain/rag/RuntimeModel.scala: typed metric evidence fields remain exact independent of JSON object insertion order.",
        ],
        "sourceDerivedExpectationCorrections": corrections,
        "noRuntimeOutputDerivedExpectations": True,
    }, indent=2) + "\n", encoding="utf-8")

    V4_PATH.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    assert len(manifest["cases"]) == 41
    for old, new in zip(v3["cases"], manifest["cases"]):
        assert (old["id"], old["question"], old["scriptedPlan"], old.get("protocolSetup")) == (
            new["id"], new["question"], new["scriptedPlan"], new.get("protocolSetup")
        )


if __name__ == "__main__":
    main()
