"""Adversarial offline checks for Phase 5 request/response mapping."""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import unittest


EXPERIMENTS = pathlib.Path(__file__).resolve().parents[2] / "experiments"
sys.path.insert(0, str(EXPERIMENTS))
import phase5_real_adjudication as adjudication  # noqa: E402


class AdjudicationMappingAdversarialTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = pathlib.Path(self.temp.name)
        self.requests_path = self.root / "requests.jsonl"
        self.events_path = self.root / "events.jsonl"
        self.output_path = self.root / "validated.json"
        self.requests = [self.request("A", "source:A", "target:A"), self.request("B", "source:B", "target:B")]

    @staticmethod
    def request(candidate_id: str, source_id: str, target_id: str) -> dict:
        return {
            "candidateId": candidate_id,
            "entityType": "Researcher",
            "sourceId": source_id,
            "targetId": target_id,
            "features": {},
            "sourceEvidence": {},
            "evidenceRefs": [],
        }

    @staticmethod
    def response(request: dict, confidence: int | float = 0.4) -> dict:
        return {
            "candidateId": request["candidateId"],
            "sourceId": request["sourceId"],
            "targetId": request["targetId"],
            "decision": "abstain",
            "confidence": confidence,
            "reasonCodes": ["insufficient_evidence"],
            "evidenceRefs": [],
        }

    def run_validation(self, requests: list[dict], responses: list[dict]) -> None:
        self.requests_path.write_text(
            "".join(json.dumps(row) + "\n" for row in requests), encoding="utf-8"
        )
        event = {"item": {"type": "agent_message", "text": json.dumps(responses)}}
        self.events_path.write_text(json.dumps(event) + "\n", encoding="utf-8")
        args = type("Args", (), {
            "requests": self.requests_path,
            "events": self.events_path,
            "output": self.output_path,
        })()
        adjudication.validate_events(args)

    def test_duplicate_request_ids_with_conflicting_endpoints_are_rejected(self) -> None:
        duplicate_requests = [self.requests[0], self.request("A", "source:other", "target:other")]

        # Prove the input reader rejects duplicate IDs itself. The validation
        # assertion below alone can pass because by_id keeps the last row and
        # the first response then has mismatched endpoints.
        self.requests_path.write_text(
            "".join(json.dumps(row) + "\n" for row in duplicate_requests), encoding="utf-8"
        )
        with self.assertRaises(SystemExit):
            adjudication.read_requests(self.requests_path)

        # Keep the original mismatch case, and also make every response match
        # the last duplicate so endpoint checking cannot mask input handling.
        with self.assertRaises(SystemExit):
            self.run_validation(duplicate_requests, [self.response(row) for row in duplicate_requests])
        self.assertFalse(self.output_path.exists())

        with self.assertRaises(SystemExit):
            self.run_validation(duplicate_requests, [self.response(duplicate_requests[-1]) for _ in duplicate_requests])
        self.assertFalse(self.output_path.exists())

    def test_duplicate_response_id_cannot_omit_unique_request(self) -> None:
        responses = [self.response(self.requests[0]), self.response(self.requests[0])]
        with self.assertRaises(SystemExit):
            self.run_validation(self.requests, responses)
        self.assertFalse(self.output_path.exists())

    def test_responses_must_preserve_request_order(self) -> None:
        responses = [self.response(self.requests[1]), self.response(self.requests[0])]
        with self.assertRaises(SystemExit):
            self.run_validation(self.requests, responses)
        self.assertFalse(self.output_path.exists())

    def test_boolean_confidence_is_not_a_numeric_confidence(self) -> None:
        responses = [self.response(self.requests[0], True), self.response(self.requests[1])]
        with self.assertRaises(SystemExit):
            self.run_validation(self.requests, responses)
        self.assertFalse(self.output_path.exists())

    def test_valid_ordered_abstentions_are_accepted(self) -> None:
        responses = [self.response(row) for row in self.requests]
        self.run_validation(self.requests, responses)
        output = json.loads(self.output_path.read_text(encoding="utf-8"))
        self.assertEqual(output["status"], "validated")
        self.assertEqual([row["candidateId"] for row in output["responses"]], ["A", "B"])


if __name__ == "__main__":
    unittest.main()
