"""Offline assertions for the v3 prompt/validator contract."""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

try:
    from .phase5_real_adjudication import prompt_for, read_requests, validate_events, validate_reason_codes
except ImportError:
    from phase5_real_adjudication import prompt_for, read_requests, validate_events, validate_reason_codes


class V3ReasonContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.request = {
            "candidateId": "candidate:test",
            "entityType": "Researcher",
            "sourceId": "mention:aa",
            "targetId": "mention:ab",
            "features": {"nameSimilarity": 0.9, "coauthorJaccard": 0.0},
            "sourceEvidence": {
                "mention.mention:aa.name": "Alpha",
                "mention.mention:ab.name": "Alpha",
            },
            "evidenceRefs": [
                "mention.mention:aa.name",
                "mention.mention:ab.name",
                "mention.mention:a.name",
            ],
        }

    def response(self, refs: list[str]) -> dict:
        return {
            "candidateId": self.request["candidateId"],
            "sourceId": self.request["sourceId"],
            "targetId": self.request["targetId"],
            "decision": "accept",
            "confidence": 0.9,
            "reasonCodes": ["name_match"],
            "evidenceRefs": refs,
        }

    def test_exact_endpoint_field_and_nonempty_value(self) -> None:
        validate_reason_codes(self.response(["mention.mention:aa.name", "mention.mention:ab.name"]), self.request)
        with self.assertRaises(SystemExit):
            validate_reason_codes(self.response(["mention.mention:a.name", "mention.mention:ab.name"]), self.request)
        empty = copy.deepcopy(self.request)
        empty["sourceEvidence"]["mention.mention:aa.name"] = ""
        with self.assertRaises(SystemExit):
            validate_reason_codes(self.response(["mention.mention:aa.name", "mention.mention:ab.name"]), empty)

    def test_bibliographic_agreement_requires_title_and_year(self) -> None:
        request = copy.deepcopy(self.request)
        request["features"] = {"titleSimilarity": 0.9, "yearAgreement": 0}
        request["sourceEvidence"].update({
            "mention.mention:aa.title": "A",
            "mention.mention:ab.title": "A",
            "mention.mention:aa.year": "2000",
            "mention.mention:ab.year": "2000",
        })
        response = self.response([
            "mention.mention:aa.title", "mention.mention:ab.title",
            "mention.mention:aa.year", "mention.mention:ab.year",
        ])
        response["reasonCodes"] = ["bibliographic_agreement"]
        with self.assertRaises(SystemExit):
            validate_reason_codes(response, request)

    def test_prompt_states_the_validator_bibliographic_and_predicate(self) -> None:
        prompt = prompt_for([self.request])
        required = "only when BOTH title similarity >= 0.8 AND yearAgreement > 0"
        self.assertIn(required, prompt)
        self.assertNotIn("title similarity >= 0.8 and/or yearAgreement > 0", prompt)

    def test_request_candidate_ids_must_be_unique_and_nonempty(self) -> None:
        row = copy.deepcopy(self.request)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "requests.jsonl"
            path.write_text(json.dumps(row) + "\n" + json.dumps(row) + "\n", encoding="utf-8")
            with self.assertRaises(SystemExit):
                read_requests(path)
            row["candidateId"] = "  "
            path.write_text(json.dumps(row) + "\n", encoding="utf-8")
            with self.assertRaises(SystemExit):
                read_requests(path)

    def test_response_batch_requires_order_and_rejects_bool_confidence(self) -> None:
        requests = [
            {"candidateId": "A", "entityType": "Researcher", "sourceId": "s:A", "targetId": "t:A", "features": {}, "sourceEvidence": {}, "evidenceRefs": []},
            {"candidateId": "B", "entityType": "Researcher", "sourceId": "s:B", "targetId": "t:B", "features": {}, "sourceEvidence": {}, "evidenceRefs": []},
        ]
        def response(row, confidence=0.4):
            return {"candidateId": row["candidateId"], "sourceId": row["sourceId"], "targetId": row["targetId"], "decision": "abstain", "confidence": confidence, "reasonCodes": ["insufficient_evidence"], "evidenceRefs": []}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            request_path, events_path, output_path = root / "requests.jsonl", root / "events.jsonl", root / "output.json"
            request_path.write_text("".join(json.dumps(row) + "\n" for row in requests), encoding="utf-8")
            def run(rows):
                event = {"item": {"type": "agent_message", "text": json.dumps(rows)}}
                events_path.write_text(json.dumps(event) + "\n", encoding="utf-8")
                with self.assertRaises(SystemExit):
                    validate_events(SimpleNamespace(requests=request_path, events=events_path, output=output_path))
                self.assertFalse(output_path.exists())
            run([response(requests[1]), response(requests[0])])
            run([response(requests[0], True), response(requests[1])])


if __name__ == "__main__":
    unittest.main()
