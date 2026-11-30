#!/usr/bin/env python3
"""Plain-Python tests for deterministic semantic model-view projection."""
from __future__ import annotations

import importlib.util
import urllib.request
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("local-embedding-smoke.py")
spec = importlib.util.spec_from_file_location("phase8_local_embedding_smoke", SCRIPT)
if spec is None or spec.loader is None:
    raise RuntimeError("Cannot load local embedding smoke utility.")
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


class SemanticProjectionTests(unittest.TestCase):
    def profile(self) -> str:
        topic_id = "topic:openalex-0197c77549d3d78a:f062fb78175e7c9e9d19193a059f6f3f2202d2dd5e91e2a160036da4f0263fc6"
        institution_id = "institution:openalex-fc8b81e5fa25bd74:54f5af8438ff18ddc976031b509078be74ca7fb245a94f2497de352eadc2cd63"
        mention_id = "mention:" + "a" * 64
        return (
            "Derived researcher context (not authoritative metrics): Researcher window metrics: P=3, C=2\n"
            f"Evidence-linked context: Authorship observation state: conflict; topic: Plasma Physics ({topic_id}); "
            f"institution: Argonne National Laboratory ({institution_id}); topic:model-v2; {mention_id}; "
            "source=https://openalex.org/W123\n"
            "Producer state: accepted; uncertainty: producer identity state=conflict; confidence not asserted\n"
            "Evidence relation/key: metrics/researcher:scholarchain:phase6:" + "b" * 64 + "\n"
            "Run provenance: {\"runId\":\"run-secret-machine-id\"}"
        )

    def test_projection_is_deterministic_and_does_not_mutate_authoritative_text(self):
        full = self.profile()
        before = smoke.sha256(full.encode("utf-8"))
        first = smoke.project_semantic_input(full)
        second = smoke.project_semantic_input(full)
        self.assertEqual(first, second)
        self.assertEqual(smoke.sha256(full.encode("utf-8")), before)
        self.assertNotEqual(smoke.sha256(first.encode("utf-8")), before)
        self.assertIn("Derived researcher context", first)
        self.assertNotIn("Evidence relation/key:", first)

    def test_context_labels_and_actual_identity_states_are_retained_without_ids_or_urls(self):
        full = self.profile()
        view = smoke.project_semantic_input(full)
        self.assertIn("Topic: Plasma Physics", view)
        self.assertIn("Institution: Argonne National Laboratory", view)
        self.assertIn("Topic: model-v2", view)
        self.assertIn("Authorship observation state: conflict", view)
        self.assertIn("Producer state: accepted; uncertainty: producer identity state=conflict; confidence not asserted", view)
        for forbidden in (
            "topic:openalex-0197c77549d3d78a:", "institution:openalex-fc8b81e5fa25bd74:",
            "scholarchain:phase6:", "mention:" + "a" * 64, "https://",
        ):
            self.assertNotIn(forbidden, view)
        self.assertIn("topic:openalex-0197c77549d3d78a:", full)
        self.assertIn("https://openalex.org/W123", full)
        self.assertEqual(smoke._clean_model_view("topic:model-v2"), "topic:model-v2")

    def test_path_keeps_status_hops_and_structure_markers_but_not_canonical_ids(self):
        full = (
            "Derived path context (not a shortest-path guarantee): Path status: Found; hops=1\n"
            "Evidence-linked context: Stored producer path researchers (retrieve exact graph path for authority): "
            "researcher:scholarchain:phase6:" + "1" * 64 + " -> researcher:scholarchain:phase6:" + "2" * 64 + "; "
            "Stored producer supporting work IDs: work:scholarchain:phase6:" + "3" * 64 + "\n"
            "Producer state: Found; uncertainty: stored producer path evidence; not a shortest-path guarantee\n"
            "Evidence relation/key: paths/researcher:scholarchain:phase6:" + "1" * 64 + "->researcher:scholarchain:phase6:" + "2" * 64
        )
        original_hash = smoke.sha256(full.encode("utf-8"))
        view = smoke.project_semantic_input(full)
        self.assertEqual(smoke.sha256(full.encode("utf-8")), original_hash)
        self.assertTrue(view.startswith("Derived path context (not a shortest-path guarantee): Path status: Found; hops=1"))
        self.assertIn("Stored producer path researchers", view)
        self.assertIn("Stored producer supporting work IDs", view)
        self.assertNotIn("scholarchain:phase6:", view)

    def test_query_is_exact_passthrough(self):
        query = "magnetic confinement fusion plasma"
        self.assertEqual(smoke.project_semantic_input(query, is_query=True), query)

    def test_long_selected_semantic_text_remains_truncated_at_existing_limit(self):
        tokenizer_path = Path(__file__).resolve().parents[2] / "target/phase8-model/tokenizer.json"
        if not tokenizer_path.is_file():
            self.skipTest("Pinned tokenizer asset is unavailable; no download is attempted by this test.")
        try:
            import tokenizers
        except ImportError:
            self.skipTest("tokenizers package is unavailable; no package installation is attempted by this test.")
        smoke.verify_one(tokenizer_path, next(asset for asset in smoke.ASSETS if asset["path"] == "tokenizer.json"))
        tokenizer = tokenizers.Tokenizer.from_file(str(tokenizer_path))
        tokenizer.no_padding()
        long_text = (
            "Derived researcher semantic profile: " + ("plasma fusion collaboration " * 100) + "\n"
            "Evidence-linked context: Authorship observation state: accepted; topic: Plasma Physics "
            "(topic:openalex-0197c77549d3d78a:f062fb78175e7c9e9d19193a059f6f3f2202d2dd5e91e2a160036da4f0263fc6)\n"
            "Producer state: accepted; uncertainty: source-linked profile\n"
            "Evidence relation/key: metrics/researcher:scholarchain:phase6:deadbeef"
        )
        self.assertLessEqual(len(long_text.encode("utf-8")), smoke.MAX_TEXT_BYTES)
        view = smoke.project_semantic_input(long_text)
        original_full_count, _ = smoke.bounded_tokenization(tokenizer, long_text)
        selected_full_count, encoded = smoke.bounded_tokenization(tokenizer, view)
        self.assertGreater(original_full_count, smoke.MAX_TOKENS)
        self.assertGreater(selected_full_count, smoke.MAX_TOKENS)
        self.assertEqual(len(encoded.ids), smoke.MAX_TOKENS)
        self.assertTrue(selected_full_count > smoke.MAX_TOKENS)  # Runtime receipt therefore marks truncated=True.


class RedirectPolicyTests(unittest.TestCase):
    def redirect(self, source: str, destination: str):
        request = urllib.request.Request(source)
        return smoke._PinnedRedirectHandler().redirect_request(
            request, None, 302, "Found", {"Location": destination}, destination
        )

    def test_allows_pinned_https_hop(self):
        result = self.redirect(
            "https://huggingface.co/model/file", "https://cdn-lfs.huggingface.co/blob"
        )
        self.assertEqual(result.full_url, "https://cdn-lfs.huggingface.co/blob")

    def test_blocks_unapproved_intermediate_even_if_chain_could_return_to_allowlist(self):
        with self.assertRaisesRegex(RuntimeError, "Unexpected or ambiguous"):
            self.redirect("https://huggingface.co/model/file", "https://evil.example/hop")
        # The second hop is individually allowed; the first rejection prevents reaching it.
        result = self.redirect("https://cdn-lfs.huggingface.co/hop", "https://huggingface.co/final")
        self.assertEqual(result.full_url, "https://huggingface.co/final")

    def test_rejects_non_https_unapproved_host_userinfo_and_nonstandard_port(self):
        for destination in (
            "http://huggingface.co/file",
            "https://evil.example/file",
            "https://user@huggingface.co/file",
            "https://huggingface.co:444/file",
            "https://huggingface.co:bad/file",
        ):
            with self.subTest(destination=destination), self.assertRaises(RuntimeError):
                self.redirect("https://huggingface.co/model/file", destination)


if __name__ == "__main__":
    unittest.main(verbosity=2)
