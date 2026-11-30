"""Pure protocol/input-bound tests; no ONNX model is loaded or inference run."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

SCRIPT = Path(__file__).with_name("local_minilm_worker.py")
spec = importlib.util.spec_from_file_location("phase13_local_minilm_worker", SCRIPT)
if spec is None or spec.loader is None:
    raise RuntimeError("Cannot load local MiniLM worker.")
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


class SingleQueryProtocolTests(unittest.TestCase):
    def test_exact_query_hash_and_utf8_bytes(self):
        text = "fusion λ"
        parsed_text, raw, digest = worker.parse_request((f'{{"text":{json.dumps(text)}}}').encode())
        self.assertEqual(parsed_text, text)
        self.assertEqual(raw, text.encode("utf-8"))
        self.assertEqual(digest, hashlib.sha256(raw).hexdigest())

    def test_rejects_malformed_unknown_or_multi_query_protocol(self):
        for request in (b"", b"{", b"[]", b'{"text":"ok","extra":1}', b'{"text":""}', b'{"text":null}'):
            with self.subTest(request=request), self.assertRaises(ValueError):
                worker.parse_request(request)

    def test_rejects_oversized_request_and_utf8_text(self):
        with self.assertRaisesRegex(ValueError, "16 KiB"):
            worker.parse_request(b" " * (worker.MAX_REQUEST_BYTES + 1))
        with self.assertRaisesRegex(ValueError, "4096 bytes"):
            worker.validate_text("x" * (worker.MAX_INPUT_BYTES + 1))

    def test_response_has_hard_byte_limit_and_rejects_non_finite_json(self):
        self.assertEqual(worker.encode_response({"status": "OK"}), b'{"status":"OK"}\n')
        with self.assertRaisesRegex(ValueError, "16 KiB"):
            worker.encode_response({"x": "a" * worker.MAX_RESPONSE_BYTES})
        with self.assertRaises(ValueError):
            worker.encode_response({"x": float("nan")})

    def test_asset_root_fails_closed_when_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            absent = Path(tmp) / "absent"
            with self.assertRaisesRegex(ValueError, "asset root"):
                worker.verify_assets(absent)

    def test_oversized_model_asset_is_rejected_before_reading_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            model = Path(tmp) / "onnx" / "model.onnx"
            model.parent.mkdir()
            with model.open("wb") as stream:
                stream.seek(90405214)
                stream.write(b"x")
            with self.assertRaisesRegex(ValueError, "byte count"):
                worker.verify_assets(Path(tmp))

    def test_inference_uses_verified_model_and_tokenizer_bytes_after_paths_mutate(self):
        import numpy as np

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            originals = {}
            rows = []
            for relative, *_ in worker.ASSETS:
                payload = ("pinned:" + relative).encode("utf-8")
                path = root.joinpath(*relative.split("/"))
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
                originals[relative] = payload
                rows.append((relative, len(payload), "sha256", hashlib.sha256(payload).hexdigest()))

            received = {}

            class FakeTokenizer:
                @classmethod
                def from_buffer(cls, payload):
                    received["tokenizer"] = payload
                    # Simulate the writable local asset directory changing after
                    # verification but before ONNX loads its model.
                    for relative in worker.INFERENCE_ASSET_PATHS:
                        root.joinpath(*relative.split("/")).write_bytes(b"mutated after verification")
                    return cls()

                def no_padding(self):
                    pass

                def no_truncation(self):
                    pass

                def enable_truncation(self, **_kwargs):
                    pass

                def encode(self, _text, add_special_tokens=True):
                    return types.SimpleNamespace(ids=[1, 2], attention_mask=[1, 1], type_ids=[0, 0])

            class FakeSession:
                def get_providers(self):
                    return ["CPUExecutionProvider"]

                def get_inputs(self):
                    return [types.SimpleNamespace(name="input_ids"),
                            types.SimpleNamespace(name="attention_mask")]

                def run(self, _outputs, _feeds):
                    return [np.ones((1, 2, worker.DIMENSION), dtype=np.float32)]

            class FakeOrt:
                __version__ = worker.EXPECTED_ORT
                ExecutionMode = types.SimpleNamespace(ORT_SEQUENTIAL=1)
                GraphOptimizationLevel = types.SimpleNamespace(ORT_ENABLE_ALL=1)
                SessionOptions = type("SessionOptions", (), {})

                @staticmethod
                def disable_telemetry_events():
                    pass

                @staticmethod
                def InferenceSession(model_bytes, **_kwargs):
                    received["model"] = model_bytes
                    return FakeSession()

            fake_tokenizers = types.SimpleNamespace(__version__=worker.EXPECTED_TOKENIZERS,
                                                   Tokenizer=FakeTokenizer)
            settings = worker.settings_identity(worker.EXPECTED_ORT, worker.EXPECTED_TOKENIZERS,
                                                worker.EXPECTED_NUMPY)
            settings["tokenizerSha256"] = hashlib.sha256(originals["tokenizer.json"]).hexdigest()
            accepted_hash = hashlib.sha256(json.dumps(
                settings, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")).hexdigest()

            with mock.patch.object(worker, "ASSETS", tuple(rows)), \
                    mock.patch.object(worker, "ACCEPTED_SETTINGS_HASH", accepted_hash), \
                    mock.patch.dict(sys.modules, {"onnxruntime": FakeOrt, "tokenizers": fake_tokenizers}):
                result = worker.embed("query", b"query", hashlib.sha256(b"query").hexdigest(), root)

            self.assertEqual(result["status"], "OK")
            self.assertEqual(received["tokenizer"], originals["tokenizer.json"])
            self.assertEqual(received["model"], originals["onnx/model.onnx"])
            self.assertEqual((root / "tokenizer.json").read_bytes(), b"mutated after verification")
            self.assertEqual((root / "onnx/model.onnx").read_bytes(), b"mutated after verification")

    def test_settings_hash_matches_accepted_binding_without_inference(self):
        from scripts.phase13.local_minilm_worker import settings_identity
        settings = settings_identity("1.24.2", "0.22.2", "2.4.1")
        settings["tokenizerSha256"] = "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
        digest = hashlib.sha256(json.dumps(
            settings, sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()
        # Hash identity check only; actual verified tokenizer digest is supplied by asset verification.
        self.assertEqual(digest, worker.ACCEPTED_SETTINGS_HASH)


if __name__ == "__main__":
    unittest.main(verbosity=2)
