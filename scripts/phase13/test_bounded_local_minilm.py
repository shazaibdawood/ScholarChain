"""Qualification tests for the bounded launcher; fake children never load ONNX."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
from unittest import mock

from scripts.phase13 import bounded_local_minilm as bounded


REQUEST = b'{"text":"bounded test"}'
TEXT_HASH = hashlib.sha256(b"bounded test").hexdigest()


def valid_response(text_hash: str) -> dict:
    return {
        "status": "OK", "textHash": text_hash,
        "model": {"provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
                  "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
                  "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
                  "licenseId": "Apache-2.0", "dimension": 384},
        "settings": {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": 256,
                      "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
                      "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"},
        "modelVersion": "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
        "tokenCount": 1, "originalTokenCount": 1, "truncated": False,
        "vector": [1.0] + [0.0] * 383,
    }


def child_code(body: str) -> list[str]:
    return [sys.executable, "-c", body]


def valid_child() -> list[str]:
    payload = json.dumps(valid_response(TEXT_HASH), separators=(",", ":"))
    return child_code("import sys; sys.stdin.buffer.readline(); sys.stdin.buffer.read(); "
                      f"sys.stdout.write({payload!r} + '\\n'); sys.stdout.flush()")


@unittest.skipUnless(os.name == "nt", "Windows Job Objects are required")
class BoundedLauncherTests(unittest.TestCase):
    def test_positive_job_object_limits_and_validated_protocol(self):
        output, execution, _ = bounded._run_bounded_child(valid_child(), REQUEST, TEXT_HASH)
        response = bounded._validate_response(output, TEXT_HASH)
        self.assertEqual(response["modelVersion"], valid_response(TEXT_HASH)["modelVersion"])
        self.assertGreater(execution["peakMemoryBytes"], 0)
        self.assertEqual(execution["configuredMemoryLimitBytes"], bounded.MAX_MEMORY_BYTES)
        self.assertEqual(execution["activeProcessLimit"], 1)
        self.assertEqual(execution["exitCode"], 0)
        self.assertTrue(execution["jobLimitFlags"] & 0x00002000)

    def test_timeout_terminates_owned_job(self):
        started = time.monotonic()
        command = child_code("import sys,time; sys.stdin.buffer.readline(); time.sleep(8)")
        with self.assertRaises(TimeoutError):
            bounded._run_bounded_child(command, REQUEST, TEXT_HASH, wall_seconds=0.25)
        self.assertLess(time.monotonic() - started, 4)

    def test_stdout_overflow_terminates_owned_job_during_read(self):
        command = child_code("import sys,time; sys.stdin.buffer.readline(); "
                             "sys.stdout.buffer.write(b'x'*2000000); sys.stdout.flush(); time.sleep(8)")
        with self.assertRaises(bounded.OutputLimitFailure):
            bounded._run_bounded_child(command, REQUEST, TEXT_HASH)

    def test_stderr_overflow_terminates_owned_job_during_read(self):
        command = child_code("import sys,time; sys.stdin.buffer.readline(); "
                             "sys.stderr.buffer.write(b'x'*2000000); sys.stderr.flush(); time.sleep(8)")
        with self.assertRaises(bounded.OutputLimitFailure):
            bounded._run_bounded_child(command, REQUEST, TEXT_HASH)

    def test_assignment_failure_kills_child_and_closes_job(self):
        class FakeKernel:
            closed = False
            terminated = False
            def AssignProcessToJobObject(self, *_args): return 0
            def TerminateJobObject(self, *_args): self.terminated = True; return 0
            def CloseHandle(self, *_args): self.closed = True; return 1

        fake = FakeKernel()
        class EmptyInfo: pass
        with mock.patch.object(bounded.ctypes, "WinError", side_effect=OSError("synthetic assignment failure")):
            with self.assertRaises(OSError):
                bounded._run_bounded_child(child_code("import time; time.sleep(8)"), REQUEST, TEXT_HASH,
                                           job_factory=lambda: (fake, object(), EmptyInfo))
        self.assertTrue(fake.terminated)
        self.assertTrue(fake.closed)


class ResponseValidationTests(unittest.TestCase):
    def test_rejects_binding_hash_dimension_and_normalization_mismatch(self):
        good = valid_response(TEXT_HASH)
        self.assertEqual(bounded._validate_response((json.dumps(good, separators=(",", ":")) + "\n").encode(), TEXT_HASH), good)
        for edit in (
            lambda x: x.update(textHash="0" * 64),
            lambda x: x.update(modelVersion="0" * 64),
            lambda x: x.update(vector=x["vector"][:-1]),
            lambda x: x.update(vector=[0.0] * 384),
        ):
            value = json.loads(json.dumps(good))
            edit(value)
            with self.subTest(value=value.get("textHash")), self.assertRaises(ValueError):
                bounded._validate_response((json.dumps(value, separators=(",", ":")) + "\n").encode(), TEXT_HASH)


if __name__ == "__main__":
    unittest.main(verbosity=2)
