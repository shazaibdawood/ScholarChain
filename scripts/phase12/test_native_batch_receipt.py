"""Bounded feature tests for native receipt entry points (fixtures are not AWS evidence)."""
import hashlib
import importlib.util
import json
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import native_batch_receipt as native
import batch_execution as batch


class NativeProducerTests(unittest.TestCase):
    def _fixture_case(self):
        fixture_path = (Path(__file__).resolve().parents[2] /
                        'tests/aws_qualification_repair/test_native_batch_producer_adversarial.py')
        spec = importlib.util.spec_from_file_location('native_batch_producer_adversarial', fixture_path)
        fixture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fixture)
        case = fixture.NativeBatchProducerAdversarialTests(
            'test_native_complete_fixture_derives_complete_closed_archive')
        case.setUp()
        return case

    def test_complete_native_fixture_copies_run_manifest_using_its_own_fingerprint(self):
        case = self._fixture_case()
        try:
            case.test_native_complete_fixture_derives_complete_closed_archive()
        finally:
            case.tearDown()

    def test_missing_orcid_stage_prevents_complete(self):
        case = self._fixture_case()
        try:
            path = case.native / 'hadoop/summary.json'
            summary = json.loads(path.read_text(encoding='utf-8'))
            summary['jobs'] = [j for j in summary['jobs'] if j['name'] != 'normalize-orcid']
            case.write_json(path, summary)
            self.assertEqual(case.produce()['status'], 'UNCERTAIN_LOCAL_ARCHIVE')
        finally:
            case.tearDown()

    def test_duplicate_or_unknown_hadoop_stage_prevents_complete(self):
        for mutation in ('duplicate', 'unknown'):
            case = self._fixture_case()
            try:
                path = case.native / 'hadoop/summary.json'
                summary = json.loads(path.read_text(encoding='utf-8'))
                extra = dict(summary['jobs'][0])
                if mutation == 'unknown':
                    extra['name'] = 'unexpected-stage'
                summary['jobs'].append(extra)
                case.write_json(path, summary)
                self.assertEqual(case.produce()['status'], 'UNCERTAIN_LOCAL_ARCHIVE', mutation)
            finally:
                case.tearDown()

    def test_unknown_empty_spark_action_prevents_complete(self):
        case = self._fixture_case()
        try:
            path = case.native / 'spark/manifests/native-execution.json'
            manifest = json.loads(path.read_text(encoding='utf-8'))
            manifest['actions'][0].update({'jobIds': [], 'jobStates': [], 'state': 'UNKNOWN'})
            case.write_json(path, manifest)
            self.assertEqual(case.produce()['status'], 'UNCERTAIN_LOCAL_ARCHIVE')
        finally:
            case.tearDown()

    def test_failed_and_cancelled_spark_actions_set_pipeline_outcome_without_fabricating_ids(self):
        for action_state in ('FAILED', 'CANCELLED'):
            for job_ids, job_states in (([], []), (['observed-spark-job'], [action_state])):
                case = self._fixture_case()
                try:
                    path = case.native / 'spark/manifests/native-execution.json'
                    manifest = json.loads(path.read_text(encoding='utf-8'))
                    manifest['actions'][0].update({'jobIds': job_ids, 'jobStates': job_states,
                                                   'state': action_state})
                    case.write_json(path, manifest)
                    case.produce()
                    observations = json.loads((case.archive / 'observations.json').read_text(encoding='utf-8'))
                    self.assertEqual(observations['pipelineOutcome'], action_state)
                    spark_jobs = [row for row in observations['actualJobs'] if row['kind'] == 'SPARK_JOB']
                    if job_ids:
                        self.assertIn('observed-spark-job', [row['jobId'] for row in spark_jobs])
                    else:
                        self.assertNotIn('observed-spark-job', [row['jobId'] for row in spark_jobs])
                finally:
                    case.tearDown()

    def test_hadoop_failure_priority_is_preserved_with_missing_stage(self):
        case = self._fixture_case()
        try:
            path = case.native / 'hadoop/summary.json'
            summary = json.loads(path.read_text(encoding='utf-8'))
            summary['jobs'] = [j for j in summary['jobs'] if j['name'] != 'normalize-orcid']
            summary['jobs'][0]['status'] = 'FAILED'
            case.write_json(path, summary)
            self.assertEqual(case.produce()['status'], 'FAILED_LOCAL_ARCHIVE')
        finally:
            case.tearDown()

    def test_streaming_fingerprint_is_bounded_and_matches_complete_file(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'fixture.bin'
            path.write_bytes(b'bounded fixture' * 100)
            expected = hashlib.sha256(path.read_bytes()).hexdigest()
            size, digest = native._hash_file(path, native.time.monotonic(), [0])
            self.assertEqual((size, digest), (path.stat().st_size, expected))

    def test_streaming_fingerprint_enforces_actual_read_budget(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'fixture.bin'
            path.write_bytes(b'x' * 17)
            with mock.patch.object(batch, 'MAX_BYTES', 16):
                with self.assertRaisesRegex(batch.ProtocolError, 'byte bound'):
                    native._hash_file(path, 0, [0])

    def test_fingerprint_deadline_is_checked_during_read(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'fixture.bin'
            path.write_bytes(b'fixture')
            with mock.patch.object(native, 'time') as clock:
                clock.monotonic.side_effect = [0, native.MAX_SECONDS + 1]
                with self.assertRaisesRegex(batch.ProtocolError, 'time bound'):
                    native._hash_file(path, 0, [0])

    def test_copy_rejects_source_changed_after_fingerprint(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, target = root / 'source.bin', root / 'copy.bin'
            source.write_bytes(b'before')
            expected = native._hash_file(source, native.time.monotonic(), [0])
            source.write_bytes(b'after!')
            with self.assertRaisesRegex(batch.ProtocolError, 'changed between fingerprint and copy'):
                native._hash_copy(source, target, native.time.monotonic(), [0], expected)
            self.assertTrue(target.exists())

    def test_submission_is_unconditionally_refused(self):
        self.assertEqual(native.main(['submit']), 2)

    def test_plan_hash_mismatch_refuses_before_creating_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            evidence = root / 'native'
            evidence.mkdir()
            plan = root / 'plan.json'
            plan.write_text('{}', encoding='utf-8')
            archive, receipt = root / 'archive', root / 'receipt.json'
            with self.assertRaisesRegex(batch.ProtocolError, 'plan SHA-256 mismatch'):
                native.produce(evidence, plan, '0' * 64, archive, receipt)
            self.assertFalse(archive.exists())
            self.assertFalse(receipt.exists())

    def test_plan_must_be_an_explicit_supported_binding(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            evidence = root / 'native'
            evidence.mkdir()
            plan = root / 'plan.json'
            plan.write_text('{"schema":"not-a-plan"}', encoding='utf-8')
            archive, receipt = root / 'archive', root / 'receipt.json'
            with self.assertRaisesRegex(batch.ProtocolError, 'unsupported plan schema'):
                native.produce(evidence, plan, hashlib.sha256(plan.read_bytes()).hexdigest(), archive, receipt)
            self.assertFalse(archive.exists())

    def test_native_raw_inventory_tampering_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            archive = root / 'archive'
            archive.mkdir()
            native = archive / 'native'
            native.mkdir()
            raw = native / 'stage.json'
            raw.write_text('{"state":"FAILED"}', encoding='utf-8')
            index = {'schema': 'scholarchain.native-raw-inventory.v1', 'files': [
                {'path': 'stage.json', 'bytes': raw.stat().st_size,
                 'sha256': hashlib.sha256(raw.read_bytes()).hexdigest()}]}
            (archive / 'raw-native-index.json').write_text(json.dumps(index), encoding='utf-8')
            raw.write_text('{"state":"COMPLETED"}', encoding='utf-8')
            with self.assertRaisesRegex(batch.ProtocolError, 'raw native file hash/size mismatch'):
                batch.archive_receipt(archive, root / 'receipt.json')

    def test_submission_entrypoint_never_invokes_provider(self):
        self.assertEqual(native.main(['submit']), 2)


if __name__ == '__main__':
    unittest.main(verbosity=2)
