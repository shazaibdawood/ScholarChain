import importlib.util
import json
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
CANDIDATE_ROOT = HERE.parents[1]
CANDIDATE_OPS = CANDIDATE_ROOT / "scripts" / "phase14" / "operations.py"
OPS_PATH = CANDIDATE_OPS if CANDIDATE_OPS.is_file() else HERE / "operations.py"
SPEC = importlib.util.spec_from_file_location("candidate_phase14_operations", OPS_PATH)
ops = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ops)


def adapter():
    value = object.__new__(ops.RealAdapter)
    value.request = {"bounds": {"maxRows": 20}}
    value.identity = {"account": "001531385091"}
    return value


def api_step():
    return {"Name": "phase15-hadoop", "ActionOnFailure": "CANCEL_AND_WAIT", "HadoopJarStep": {
        "Jar": "s3://scholarchain-course/bundles/phase4.jar",
        "MainClass": "edu.uic.scholarchain.hadoop.Phase4Main",
        "Args": ["s3://cfg/a b.json", "sha256:abc", "17", "--literal=one,two"]}}


class EmrAddStepsTranslationTests(unittest.TestCase):
    def test_closed_translation_preserves_full_approved_api_semantics(self):
        step = api_step()
        parameters = {"clusterId": "j-0123456789ABCDEF0", "steps": [step]}
        argv = adapter()._custom_aws_argv("emr:AddJobFlowSteps", parameters)
        self.assertEqual(argv[:5], ["aws", "emr", "add-steps", "--cluster-id", parameters["clusterId"]])
        translated = json.loads(argv[argv.index("--steps") + 1])
        self.assertEqual(translated, [{"Type": "CUSTOM_JAR", "Name": step["Name"],
            "ActionOnFailure": step["ActionOnFailure"], "Jar": step["HadoopJarStep"]["Jar"],
            "MainClass": step["HadoopJarStep"]["MainClass"], "Args": step["HadoopJarStep"]["Args"]}])
        self.assertEqual(translated[0]["Args"], step["HadoopJarStep"]["Args"])
        self.assertTrue(all(option in argv for option in ("--no-cli-pager", "--no-paginate", "--output", "json")))

    def test_empty_api_properties_have_no_semantic_cli_field(self):
        step = api_step()
        step["HadoopJarStep"]["Properties"] = []
        argv = adapter()._custom_aws_argv("emr:AddJobFlowSteps", {"clusterId": "j-0123456789ABCDEF0", "steps": [step]})
        translated = json.loads(argv[argv.index("--steps") + 1])[0]
        self.assertNotIn("Properties", translated)
        self.assertEqual(translated["Args"], step["HadoopJarStep"]["Args"])

    def test_unknown_or_unrepresentable_fields_refuse_closed(self):
        mutations = [
            lambda s: s.update(Unexpected="x"),
            lambda s: s["HadoopJarStep"].update(Unexpected="x"),
            lambda s: s["HadoopJarStep"].update(Properties=[{"Key": "x", "Value": "y"}]),
            lambda s: s["HadoopJarStep"].update(Properties="x=y"),
            lambda s: s["HadoopJarStep"].update(MainClass=7),
            lambda s: s["HadoopJarStep"].update(Args=["ok", 4]),
            lambda s: s["HadoopJarStep"].update(Jar=""),
        ]
        for mutate in mutations:
            step = json.loads(json.dumps(api_step()))
            mutate(step)
            with self.subTest(step=step), self.assertRaises(ops.GateError):
                adapter()._custom_aws_argv("emr:AddJobFlowSteps", {"clusterId": "j-0123456789ABCDEF0", "steps": [step]})


if __name__ == "__main__":
    unittest.main(verbosity=2)
