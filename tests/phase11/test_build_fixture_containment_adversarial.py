"""Exercise only the live Phase 11 canonical fixture containment guard.

This is a limited guard regression, not proof of the Docker profile or wrapper.
It parses the wrapper and executes the selected source AST extents in isolation.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
WRAPPER = ROOT / "scripts" / "phase11-build" / "run-local-check.ps1"
TIMEOUT_SECONDS = 10

# This harness selects and executes exact statements from the wrapper AST. The
# source text and input values travel as JSON files; nothing is interpolated
# into PowerShell source.
PROBE = r'''
param([Parameter(Mandatory)][string]$InputPath)
$ErrorActionPreference = 'Stop'
$inputData = Get-Content -LiteralPath $InputPath -Raw | ConvertFrom-Json -ErrorAction Stop
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($inputData.sourcePath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count -ne 0) { throw 'Wrapper PowerShell parse failed.' }
$loops = @($ast.FindAll({ param($n)
  $n -is [System.Management.Automation.Language.ForEachStatementAst] -and
  $n.Variable -is [System.Management.Automation.Language.VariableExpressionAst] -and
  $n.Variable.VariablePath.UserPath -eq 'datasetFile' -and
  $n.Condition.Extent.Text -eq '$canonicalDatasetManifest.files'
}, $true))
if ($loops.Count -ne 1) { throw "Expected exactly one canonical dataset foreach; found $($loops.Count)." }
$loop = $loops[0]
$statements = @($loop.Body.Statements)
$fixtureAssignments = @($statements | Where-Object {
  $_ -is [System.Management.Automation.Language.AssignmentStatementAst] -and
  $_.Left -is [System.Management.Automation.Language.VariableExpressionAst] -and
  $_.Left.Extent.Text -in @('$fixturePath', '$fixtureRoot', '$fixtureRootPrefix')
})
$guardIfs = @($statements | Where-Object {
  $_ -is [System.Management.Automation.Language.IfStatementAst] -and
  $_.Extent.Text -match 'fixturePath\.StartsWith\(\$fixtureRoot'
})
if ($fixtureAssignments.Count -lt 2 -or $fixtureAssignments.Count -gt 3 -or $guardIfs.Count -ne 1) {
  throw 'Canonical path/root assignments or immediate containment guard are ambiguous or changed.'
}
$guardClauses = @($guardIfs[0].Clauses)
if ($guardClauses.Count -ne 1 -or $null -ne $guardIfs[0].ElseClause) {
  throw 'Containment guard must have exactly one condition clause and no else branch.'
}
$ordered = @($statements | Where-Object { $_ -in @($fixtureAssignments) -or $_ -eq $guardIfs[0] })
if ($ordered.Count -ne ($fixtureAssignments.Count + 1) -or $ordered[-1] -ne $guardIfs[0]) {
  throw 'Expected only recognized fixture assignments followed by the containment/existence guard.'
}
$assignmentNames = @{}
foreach ($statement in $fixtureAssignments) {
  $name = $statement.Left.VariablePath.UserPath
  if ($assignmentNames.ContainsKey($name)) { throw "Duplicate fixture dependency assignment: $name" }
  $assignmentNames[$name] = $true
}
if (-not $assignmentNames.ContainsKey('fixturePath') -or -not $assignmentNames.ContainsKey('fixtureRoot')) {
  throw 'Required fixturePath or fixtureRoot assignment is missing.'
}
$guardVariables = @($guardClauses[0].Item1.FindAll({ param($n)
  $n -is [System.Management.Automation.Language.VariableExpressionAst]
}, $true) | ForEach-Object { $_.VariablePath.UserPath } | Select-Object -Unique)
foreach ($name in $guardVariables) {
  if ($name -in @('true', 'false', 'null', '_')) { continue }
  if (-not $assignmentNames.ContainsKey($name) -and $name -notin @('datasetFile', 'buildRoot')) {
    throw "Containment guard references uncaptured dependency: $name"
  }
}
$expectedOrder = @('$fixturePath', '$fixtureRoot')
if ($assignmentNames.ContainsKey('fixtureRootPrefix')) { $expectedOrder += '$fixtureRootPrefix' }
for ($index = 0; $index -lt $expectedOrder.Count; $index++) {
  if ($ordered[$index].Left.Extent.Text -ne $expectedOrder[$index]) {
    throw 'Fixture dependency assignments are missing, unexpected, or out of order.'
  }
}
$actualGuard = ($ordered | ForEach-Object { $_.Extent.Text }) -join "`n"
$scriptBlock = [scriptblock]::Create($actualGuard)
$buildRoot = [string]$inputData.buildRoot
$datasetFile = [pscustomobject]@{ hostFixturePath = [string]$inputData.fixturePath }
$accepted = $true
$errorText = $null
try { & $scriptBlock } catch { $accepted = $false; $errorText = $_.Exception.Message }
[ordered]@{ accepted = $accepted; error = $errorText; guard = $actualGuard } |
  ConvertTo-Json -Depth 4 -Compress
'''


class CanonicalBuildFixtureContainmentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pwsh = shutil.which("pwsh")
        if cls.pwsh is None:
            raise unittest.SkipTest("PowerShell 7 (pwsh) is required for the live AST guard probe")
        cls.source_sha256 = hashlib.sha256(WRAPPER.read_bytes()).hexdigest()

    def test_existing_child_fixture_is_accepted(self):
        with tempfile.TemporaryDirectory(prefix="p11-fixture-guard-") as temp:
            root = Path(temp)
            build_root = root / "build"
            fixture_root = build_root / "canonical-dataset-inputs"
            fixture_root.mkdir(parents=True)
            child = fixture_root / "valid-child.metadata"
            child.write_bytes(b"ordinary synthetic fixture bytes\n")
            result = self._probe(build_root, child)
            self.assertTrue(result["accepted"], result["error"])

    def test_existing_sibling_prefix_fixture_is_rejected(self):
        with tempfile.TemporaryDirectory(prefix="p11-fixture-guard-") as temp:
            root = Path(temp)
            build_root = root / "build"
            foreign_root = build_root / "canonical-dataset-inputs-foreign"
            foreign_root.mkdir(parents=True)
            sibling = foreign_root / "foreign.metadata"
            sibling.write_bytes(b"ordinary synthetic foreign fixture bytes\n")
            result = self._probe(build_root, sibling)
            self.assertFalse(result["accepted"], "sibling-prefix fixture escaped the canonical fixture root")
            self.assertIn("outside its generated fixture directory", result["error"])

    def _probe(self, build_root: Path, fixture_path: Path) -> dict:
        with tempfile.TemporaryDirectory(prefix="p11-fixture-ast-") as temp:
            temp_path = Path(temp)
            probe_path = temp_path / "probe.ps1"
            input_path = temp_path / "input.json"
            probe_path.write_text(PROBE, encoding="utf-8")
            input_path.write_text(json.dumps({
                "sourcePath": str(WRAPPER),
                "buildRoot": str(build_root),
                "fixturePath": str(fixture_path),
            }), encoding="utf-8")
            completed = subprocess.run(
                [self.pwsh, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", str(probe_path), "-InputPath", str(input_path)],
                cwd=temp_path,
                capture_output=True,
                text=True,
                timeout=TIMEOUT_SECONDS,
                check=False,
            )
            if completed.returncode != 0:
                self.fail(f"AST guard probe failed closed ({completed.returncode}): {completed.stderr.strip()}")
            try:
                result = json.loads(completed.stdout)
            except json.JSONDecodeError as exc:
                self.fail(f"AST guard probe returned no JSON: {exc}; stderr={completed.stderr!r}")
            return result


if __name__ == "__main__":
    unittest.main()
