[CmdletBinding()]
param(
  [ValidatePattern('^[a-z0-9-]{1,32}$')]
  [string]$Label = 'phase9-format',
  [switch]$ValidateOnly
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$runner = Join-Path $PSScriptRoot 'run-local-format.ps1'
$changed = @(& git -C $repoRoot status --short --untracked-files=all -- modules/core modules/storage modules/rag tests/phase9)
if ($LASTEXITCODE -ne 0) { throw 'Could not inspect changed Phase 9 Scala files.' }
$groups = @{}
foreach ($line in $changed) {
  if ($line.Length -lt 4) { continue }
  $path = $line.Substring(3).Trim()
  if (-not $path.EndsWith('.scala',[StringComparison]::OrdinalIgnoreCase)) { continue }
  if ($path -eq 'tests/phase4/Phase4AdversarialSuite.scala') { continue }
  if ($path -match '^modules/(core|storage|rag)/(src/(main|test)/scala/.+\.scala)$') {
    $module = $Matches[1]
    $scope = if ($Matches[3] -eq 'test') { 'Test' } else { 'Compile' }
    $projectPath = $Matches[2]
    $key = "$module/$scope"
  } elseif ($path -match '^tests/phase9/.+\.scala$') {
    $module = 'root'; $scope = 'Test'; $projectPath = $path; $key = 'root/Test'
  } else { continue }
  if (-not $groups.ContainsKey($key)) { $groups[$key] = [System.Collections.Generic.List[string]]::new() }
  $groups[$key].Add($projectPath)
}
if ($groups.Count -eq 0) { throw 'No changed Phase 9 Scala source files were found in the formatter allowlist.' }
$runId = [Guid]::NewGuid().ToString('N').Substring(0,8)
foreach ($key in ($groups.Keys | Sort-Object)) {
  $module,$scope = $key.Split('/')
  $selector = if ($module -eq 'root') { 'root/Test/scalafmtOnly' } elseif ($scope -eq 'Test') { "$module/Test/scalafmtOnly" } else { "$module/scalafmtOnly" }
  $paths = @($groups[$key] | Sort-Object -Unique)
  $task = "$selector $($paths -join ' ')"
  if ($ValidateOnly) {
    & $runner -Task $task -Label "$Label-$runId-$module-$scope" -ValidateOnly
    Write-Output $task
  } else {
    & $runner -Task $task -Label "$Label-$runId-$module-$scope"
  }
  if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
