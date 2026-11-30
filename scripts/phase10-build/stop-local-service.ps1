[CmdletBinding()]
param([Parameter(Mandatory)][ValidatePattern('^[a-z0-9-]{1,32}$')][string]$Label)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$sessionDir = Join-Path (Join-Path $repoRoot 'target\phase10-runtime') $Label
$containerName = "p10-local-$Label"
$startPath = Join-Path $sessionDir 'start.json'
if (-not (Test-Path -LiteralPath $startPath -PathType Leaf)) { throw 'No Phase 10 start record exists for this label.' }
$record = Get-Content -LiteralPath $startPath -Raw | ConvertFrom-Json -ErrorAction Stop
if ($record.containerName -ne $containerName -or $record.label -ne $Label -or $record.tokenValueRecorded -ne $false) { throw 'Start record does not match the exact labeled container.' }
$container = (& docker inspect $containerName | ConvertFrom-Json -ErrorAction Stop)[0]
$labels = $container.Config.Labels
if ($labels.'com.scholarchain.phase' -ne 'phase10-local' -or $labels.'com.scholarchain.session' -ne $Label -or $labels.'com.scholarchain.managed-by' -ne 'phase10-start-script' -or $labels.'com.scholarchain.source-head' -ne 'e3ff056a5cdcc23000ddda94916861b41c4be8bc' -or $container.Id -ne $record.containerId) { throw 'Container identity does not match the exact Phase 10 session record; refusing stop.' }
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
if ($container.State.Running) {
  $stopProcess = Start-Process -FilePath 'docker' -ArgumentList @('stop','--time','10',$containerName) -PassThru -WindowStyle Hidden
  if (-not $stopProcess.WaitForExit(15000)) {
    Stop-Process -Id $stopProcess.Id -Force -ErrorAction SilentlyContinue
    throw 'Docker stop did not finish within 15 seconds; the exact container was not force-killed.'
  }
  if ($stopProcess.ExitCode -ne 0) { throw "Docker stop failed with exit code $($stopProcess.ExitCode)." }
}
$after = (& docker inspect $containerName | ConvertFrom-Json -ErrorAction Stop)[0]
if ($after.State.Running) { throw 'Container remains running after the bounded stop request.' }
$result = [ordered]@{phase='phase10-local-service-stop';label=$Label;containerName=$containerName;containerId=$after.Id;finalState=$after.State.Status;dataDirectory=$record.dataDirectory;containerRemoved=$false;startedUtc=$startedUtc;finishedUtc=(Get-Date).ToUniversalTime().ToString('o')}
$evidenceLabel = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssfffffffZ')
$result | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $sessionDir "stop-$evidenceLabel.json") -Encoding utf8
$result | ConvertTo-Json -Depth 4
