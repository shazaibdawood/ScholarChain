[CmdletBinding()]
param(
  [Parameter(Mandatory)][ValidatePattern('^[a-z0-9-]{1,32}$')][string]$Label,
  [ValidateSet('health','ready','metrics','query','async','job','result','evidence','explain','unauthorized','unsupported')][string]$Operation = 'health',
  [ValidateRange(1024,65535)][int]$Port = 18080,
  [ValidateRange(0,120)][int]$WaitSeconds = 60,
  [string]$ResourceId,
  [ValidatePattern('^[A-Za-z0-9._:-]{1,128}$')][string]$IdempotencyKey
)
$ErrorActionPreference = 'Stop'
$startupClock = [Diagnostics.Stopwatch]::StartNew()
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$sessionDir = Join-Path (Join-Path $repoRoot 'target\phase10-runtime') $Label
$containerName = "p10-local-$Label"
$startPath = Join-Path $sessionDir 'start.json'
$clientPath = Join-Path $sessionDir 'LocalServiceClient.java'
if (-not (Test-Path -LiteralPath $startPath -PathType Leaf) -or -not (Test-Path -LiteralPath $clientPath -PathType Leaf)) { throw 'No Phase 10 local service start record exists for this label.' }
$record = Get-Content -LiteralPath $startPath -Raw | ConvertFrom-Json -ErrorAction Stop
if ($record.containerName -ne $containerName -or $record.port -ne $Port -or $record.tokenValueRecorded -ne $false -or $record.underlyingIsolation -ne 'none' -or $record.networkMode -ne $record.network) { throw 'Local service record does not match the requested label, port, and safe runtime settings.' }
$envToken = [Environment]::GetEnvironmentVariable('SCHOLARCHAIN_LOCAL_BEARER_TOKEN','Process')
if ([string]::IsNullOrEmpty($envToken) -or [Text.Encoding]::UTF8.GetByteCount($envToken) -lt 32 -or [Text.Encoding]::UTF8.GetByteCount($envToken) -gt 4089) { throw 'SCHOLARCHAIN_LOCAL_BEARER_TOKEN must be present and 32..4089 UTF-8 bytes; its value is never recorded.' }
$idempotency = if ([string]::IsNullOrWhiteSpace($IdempotencyKey)) { "phase10-$Label-$Operation" } else { $IdempotencyKey }
$queryIdPattern = '^query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}$'
$jobIdPattern = '^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'
$evidenceIdPattern = '^evidence:[0-9a-f]{64}$'
switch ($Operation) {
  'job' { if ($ResourceId -notmatch $jobIdPattern) { throw 'job requires a canonical job-UUID resource ID.' } }
  { $_ -in @('result','explain') } { if ($ResourceId -notmatch $queryIdPattern) { throw "$Operation requires a canonical query resource ID." } }
  'evidence' { if ($ResourceId -notmatch $queryIdPattern -and $ResourceId -notmatch $evidenceIdPattern) { throw 'evidence requires a canonical query or evidence resource ID.' } }
  default { if (-not [string]::IsNullOrEmpty($ResourceId)) { throw "$Operation does not accept a resource ID." } }
}
$container = (& docker inspect $containerName | ConvertFrom-Json -ErrorAction Stop)[0]
$labels = $container.Config.Labels
if ($labels.'com.scholarchain.phase' -ne 'phase10-local' -or $labels.'com.scholarchain.session' -ne $Label -or $labels.'com.scholarchain.managed-by' -ne 'phase10-start-script' -or $labels.'com.scholarchain.source-head' -ne 'e3ff056a5cdcc23000ddda94916861b41c4be8bc' -or $container.Id -ne $record.containerId) { throw 'Container identity labels do not match the Phase 10 start record.' }
if (-not $container.State.Running) { throw "Local service container is not running (state: $($container.State.Status))." }
if ($container.Config.Image -ne 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf') { throw 'Container image does not match the pinned offline image.' }
if ($container.HostConfig.NetworkMode -ne $record.networkMode) { throw 'Container network mode does not match the exact recorded isolation mode.' }
if ([string]::IsNullOrEmpty($record.networkLabel)) {
  if ($record.networkAnchorId -or $record.networkMode -ne 'none') { throw 'Standalone client container has inconsistent network-anchor metadata.' }
} else {
  if ($record.networkLabel -cnotmatch '^[a-z0-9-]{1,32}$' -or $record.networkMode -ne "container:$($record.networkAnchorId)") { throw 'Shared loopback network-anchor metadata is invalid.' }
  $anchorName = "p10-local-$($record.networkLabel)"
  $anchorStartPath = Join-Path (Join-Path (Join-Path $repoRoot 'target\phase10-runtime') $record.networkLabel) 'start.json'
  if (-not (Test-Path -LiteralPath $anchorStartPath -PathType Leaf)) { throw 'Recorded network-anchor start record is missing.' }
  $anchorRecord = Get-Content -LiteralPath $anchorStartPath -Raw | ConvertFrom-Json -ErrorAction Stop
  if ($anchorRecord.label -ne $record.networkLabel -or $anchorRecord.containerName -ne $anchorName -or $anchorRecord.containerId -ne $record.networkAnchorId -or $anchorRecord.networkMode -ne 'none' -or $anchorRecord.underlyingIsolation -ne 'none') { throw 'Recorded network anchor does not have the expected standalone isolated identity.' }
  $anchor = (& docker inspect $anchorName | ConvertFrom-Json -ErrorAction Stop)[0]
  $anchorLabels = $anchor.Config.Labels
  if ($anchor.Id -ne $record.networkAnchorId -or $anchorLabels.'com.scholarchain.phase' -ne 'phase10-local' -or $anchorLabels.'com.scholarchain.session' -ne $record.networkLabel -or $anchorLabels.'com.scholarchain.managed-by' -ne 'phase10-start-script' -or $anchorLabels.'com.scholarchain.source-head' -ne 'e3ff056a5cdcc23000ddda94916861b41c4be8bc' -or $anchor.Config.Image -ne $container.Config.Image -or $anchor.HostConfig.NetworkMode -ne 'none' -or -not $anchor.State.Running) { throw 'Recorded loopback anchor is no longer the exact running script-managed isolated container.' }
}
$dockerCommand = Get-Command docker -CommandType Application -ErrorAction Stop | Select-Object -First 1
$probeStdout = Join-Path $sessionDir 'jdk-bootstrap-probe.stdout.log'
$probeStderr = Join-Path $sessionDir 'jdk-bootstrap-probe.stderr.log'
$jdkReady = $false
do {
  $probe = Start-Process -FilePath $dockerCommand.Source -ArgumentList @('exec',$containerName,'test','-f','/tmp/phase10-jdk.ready') -NoNewWindow -PassThru -RedirectStandardOutput $probeStdout -RedirectStandardError $probeStderr
  $remainingMilliseconds = [Math]::Max(0,($WaitSeconds * 1000) - $startupClock.ElapsedMilliseconds)
  $probeWaitMilliseconds = if ($WaitSeconds -eq 0) { 5000 } else { [Math]::Min(5000,[Math]::Max(1,$remainingMilliseconds)) }
  if ($probe.WaitForExit($probeWaitMilliseconds)) {
    $jdkReady = $probe.ExitCode -eq 0
  } else {
    if (-not $probe.HasExited) { try { $probe.Kill() } catch { } }
    $probe.WaitForExit()
  }
  if ($jdkReady -or $WaitSeconds -eq 0 -or $startupClock.Elapsed.TotalSeconds -ge $WaitSeconds) { break }
  $sleepMilliseconds = [int][Math]::Min(250,[Math]::Max(1,($WaitSeconds * 1000) - $startupClock.ElapsedMilliseconds))
  Start-Sleep -Milliseconds $sleepMilliseconds
} while ($true)
if (-not $jdkReady) { throw "The pinned JDK compiler module did not finish extraction and verification within the shared $WaitSeconds-second startup budget. Bounded preflight diagnostics: $probeStderr" }
$bootstrapWaitMilliseconds = $startupClock.ElapsedMilliseconds
$remainingWaitSeconds = [int][Math]::Floor([Math]::Max(0,($WaitSeconds * 1000) - $bootstrapWaitMilliseconds) / 1000)
$resourceArg = if ([string]::IsNullOrEmpty($ResourceId)) { '' } else { $ResourceId }
$clientArgs = @('exec',$containerName,'timeout','--signal=TERM','--kill-after=5s','300s','/tmp/jdk/bin/java',"/workspace/target/phase10-runtime/$Label/LocalServiceClient.java","http://127.0.0.1:$Port",$Operation,$resourceArg,$idempotency,[string]$remainingWaitSeconds)
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$output = & docker @clientArgs
$exitCode = $LASTEXITCODE
if ($exitCode -ne 0) { throw "Bounded local service client failed with exit code $exitCode. Response details: $($output -join ' ')" }
$result = [ordered]@{phase='phase10-local-service-client';label=$Label;containerName=$containerName;operation=$Operation;resourceId=$resourceArg;idempotencyKey=if($Operation -in @('query','async','unsupported')){$idempotency}else{$null};host='127.0.0.1';port=$Port;transport='container-loopback';startupWaitSeconds=$WaitSeconds;bootstrapWaitMilliseconds=$bootstrapWaitMilliseconds;remainingHttpWaitSeconds=$remainingWaitSeconds;requestDeadlineSeconds=25;clientTimeoutSeconds=300;responseLimitBytes=524288;tokenValueRecorded=$false;startedUtc=$startedUtc;finishedUtc=(Get-Date).ToUniversalTime().ToString('o');clientOutput=@($output)}
$evidenceLabel = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssfffffffZ')
$result | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $sessionDir "client-$Operation-$evidenceLabel.json") -Encoding utf8
$output | ForEach-Object { Write-Output $_ }
