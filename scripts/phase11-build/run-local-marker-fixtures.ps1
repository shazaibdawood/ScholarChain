[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-z0-9-]{1,48}$')]
  [string]$Label
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$buildRoot = Join-Path $repoRoot 'target\phase11-build'
$outputDir = Join-Path $buildRoot "marker-$Label"
$image = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$cacheVolume = 'scholarchain-p6-cache-source25-1021'
$jdkArchive = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$expectedJdkSha256 = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
$expectedLauncherSha1 = '944fd5977882ceee10eeac579ce3571b0b4cbb5e'
$fixtureScript = Join-Path $repoRoot 'tests\phase2\run_marker_fixtures.py'
$canonicalDatasetRoot = Join-Path $buildRoot 'canonical-dataset-inputs'
$canonicalDatasetManifestPath = Join-Path $canonicalDatasetRoot 'input-manifest.json'
$canonicalDatasetManifestSha256Expected = '371e65562601f337aa449c8e7087918ab0973f2b697dfc86e4a5b4df0d57e227'
$expectedDatasetSources = @(
  'datasets/samples/acquired/dblp.metadata',
  'datasets/samples/acquired/openalex.metadata',
  'datasets/samples/acquired/orcid.metadata',
  'datasets/samples/acquired/crossref.metadata'
)
$acceptedOverride = Join-Path $buildRoot 'accepted-phase4\Phase4AdversarialSuite.scala'
$expectedOverrideSha256 = 'bb256190551a80fb36e0df209493fbcb11c16aa85feb3c3756e9e568ba9c27da'

if (Test-Path -LiteralPath $outputDir) { throw "Refusing to overwrite existing output: $outputDir" }
if (-not (Test-Path -LiteralPath $fixtureScript -PathType Leaf)) { throw "Marker fixture runner is missing: $fixtureScript" }
if (-not (Test-Path -LiteralPath $canonicalDatasetManifestPath -PathType Leaf)) {
  throw "Canonical dataset inputs are missing. Prepare them with scripts/phase11-build/prepare-inputs.py --repo `"$repoRoot`" --build-root `"$buildRoot`" --include-datasets before running this wrapper."
}
$canonicalDatasetManifest = Get-Content -LiteralPath $canonicalDatasetManifestPath -Raw | ConvertFrom-Json -ErrorAction Stop
if ($canonicalDatasetManifest.manifestSha256 -ne $canonicalDatasetManifestSha256Expected -or
    $canonicalDatasetManifest.fixtureCount -ne 4 -or $canonicalDatasetManifest.files.Count -ne 4) {
  throw 'Canonical dataset input manifest differs from its accepted four dataset binding.'
}
$datasetMountArgs = @()
foreach ($datasetFile in $canonicalDatasetManifest.files) {
  if ($datasetFile.sourcePath -notin $expectedDatasetSources -or $datasetFile.readOnly -ne $true -or
      $datasetFile.headSha256 -ne $datasetFile.manifestExpectedSha256 -or
      $datasetFile.headBytes -ne $datasetFile.manifestExpectedBytes) {
    throw "Canonical dataset manifest has an unexpected or inconsistent entry: $($datasetFile.sourcePath)"
  }
  $fixturePath = [IO.Path]::GetFullPath($datasetFile.hostFixturePath)
  $fixtureRoot = [IO.Path]::GetFullPath($canonicalDatasetRoot) + [IO.Path]::DirectorySeparatorChar
  if (-not $fixturePath.StartsWith($fixtureRoot,[StringComparison]::OrdinalIgnoreCase) -or
      -not (Test-Path -LiteralPath $fixturePath -PathType Leaf)) {
    throw "Canonical dataset fixture is missing or outside its prepared directory: $fixturePath"
  }
  $fixtureItem = Get-Item -LiteralPath $fixturePath -Force
  if ($fixtureItem.Length -ne $datasetFile.headBytes -or
      (Get-FileHash -Algorithm SHA256 -LiteralPath $fixturePath).Hash.ToLowerInvariant() -ne $datasetFile.headSha256) {
    throw "Canonical dataset fixture fails its accepted byte/hash binding: $($datasetFile.sourcePath)"
  }
  $datasetMountArgs += @('--mount',"type=bind,source=$fixturePath,target=/workspace/$($datasetFile.sourcePath),readonly")
}
if (@($canonicalDatasetManifest.files | ForEach-Object { $_.sourcePath } | Sort-Object -Unique).Count -ne 4) {
  throw 'Canonical dataset manifest does not contain exactly the four expected source paths.'
}
if (-not (Test-Path -LiteralPath $jdkArchive -PathType Leaf) -or
    (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkArchive).Hash.ToLowerInvariant() -ne $expectedJdkSha256) {
  throw 'Pinned local JDK archive is missing or has an unexpected SHA256.'
}
if (-not (Test-Path -LiteralPath $acceptedOverride -PathType Leaf) -or
    (Get-FileHash -Algorithm SHA256 -LiteralPath $acceptedOverride).Hash.ToLowerInvariant() -ne $expectedOverrideSha256) {
  throw 'Accepted Phase 4 read-only source override is missing or has an unexpected SHA256.'
}

$null = New-Item -ItemType Directory -Path $outputDir
Copy-Item -LiteralPath $canonicalDatasetManifestPath -Destination (Join-Path $outputDir 'canonical-dataset-input-manifest.json')
$taskRoot = '/scratch/marker-fixtures'
$innerScript = @'
set -eu
mkdir -p /tmp/jdk /tmp/marker-tools
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
launcher=/cache/sbt-launch-1.11.7.jar
actual_launcher_sha1=$(sha1sum "$launcher" | cut -d ' ' -f 1)
test "$actual_launcher_sha1" = '944fd5977882ceee10eeac579ce3571b0b4cbb5e'
ln -s /tmp/jdk /tmp/marker-tools/jdk-17.0.20.1+1
ln -s "$launcher" /tmp/marker-tools/sbt-launch-1.11.7.jar
for entry in global boot ivy coursier repositories; do ln -s "/cache/$entry" "/tmp/marker-tools/$entry"; done
set +e
python3 /workspace/tests/phase2/run_marker_fixtures.py --task-root /scratch/marker-fixtures --tools-dir /tmp/marker-tools > /scratch/runner.stdout.log 2> /scratch/runner.stderr.log
status=$?
printf '%s\n' "$status" > /scratch/runner.exit-code
exit "$status"
'@
$innerScript = $innerScript.Replace("`r`n", "`n")
$dockerArgs = @(
  'docker','run','--rm','-i','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only',
  '--name',"p11-marker-$Label",'--hostname','localhost','--workdir','/workspace',
  '--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
  '--mount',"type=bind,source=$repoRoot,target=/workspace,readonly",
  $datasetMountArgs,
  '--mount',"type=bind,source=$outputDir,target=/scratch",
  '--mount',"type=bind,source=$jdkArchive,target=/inputs/jdk.tar.gz,readonly",
  '--mount',"type=bind,source=$acceptedOverride,target=/workspace/tests/phase4/Phase4AdversarialSuite.scala,readonly",
  '--mount',"type=volume,source=$cacheVolume,target=/cache",
  '--tmpfs','/tmp:rw,nosuid,exec,size=1g',
  $image,'timeout','--signal=TERM','--kill-after=30s','1200s','bash','-c',$innerScript
)
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$record = [ordered]@{
  phase = 'phase11-local-marker-fixtures'
  label = $Label
  runner = 'tests/phase2/run_marker_fixtures.py'
  runnerSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $fixtureScript).Hash.ToLowerInvariant()
  containerImage = $image
  jdkArchivePath = $jdkArchive
  jdkArchiveSha256 = $expectedJdkSha256
  cachedLauncherSha1 = $expectedLauncherSha1
  cacheVolume = $cacheVolume
  taskRoot = $taskRoot
  dockerArgv = $dockerArgs
  network = 'none'
  cpuLimit = 2
  memoryLimit = '5g'
  pidsLimit = 512
  wallTimeoutSeconds = 1200
  timeoutGraceSeconds = 30
  acceptedPhase4OverridePath = 'target/phase11-build/accepted-phase4/Phase4AdversarialSuite.scala'
  acceptedPhase4OverrideSha256 = $expectedOverrideSha256
  canonicalDatasetManifestPath = 'target/phase11-build/canonical-dataset-input-manifest.json'
  canonicalDatasetManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $outputDir 'canonical-dataset-input-manifest.json')).Hash.ToLowerInvariant()
  canonicalDatasetMounts = @($canonicalDatasetManifest.files | ForEach-Object { [ordered]@{sourcePath=$_.sourcePath;containerTarget="/workspace/$($_.sourcePath)";readOnly=$true;bytes=$_.headBytes;sha256=$_.headSha256} })
  sourceMountReadOnly = $true
  generatedOutput = "target/phase11-build/marker-$Label/"
  startedUtc = $startedUtc
}
$record | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'argv.json') -Encoding utf8

$dockerExe = $dockerArgs[0]
$dockerArgList = $dockerArgs[1..($dockerArgs.Count - 1)]
$dockerStdoutPath = Join-Path $outputDir 'container.stdout.log'
$dockerStderrPath = Join-Path $outputDir 'container.stderr.log'
& $dockerExe @dockerArgList 1> $dockerStdoutPath 2> $dockerStderrPath
$dockerExitCode = $LASTEXITCODE
@"
container exit code: $dockerExitCode
"@ | Set-Content -LiteralPath (Join-Path $outputDir 'container.terminal.txt') -Encoding utf8
$finishedUtc = (Get-Date).ToUniversalTime().ToString('o')
$runnerStdoutPath = Join-Path $outputDir 'runner.stdout.log'
$runnerStderrPath = Join-Path $outputDir 'runner.stderr.log'
$runnerExitCodePath = Join-Path $outputDir 'runner.exit-code'
$result = [ordered]@{
  phase = 'phase11-local-marker-fixtures'
  label = $Label
  exitCode = $dockerExitCode
  startedUtc = $startedUtc
  finishedUtc = $finishedUtc
  argvPath = 'argv.json'
  containerStdoutPath = 'container.stdout.log'
  containerStdoutSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $outputDir 'container.stdout.log')).Hash.ToLowerInvariant()
  containerStderrPath = 'container.stderr.log'
  containerStderrSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $outputDir 'container.stderr.log')).Hash.ToLowerInvariant()
  terminalReceiptPath = 'container.terminal.txt'
  runnerStdoutPath = if (Test-Path -LiteralPath $runnerStdoutPath) { 'runner.stdout.log' } else { $null }
  runnerStdoutSha256 = if (Test-Path -LiteralPath $runnerStdoutPath) { (Get-FileHash -Algorithm SHA256 -LiteralPath $runnerStdoutPath).Hash.ToLowerInvariant() } else { $null }
  runnerStderrPath = if (Test-Path -LiteralPath $runnerStderrPath) { 'runner.stderr.log' } else { $null }
  runnerStderrSha256 = if (Test-Path -LiteralPath $runnerStderrPath) { (Get-FileHash -Algorithm SHA256 -LiteralPath $runnerStderrPath).Hash.ToLowerInvariant() } else { $null }
  runnerExitCodePath = if (Test-Path -LiteralPath $runnerExitCodePath) { 'runner.exit-code' } else { $null }
  taskRoot = $taskRoot
}
$result | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $outputDir 'result.json') -Encoding utf8
if ($dockerExitCode -ne 0) { throw "Marker fixture container failed with exit code $dockerExitCode; see $outputDir" }
