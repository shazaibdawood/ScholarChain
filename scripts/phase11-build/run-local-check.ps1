#requires -Version 7.0
[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidateSet(
    'check',
    'core/test',
    'hadoop/test',
    'entityResolution/test',
    'sparkAnalytics/test',
    'storage/test',
    'rag/test',
    'services/test',
    'root/Test/testOnly *Phase11*',
    'root/Test/testOnly *Phase11* *Phase8*',
    'root/Test/testOnly *Phase11TemporalOracle*',
    'root/Test/runMain Source25CommunityOutputCheck /phase6-fixtures/acquired-connected inclusive1900-2000 inclusive2001-2024',
    'root/Test/definedTests',
    'storage/StorageAwsContract/compile'
  )]
  [string]$Task,
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-z0-9-]{1,48}$')]
  [string]$Label
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$buildRoot = Join-Path $repoRoot 'target\phase11-build'
$outputDir = Join-Path $buildRoot $Label
if (Test-Path -LiteralPath $outputDir) {
  throw "Refusing to overwrite existing output: $outputDir"
}
$null = New-Item -ItemType Directory -Path $outputDir
$ignorePath = "target/phase11-build/$Label/stdout.log"
git -C $repoRoot check-ignore --quiet --no-index -- $ignorePath
if ($LASTEXITCODE -ne 0) {
  throw "Generated output is not ignored: $ignorePath"
}
$containerImage = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$jdkSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$expectedJdkSha256 = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
if (-not (Test-Path -LiteralPath $jdkSource -PathType Leaf) -or (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkSource).Hash.ToLowerInvariant() -ne $expectedJdkSha256) { throw 'Pinned local JDK archive is missing or has an unexpected SHA256.' }
$fixtureSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-source25-experiment\acquired-connected\output'
$fixtureContainerRoot = '/phase6-fixtures/acquired-connected'
$innerScript = @'
set -eu
case "$SCHOLARCHAIN_SBT_TASK" in
  'services/test'|'core/test'|'hadoop/test'|'entityResolution/test'|'sparkAnalytics/test'|'storage/test'|'rag/test'|'root/Test/testOnly *Phase11*'|'root/Test/testOnly *Phase11* *Phase8*'|'root/Test/testOnly *Phase11TemporalOracle*'|'root/Test/runMain Source25CommunityOutputCheck /phase6-fixtures/acquired-connected inclusive1900-2000 inclusive2001-2024'|'root/Test/definedTests'|'storage/StorageAwsContract/compile'|'check') ;;
  *) printf 'disallowed sbt task: %s\n' "$SCHOLARCHAIN_SBT_TASK" >&2; exit 64 ;;
esac
rm -rf /tmp/jdk
mkdir /tmp/jdk
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export COURSIER_CACHE=/cache/coursier
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_LOCAL_HOSTNAME=localhost
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set +e
/tmp/jdk/bin/java -Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true -Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar "$SCHOLARCHAIN_SBT_TASK" > "/workspace/target/phase11-build/$SCHOLARCHAIN_RUN_LABEL/stdout.log" 2> "/workspace/target/phase11-build/$SCHOLARCHAIN_RUN_LABEL/stderr.log"
status=$?
printf '%s\n' "$status" > "/workspace/target/phase11-build/$SCHOLARCHAIN_RUN_LABEL/exit-code"
exit "$status"
'@
$innerScript = $innerScript.Replace("`r`n", "`n")
$overridePath = Join-Path $buildRoot 'accepted-phase4\Phase4AdversarialSuite.scala'
$overrideSource = $null
$overrideSha256 = $null
$overrideGitBlob = $null
$dockerArgs = @(
  'docker','run','--rm','-i','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only',
  '--name',"p11-local-$Label",'--hostname','localhost','--workdir','/workspace',
  '--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
  '--env',"SCHOLARCHAIN_SBT_TASK=$Task",'--env',"SCHOLARCHAIN_RUN_LABEL=$Label",
  '--mount',"type=bind,source=$repoRoot,target=/workspace",
  '--mount',"type=bind,source=$overridePath,target=/workspace/tests/phase4/Phase4AdversarialSuite.scala,readonly",
  '--mount','type=volume,source=scholarchain-p6-cache-source25-1021,target=/cache',
  '--mount',"type=bind,source=$jdkSource,target=/inputs/jdk.tar.gz,readonly",
  '--tmpfs','/tmp:rw,nosuid,exec,size=1g',
  $containerImage,'timeout','--signal=TERM','--kill-after=30s','1200s','bash','-c',$innerScript
)
$usesFixture = $Task -in @('root/Test/testOnly *Phase11*','root/Test/testOnly *Phase11* *Phase8*','root/Test/runMain Source25CommunityOutputCheck /phase6-fixtures/acquired-connected inclusive1900-2000 inclusive2001-2024','check')
$fixtureManifestPath = $null
$fixtureManifestSha256 = $null
$legacyFixtureManifestPath = $null
$legacyFixtureManifestSha256 = $null
$sourceInventoryPath = $null
$sourceInventorySha256 = $null
$sourceInventoryFileCount = 0
$excludedPath = Join-Path $repoRoot 'tests\phase4\Phase4AdversarialSuite.scala'
$initialState = Get-Content -LiteralPath (Join-Path $repoRoot 'docs\agent-runs\phase-11\local-20261117\initial-state.json') -Raw | ConvertFrom-Json -ErrorAction Stop
$excludedInitial = $initialState.excluded
$excludedPreSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $excludedPath).Hash.ToLowerInvariant()
if ((Get-Item -LiteralPath $excludedPath).Length -ne $excludedInitial.bytes -or $excludedPreSha256 -ne $excludedInitial.sha256) { throw 'Excluded Phase 4 source differs from initial-state binding.' }
$sourceInputPathSetUnchanged = $null
$sourceInputPathSetDifference = @()
$canonicalDatasetManifestPath = $null
$canonicalDatasetManifestSha256 = $null
$canonicalDatasetMounts = @()
$gitPreflightManifestPath = $null
$gitPreflightManifestSha256 = $null
$prepareArgs = @('--repo',$repoRoot,'--build-root',$buildRoot)
if ($Task -eq 'check') { $prepareArgs += '--include-datasets' }
& python (Join-Path $PSScriptRoot 'prepare-inputs.py') @prepareArgs
if ($LASTEXITCODE -ne 0) { throw 'Phase 11 input preparation failed.' }
$overrideSource = Get-Item -LiteralPath $overridePath -Force -ErrorAction Stop
$overrideSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $overridePath).Hash.ToLowerInvariant()
$overrideGitBlob = (& git -C $repoRoot hash-object -- $overridePath).Trim()
$sourceInventory = Get-Content -LiteralPath (Join-Path $buildRoot 'source-input-hash-inventory.json') -Raw | ConvertFrom-Json -ErrorAction Stop
$overrideReceipt = @($sourceInventory.executionOverrides | Where-Object { $_.sourcePath -eq 'tests/phase4/Phase4AdversarialSuite.scala' })
if ($overrideReceipt.Count -ne 1 -or $overrideReceipt[0].acceptedHead -ne '24cd0554a98652fa0886673c61c7bb12a7c07945' -or $overrideReceipt[0].gitBlob -ne $overrideGitBlob -or $overrideReceipt[0].sha256 -ne $overrideSha256 -or $overrideReceipt[0].bytes -ne $overrideSource.Length) { throw 'Accepted baseline execution override receipt mismatch.' }
$commonSourceInventoryPath = Join-Path $buildRoot 'source-input-hash-inventory.json'
$commonGitPreflightPath = Join-Path $buildRoot 'git-env-preflight.json'
$sourceInventoryPath = Join-Path $outputDir 'source-input-hash-inventory.json'
$gitPreflightManifestPath = Join-Path $outputDir 'git-env-preflight.json'
foreach ($snapshotPath in @($sourceInventoryPath,$gitPreflightManifestPath)) {
  if (Test-Path -LiteralPath $snapshotPath) { throw "Refusing to overwrite per-run receipt: $snapshotPath" }
}
[IO.File]::Copy($commonSourceInventoryPath,$sourceInventoryPath,$false)
[IO.File]::Copy($commonGitPreflightPath,$gitPreflightManifestPath,$false)
if ($Task -eq 'check') {
  $commonCanonicalDatasetManifestPath = Join-Path $buildRoot 'canonical-dataset-inputs\input-manifest.json'
  $canonicalDatasetManifestPath = Join-Path $outputDir 'canonical-dataset-input-manifest.json'
  if (Test-Path -LiteralPath $canonicalDatasetManifestPath) { throw "Refusing to overwrite per-run receipt: $canonicalDatasetManifestPath" }
  [IO.File]::Copy($commonCanonicalDatasetManifestPath,$canonicalDatasetManifestPath,$false)
}
$sourceInventory = Get-Content -LiteralPath $sourceInventoryPath -Raw | ConvertFrom-Json -ErrorAction Stop
$sourceInventoryFileCount = $sourceInventory.files.Count
$sourceInventorySha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceInventoryPath).Hash.ToLowerInvariant()
foreach ($sourceFile in $sourceInventory.files) {
  $sourceFilePath = Join-Path $repoRoot $sourceFile.path
  if (-not (Test-Path -LiteralPath $sourceFilePath -PathType Leaf)) { throw "Source input inventory file is missing: $($sourceFile.path)" }
  $sourceItem = Get-Item -LiteralPath $sourceFilePath -Force
  if ($sourceItem.Length -ne $sourceFile.bytes -or (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceFilePath).Hash.ToLowerInvariant() -ne $sourceFile.sha256) { throw "Source input changed after its inventory was captured: $($sourceFile.path)" }
}
$gitPreflightManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $gitPreflightManifestPath).Hash.ToLowerInvariant()
$legacyParentsBefore = @()
$legacyParentTargets = @()
if ($usesFixture) {
  if (-not (Test-Path -LiteralPath $fixtureSource -PathType Container)) {
    throw "Required Phase 6 acquired fixture output is missing: $fixtureSource"
  }
  $fixtureFiles = @(Get-ChildItem -LiteralPath $fixtureSource -File -Recurse | Sort-Object FullName)
  if ($fixtureFiles.Count -eq 0) {
    throw "Required Phase 6 acquired fixture output is empty: $fixtureSource"
  }
  $fixtureEntries = foreach ($fixtureFile in $fixtureFiles) {
    [ordered]@{
      relativePath = $fixtureFile.FullName.Substring($fixtureSource.Length).TrimStart('\').Replace('\','/')
      bytes = $fixtureFile.Length
      sha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $fixtureFile.FullName).Hash.ToLowerInvariant()
    }
  }
  $fixtureManifest = [ordered]@{
    hostRoot = $fixtureSource
    containerRoot = $fixtureContainerRoot
    readOnly = $true
    files = @($fixtureEntries)
  }
  $fixtureManifestPath = Join-Path $outputDir 'phase6-fixture-input-manifest.json'
  $fixtureManifest | ConvertTo-Json -Depth 8 -Compress | Set-Content -LiteralPath $fixtureManifestPath -Encoding utf8
  $fixtureManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $fixtureManifestPath).Hash.ToLowerInvariant()
  $fixtureArgs = @(
    '--env',"SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT=$fixtureContainerRoot",
    '--env',"SCHOLARCHAIN_PHASE8_ACQUIRED_FIXTURE_ROOT=$fixtureContainerRoot",
    '--mount',"type=bind,source=$fixtureSource,target=$fixtureContainerRoot,readonly"
  )
  $imageIndex = [Array]::IndexOf($dockerArgs,$containerImage)
  $dockerArgs = @(
    $dockerArgs[0..($imageIndex - 1)] +
    $fixtureArgs +
    $dockerArgs[$imageIndex..($dockerArgs.Count - 1)]
  )
}
if ($Task -eq 'check') {
  $legacyRoot = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain'
  $graphSource = Join-Path $legacyRoot 'datasets\phase6\synthetic\graph-export\schema_version=1'
  $decisionsSource = Join-Path $legacyRoot 'datasets\phase6\synthetic\decisions.json'
  $sourceDecisionsSource = Join-Path $legacyRoot 'docs\agent-runs\phase-06\continuation-native-20261020\source-resolution\source-decisions.json'
  $syntheticParentRelative = 'datasets/phase6/synthetic'
  $sourceResolutionParentRelative = 'docs/agent-runs/phase-06/continuation-native-20261020/source-resolution'
  $syntheticParentHost = Join-Path $repoRoot 'datasets\phase6\synthetic'
  $sourceResolutionParentHost = Join-Path $repoRoot 'docs\agent-runs\phase-06\continuation-native-20261020\source-resolution'
  foreach ($parent in @(
    [ordered]@{relative=$syntheticParentRelative;host=$syntheticParentHost;container='/workspace/datasets/phase6/synthetic'},
    [ordered]@{relative=$sourceResolutionParentRelative;host=$sourceResolutionParentHost;container='/workspace/docs/agent-runs/phase-06/continuation-native-20261020/source-resolution'}
  )) {
    $tracked = @(& git -C $repoRoot ls-files -- $parent.relative)
    if ($tracked.Count -ne 0) {
      throw "Legacy fixture parent contains tracked checkout paths and cannot be masked: $($parent.relative)"
    }
    $existsBefore = Test-Path -LiteralPath $parent.host
    $childrenBefore = @()
    if ($existsBefore) {
      $parentItem = Get-Item -LiteralPath $parent.host -Force
      if (-not $parentItem.PSIsContainer -or ($parentItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw "Legacy fixture mount parent is not a plain directory: $($parent.host)"
      }
      $childrenBefore = @(Get-ChildItem -LiteralPath $parent.host -Force)
      if ($childrenBefore.Count -ne 0) {
        throw "Legacy fixture mount parent is non-empty and cannot be masked: $($parent.host)"
      }
    }
    $legacyParentsBefore += [ordered]@{hostPath=$parent.host;containerPath=$parent.container;existsBefore=$existsBefore;trackedPathCount=$tracked.Count;childrenBefore=$childrenBefore.Count}
    $legacyParentTargets += $parent.container
  }

  $expectedGraphFiles = [ordered]@{
    'kind=author-mention/part-00000.jsonl' = [ordered]@{bytes=2892;sha256='98a89da0bca6030992a1b17e07cd0d2504b475a7551e697a4a8ae333f363452b'}
    'kind=author-paper/part-00000.jsonl' = [ordered]@{bytes=7556;sha256='9ac0cdff6eb76d50b8b7ed9fa599d3f6cdcb821258f05ef9ae2852a3d45f124c'}
    'kind=pair-candidate/part-00000.jsonl' = [ordered]@{bytes=3696;sha256='08cd96eb6144758d2d1bd4cded9eba18999ddb5717a2469c0ece345cb9f8ed2a'}
    'kind=work/part-00000.jsonl' = [ordered]@{bytes=5546;sha256='ed2af6c37173f517c1c031a758b532708069fcc2056714e45e8779f024d5407c'}
  }
  if (-not (Test-Path -LiteralPath $graphSource -PathType Container)) {
    throw "Required legacy graph fixture directory is missing: $graphSource"
  }
  $graphDirectories = @(Get-ChildItem -LiteralPath $graphSource -Directory -Recurse -Force)
  if (@($graphDirectories | Where-Object { $_.Attributes -band [IO.FileAttributes]::ReparsePoint }).Count -ne 0) {
    throw 'Legacy graph fixture contains a reparse point.'
  }
  $graphFiles = @(Get-ChildItem -LiteralPath $graphSource -File -Recurse -Force)
  if ($graphFiles.Count -ne $expectedGraphFiles.Count) {
    throw "Legacy graph fixture file count changed: expected $($expectedGraphFiles.Count), found $($graphFiles.Count)"
  }
  $legacyFileReceipts = @()
  foreach ($file in $graphFiles) {
    $relative = $file.FullName.Substring($graphSource.Length + 1).Replace('\','/')
    if (-not $expectedGraphFiles.Contains($relative)) {
      throw "Unexpected legacy graph fixture file: $relative"
    }
    $expected = $expectedGraphFiles[$relative]
    $sha = (Get-FileHash -Algorithm SHA256 -LiteralPath $file.FullName).Hash.ToLowerInvariant()
    if ($file.Length -ne $expected.bytes -or $sha -ne $expected.sha256) {
      throw "Legacy graph fixture does not match its pinned bytes and hash: $relative"
    }
    $legacyFileReceipts += [ordered]@{relativePath=$relative;hostPath=$file.FullName;bytes=$file.Length;sha256=$sha}
  }
  foreach ($source in @(
    [ordered]@{path=$decisionsSource;relative='datasets/phase6/synthetic/decisions.json';bytes=3816;sha256='a27601b4f4d71791c644f101fd46b95c53b1c6fb5c3fd747fe1160f2e8cd9b4c'},
    [ordered]@{path=$sourceDecisionsSource;relative='docs/agent-runs/phase-06/continuation-native-20261020/source-resolution/source-decisions.json';bytes=289563;sha256='e16c80963c11c7bbf5d350d383bc1bea08f7d8ee8aefdA3499682e53caa851b0'.ToLowerInvariant()}
  )) {
    if (-not (Test-Path -LiteralPath $source.path -PathType Leaf)) {
      throw "Required legacy fixture file is missing: $($source.path)"
    }
    $item = Get-Item -LiteralPath $source.path -Force
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
      throw "Legacy fixture file cannot be a reparse point: $($source.path)"
    }
    $sha = (Get-FileHash -Algorithm SHA256 -LiteralPath $source.path).Hash.ToLowerInvariant()
    if ($item.Length -ne $source.bytes -or $sha -ne $source.sha256) {
      throw "Legacy fixture does not match its pinned bytes and hash: $($source.path)"
    }
    try {
      Get-Content -LiteralPath $source.path -Raw | ConvertFrom-Json -ErrorAction Stop | Out-Null
    } catch {
      throw "Legacy fixture is not valid JSON: $($source.path)"
    }
    $legacyFileReceipts += [ordered]@{relativePath=$source.relative;hostPath=$source.path;bytes=$item.Length;sha256=$sha}
  }
  $legacyTotalBytes = [int64]0
  foreach ($receipt in $legacyFileReceipts) { $legacyTotalBytes += [int64]$receipt.bytes }
  if ($legacyTotalBytes -ne 313069) {
    throw 'Legacy fixture input total byte count changed.'
  }
  if (-not (Test-Path -LiteralPath $sourceInventoryPath -PathType Leaf)) {
    throw "Required source input hash inventory is missing: $sourceInventoryPath"
  }
  $sourceInventory = Get-Content -LiteralPath $sourceInventoryPath -Raw | ConvertFrom-Json -ErrorAction Stop
  if ($sourceInventory.checkoutHead -ne (& git -C $repoRoot rev-parse HEAD).Trim() -or $sourceInventory.fileCount -ne $sourceInventory.files.Count -or $sourceInventory.fileCount -lt 85) {
    throw 'Source input inventory does not match the current checkout or dynamic file count.'
  }
  foreach ($sourceFile in $sourceInventory.files) {
    $sourceFilePath = Join-Path $repoRoot $sourceFile.path
    if (-not (Test-Path -LiteralPath $sourceFilePath -PathType Leaf)) {
      throw "Source input inventory file is missing: $($sourceFile.path)"
    }
    $sourceItem = Get-Item -LiteralPath $sourceFilePath -Force
    if ($sourceItem.Length -ne $sourceFile.bytes -or (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceFilePath).Hash.ToLowerInvariant() -ne $sourceFile.sha256) {
      throw "Source input changed since its inventory was captured: $($sourceFile.path)"
    }
  }
  $sourceInventoryFileCount = $sourceInventory.files.Count
  $sourceInventorySha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceInventoryPath).Hash.ToLowerInvariant()

  if (-not (Test-Path -LiteralPath $canonicalDatasetManifestPath -PathType Leaf)) {
    throw "Canonical dataset input manifest is missing: $canonicalDatasetManifestPath"
  }
  $canonicalDatasetManifest = Get-Content -LiteralPath $canonicalDatasetManifestPath -Raw | ConvertFrom-Json -ErrorAction Stop
  $canonicalDatasetManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $canonicalDatasetManifestPath).Hash.ToLowerInvariant()
  if ($canonicalDatasetManifest.sourceCommit -ne (& git -C $repoRoot rev-parse HEAD).Trim() -or $canonicalDatasetManifest.manifestSha256 -ne '371e65562601f337aa449c8e7087918ab0973f2b697dfc86e4a5b4df0d57e227' -or $canonicalDatasetManifest.fixtureCount -ne 4 -or $canonicalDatasetManifest.files.Count -ne 4) {
    throw 'Canonical dataset inputs do not match the pinned HEAD and unchanged manifest.'
  }
  $expectedDatasetTargets = @(
    'datasets/samples/acquired/dblp.metadata',
    'datasets/samples/acquired/openalex.metadata',
    'datasets/samples/acquired/orcid.metadata',
    'datasets/samples/acquired/crossref.metadata'
  )
  foreach ($datasetFile in $canonicalDatasetManifest.files) {
    if ($datasetFile.sourcePath -notin $expectedDatasetTargets) {
      throw "Unexpected canonical dataset source path: $($datasetFile.sourcePath)"
    }
    $fixturePath = [IO.Path]::GetFullPath($datasetFile.hostFixturePath)
    $fixtureRoot = [IO.Path]::GetFullPath((Join-Path $buildRoot 'canonical-dataset-inputs'))
    $fixtureRootPrefix = $fixtureRoot.TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
    if (-not $fixturePath.StartsWith($fixtureRootPrefix,[StringComparison]::OrdinalIgnoreCase) -or -not (Test-Path -LiteralPath $fixturePath -PathType Leaf)) {
      throw "Canonical dataset input is outside its generated fixture directory: $fixturePath"
    }
    $fixtureItem = Get-Item -LiteralPath $fixturePath -Force
    $fixtureHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $fixturePath).Hash.ToLowerInvariant()
    if ($fixtureItem.Length -ne $datasetFile.headBytes -or $fixtureHash -ne $datasetFile.headSha256 -or $datasetFile.headSha256 -ne $datasetFile.manifestExpectedSha256 -or $datasetFile.headBytes -ne $datasetFile.manifestExpectedBytes) {
      throw "Canonical dataset fixture fails manifest byte/hash binding: $($datasetFile.dataset)"
    }
    $targetHostPath = Join-Path $repoRoot $datasetFile.sourcePath
    if (-not (Test-Path -LiteralPath $targetHostPath -PathType Leaf) -or (Get-Item -LiteralPath $targetHostPath -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
      throw "Canonical dataset bind target is not an existing plain file: $targetHostPath"
    }
    $containerTarget = '/workspace/' + $datasetFile.sourcePath
    $canonicalDatasetMounts += [ordered]@{dataset=$datasetFile.dataset;hostPath=$fixturePath;containerTarget=$containerTarget;readOnly=$true;bytes=$fixtureItem.Length;sha256=$fixtureHash}
  }
  if ($canonicalDatasetMounts.Count -ne 4 -or @($canonicalDatasetMounts | Where-Object { $_.readOnly -ne $true }).Count -ne 0) {
    throw 'Canonical dataset bind mount set is incomplete or not read-only.'
  }
  if (-not (Test-Path -LiteralPath $gitPreflightManifestPath -PathType Leaf)) {
    throw "Container Git preflight receipt is missing: $gitPreflightManifestPath"
  }
  $gitPreflight = Get-Content -LiteralPath $gitPreflightManifestPath -Raw | ConvertFrom-Json -ErrorAction Stop
  $gitPreflightManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $gitPreflightManifestPath).Hash.ToLowerInvariant()
  if ($gitPreflight.result.topLevel -ne '/workspace' -or $gitPreflight.result.head -ne (& git -C $repoRoot rev-parse HEAD).Trim() -or $gitPreflight.result.branch -ne (& git -C $repoRoot branch --show-current).Trim() -or $gitPreflight.result.stagedDiff -ne 'empty') {
    throw 'Container Git preflight receipt does not confirm the pinned real repository context.'
  }
  $legacyMounts = @(
    [ordered]@{hostPath=$graphSource;containerPath='/workspace/datasets/phase6/synthetic/graph-export/schema_version=1';readOnly=$true;fileCount=4;bytes=19690},
    [ordered]@{hostPath=$decisionsSource;containerPath='/workspace/datasets/phase6/synthetic/decisions.json';readOnly=$true;fileCount=1;bytes=3816},
    [ordered]@{hostPath=$sourceDecisionsSource;containerPath='/workspace/docs/agent-runs/phase-06/continuation-native-20261020/source-resolution/source-decisions.json';readOnly=$true;fileCount=1;bytes=289563}
  )
  $legacyManifest = [ordered]@{purpose='Phase6Native local-test fixture inputs';totalFiles=6;totalBytes=313069;readOnly=$true;tmpfsParents=$legacyParentsBefore;mounts=$legacyMounts;files=$legacyFileReceipts}
  $legacyFixtureManifestPath = Join-Path $outputDir 'phase6-native-fixture-input-manifest.json'
  $legacyManifest | ConvertTo-Json -Depth 8 -Compress | Set-Content -LiteralPath $legacyFixtureManifestPath -Encoding utf8
  $legacyFixtureManifestSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $legacyFixtureManifestPath).Hash.ToLowerInvariant()
  $legacyMountArgs = @(
    '--tmpfs','/workspace/datasets/phase6/synthetic:rw,nosuid,size=1m',
    '--tmpfs','/workspace/docs/agent-runs/phase-06/continuation-native-20261020/source-resolution:rw,nosuid,size=1m',
    '--mount',"type=bind,source=$graphSource,target=/workspace/datasets/phase6/synthetic/graph-export/schema_version=1,readonly",
    '--mount',"type=bind,source=$decisionsSource,target=/workspace/datasets/phase6/synthetic/decisions.json,readonly",
    '--mount',"type=bind,source=$sourceDecisionsSource,target=/workspace/docs/agent-runs/phase-06/continuation-native-20261020/source-resolution/source-decisions.json,readonly"
  )
  $imageIndex = [Array]::IndexOf($dockerArgs,$containerImage)
  $dockerArgs = @(
    $dockerArgs[0..($imageIndex - 1)] +
    $legacyMountArgs +
    $dockerArgs[$imageIndex..($dockerArgs.Count - 1)]
  )
  $canonicalDatasetMountArgs = @()
  foreach ($datasetMount in $canonicalDatasetMounts) {
    $canonicalDatasetMountArgs += @('--mount',"type=bind,source=$($datasetMount.hostPath),target=$($datasetMount.containerTarget),readonly")
  }
  $imageIndex = [Array]::IndexOf($dockerArgs,$containerImage)
  $dockerArgs = @(
    $dockerArgs[0..($imageIndex - 1)] +
    $canonicalDatasetMountArgs +
    $dockerArgs[$imageIndex..($dockerArgs.Count - 1)]
  )
  $gitContextArgs = @(
    '--env','GIT_DIR=/workspace/.git',
    '--env','GIT_COMMON_DIR=/workspace/.git',
    '--env','GIT_WORK_TREE=/workspace',
    '--env','GIT_OPTIONAL_LOCKS=0',
    '--env','GIT_CONFIG_COUNT=1',
    '--env','GIT_CONFIG_KEY_0=safe.directory',
    '--env','GIT_CONFIG_VALUE_0=/workspace'
  )
  $imageIndex = [Array]::IndexOf($dockerArgs,$containerImage)
  $dockerArgs = @(
    $dockerArgs[0..($imageIndex - 1)] +
    $gitContextArgs +
    $dockerArgs[$imageIndex..($dockerArgs.Count - 1)]
  )
}
$innerArgv = @(
  '/tmp/jdk/bin/java','-Dsbt.global.base=/cache/global','-Dsbt.boot.directory=/cache/boot','-Dsbt.ivy.home=/cache/ivy',
  '-Dsbt.override.build.repos=true','-Dsbt.repository.config=/cache/repositories','-Dsbt.supershell=false','-Dsbt.log.noformat=true',
  '-Xmx1g','-XX:ActiveProcessorCount=2','-jar','/cache/sbt-launch-1.11.7.jar',$Task
)
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$record = [ordered]@{
  phase = 'phase11-local'
  label = $Label
  task = $Task
  containerImage = $containerImage
  dockerArgv = $dockerArgs
  innerArgv = $innerArgv
  network = 'none'
  cpuLimit = 2
  memoryLimit = '5g'
  pidsLimit = 512
  wallTimeoutSeconds = 1200
  timeoutGraceSeconds = 30
  containerCommandPrefix = @('timeout','--signal=TERM','--kill-after=30s','1200s')
  fixtureHostRoot = if ($usesFixture) { $fixtureSource } else { $null }
  fixtureContainerRoot = if ($usesFixture) { $fixtureContainerRoot } else { $null }
  fixtureReadOnly = if ($usesFixture) { $true } else { $null }
  executionOverride = [ordered]@{sourcePath='tests/phase4/Phase4AdversarialSuite.scala';artifactPath='target/phase11-build/accepted-phase4/Phase4AdversarialSuite.scala';mountTarget='/workspace/tests/phase4/Phase4AdversarialSuite.scala';acceptedHead=$sourceInventory.checkoutHead;gitBlob=$overrideGitBlob;bytes=$overrideSource.Length;sha256=$overrideSha256;readOnly=$true;excludedWorkingPathPreSha256=$excludedPreSha256;excludedWorkingPathPostSha256=$null}
  fixtureManifestPath = if ($usesFixture) { "target/phase11-build/$Label/phase6-fixture-input-manifest.json" } else { $null }
  fixtureManifestSha256 = $fixtureManifestSha256
  legacyFixtureManifestPath = if ($Task -eq 'check') { "target/phase11-build/$Label/phase6-native-fixture-input-manifest.json" } else { $null }
  legacyFixtureManifestSha256 = $legacyFixtureManifestSha256
  legacyMountPointParentsBefore = $legacyParentsBefore
  legacyContainerTmpfsParents = $legacyParentTargets
  sourceInputInventoryPath = if ($sourceInventoryPath) { "target/phase11-build/$Label/source-input-hash-inventory.json" } else { $null }
  sourceInputInventorySha256 = $sourceInventorySha256
  sourceInputInventoryFileCount = $sourceInventoryFileCount
  canonicalDatasetManifestPath = if ($canonicalDatasetManifestPath) { "target/phase11-build/$Label/canonical-dataset-input-manifest.json" } else { $null }
  canonicalDatasetManifestSha256 = $canonicalDatasetManifestSha256
  canonicalDatasetMounts = $canonicalDatasetMounts
  gitPreflightManifestPath = if ($gitPreflightManifestPath) { "target/phase11-build/$Label/git-env-preflight.json" } else { $null }
  gitPreflightManifestSha256 = $gitPreflightManifestSha256
  generatedOutput = "target/phase11-build/$Label/"
  startedUtc = $startedUtc
}
$record | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'argv.json') -Encoding utf8
$dockerExe = $dockerArgs[0]
$dockerArgList = $dockerArgs[1..($dockerArgs.Count - 1)]
$bootstrapStdoutPath = Join-Path $outputDir 'docker-bootstrap.stdout.log'
$bootstrapStderrPath = Join-Path $outputDir 'docker-bootstrap.stderr.log'
$null = New-Item -ItemType File -Path $bootstrapStdoutPath
$null = New-Item -ItemType File -Path $bootstrapStderrPath
& $dockerExe @dockerArgList 1> $bootstrapStdoutPath 2> $bootstrapStderrPath
$exitCode = $LASTEXITCODE
$bootstrapExitPath = Join-Path $outputDir 'docker-bootstrap.exit-code'
Set-Content -LiteralPath $bootstrapExitPath -Value ([string]$exitCode) -Encoding ascii
if ($sourceInventoryPath) {
  foreach ($sourceFile in $sourceInventory.files) {
    $sourceFilePath = Join-Path $repoRoot $sourceFile.path
    $sourceItem = Get-Item -LiteralPath $sourceFilePath -Force -ErrorAction Stop
    if ($sourceItem.Length -ne $sourceFile.bytes -or (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceFilePath).Hash.ToLowerInvariant() -ne $sourceFile.sha256) { throw "Source input changed during the bounded container run: $($sourceFile.path)" }
  }
  $excludedPostSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $excludedPath).Hash.ToLowerInvariant()
  if ((Get-Item -LiteralPath $excludedPath).Length -ne $excludedInitial.bytes -or $excludedPostSha256 -ne $excludedInitial.sha256) { throw 'Excluded Phase 4 working file changed during bounded run.' }
  if ((Get-Item -LiteralPath $overridePath).Length -ne $overrideSource.Length -or (Get-FileHash -Algorithm SHA256 -LiteralPath $overridePath).Hash.ToLowerInvariant() -ne $overrideSha256 -or (& git -C $repoRoot hash-object -- $overridePath).Trim() -ne $overrideGitBlob) { throw 'Accepted baseline override artifact changed during bounded run.' }
  $pathListOutput = @(& python (Join-Path $PSScriptRoot 'prepare-inputs.py') --repo $repoRoot --paths-only)
  if ($LASTEXITCODE -ne 0) { throw 'Phase 11 source path-set postflight could not enumerate current inputs.' }
  $currentInputPaths = @(($pathListOutput -join "`n") | ConvertFrom-Json -ErrorAction Stop)
  $expectedInputPaths = @($sourceInventory.files | ForEach-Object { $_.path })
  $pathSetDifference = @(Compare-Object -ReferenceObject $expectedInputPaths -DifferenceObject $currentInputPaths -CaseSensitive)
  if ($pathSetDifference.Count -gt 0) {
    $sourceInputPathSetUnchanged = $false
    $sourceInputPathSetDifference = @($pathSetDifference | ForEach-Object { [ordered]@{side=$_.SideIndicator;path=$_.InputObject} })
  } else { $sourceInputPathSetUnchanged = $true }
  if ((Get-FileHash -Algorithm SHA256 -LiteralPath $sourceInventoryPath).Hash.ToLowerInvariant() -ne $sourceInventorySha256) { throw 'Source inventory receipt changed during the bounded container run.' }
}
$stdoutPath = Join-Path $outputDir 'stdout.log'
$stderrPath = Join-Path $outputDir 'stderr.log'
$stdoutExists = Test-Path -LiteralPath $stdoutPath -PathType Leaf
$stderrExists = Test-Path -LiteralPath $stderrPath -PathType Leaf
$stdoutBytes = if ($stdoutExists) { (Get-Item -LiteralPath $stdoutPath).Length } else { 0 }
$stderrBytes = if ($stderrExists) { (Get-Item -LiteralPath $stderrPath).Length } else { 0 }
$stdoutSha256 = if ($stdoutExists) { (Get-FileHash -Algorithm SHA256 -LiteralPath $stdoutPath).Hash.ToLowerInvariant() } else { $null }
$stderrSha256 = if ($stderrExists) { (Get-FileHash -Algorithm SHA256 -LiteralPath $stderrPath).Hash.ToLowerInvariant() } else { $null }
$bootstrapStdoutSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $bootstrapStdoutPath).Hash.ToLowerInvariant()
$bootstrapStderrSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $bootstrapStderrPath).Hash.ToLowerInvariant()
$summary = [ordered]@{
  phase = 'phase11-local'
  label = $Label
  task = $Task
  exitCode = $exitCode
  startedUtc = $startedUtc
  finishedUtc = (Get-Date).ToUniversalTime().ToString('o')
  stdoutPath = "target/phase11-build/$Label/stdout.log"
  stderrPath = "target/phase11-build/$Label/stderr.log"
  sbtLogsCreated = ($stdoutExists -and $stderrExists)
  bootstrapExitCodePath = "target/phase11-build/$Label/docker-bootstrap.exit-code"
  bootstrapStdoutPath = "target/phase11-build/$Label/docker-bootstrap.stdout.log"
  bootstrapStderrPath = "target/phase11-build/$Label/docker-bootstrap.stderr.log"
  bootstrapStdoutSha256 = $bootstrapStdoutSha256
  bootstrapStderrSha256 = $bootstrapStderrSha256
  fixtureManifestSha256 = $fixtureManifestSha256
  legacyFixtureManifestSha256 = $legacyFixtureManifestSha256
  executionOverride = [ordered]@{sourcePath='tests/phase4/Phase4AdversarialSuite.scala';artifactPath='target/phase11-build/accepted-phase4/Phase4AdversarialSuite.scala';mountTarget='/workspace/tests/phase4/Phase4AdversarialSuite.scala';acceptedHead=$sourceInventory.checkoutHead;gitBlob=$overrideGitBlob;bytes=$overrideSource.Length;sha256=$overrideSha256;readOnly=$true;excludedWorkingPathPreSha256=$excludedPreSha256;excludedWorkingPathPostSha256=$excludedPostSha256;overrideUnchanged=((Get-FileHash -Algorithm SHA256 -LiteralPath $overridePath).Hash.ToLowerInvariant() -eq $overrideSha256)}
  sourceInputInventoryPath = if ($sourceInventoryPath) { "target/phase11-build/$Label/source-input-hash-inventory.json" } else { $null }
  sourceInputInventorySha256 = $sourceInventorySha256
  sourceInputPathSetUnchanged = $sourceInputPathSetUnchanged
  sourceInputPathSetDifference = $sourceInputPathSetDifference
  sourceInputInventoryUnchanged = if ($sourceInventoryPath) { (Get-FileHash -Algorithm SHA256 -LiteralPath $sourceInventoryPath).Hash.ToLowerInvariant() -eq $sourceInventorySha256 } else { $null }
  canonicalDatasetManifestPath = if ($canonicalDatasetManifestPath) { "target/phase11-build/$Label/canonical-dataset-input-manifest.json" } else { $null }
  canonicalDatasetManifestSha256 = $canonicalDatasetManifestSha256
  canonicalDatasetManifestUnchanged = if ($canonicalDatasetManifestPath) { (Get-FileHash -Algorithm SHA256 -LiteralPath $canonicalDatasetManifestPath).Hash.ToLowerInvariant() -eq $canonicalDatasetManifestSha256 } else { $null }
  canonicalDatasetMounts = $canonicalDatasetMounts
  gitPreflightManifestPath = if ($gitPreflightManifestPath) { "target/phase11-build/$Label/git-env-preflight.json" } else { $null }
  gitPreflightManifestSha256 = $gitPreflightManifestSha256
  gitPreflightManifestUnchanged = if ($gitPreflightManifestPath) { (Get-FileHash -Algorithm SHA256 -LiteralPath $gitPreflightManifestPath).Hash.ToLowerInvariant() -eq $gitPreflightManifestSha256 } else { $null }
  legacyMountPointParentsAfter = if ($Task -eq 'check') { @($legacyParentsBefore | ForEach-Object { $parent = Get-Item -LiteralPath $_.hostPath -Force -ErrorAction SilentlyContinue; [ordered]@{hostPath=$_.hostPath;existsAfter=($null -ne $parent);isDirectory=if($parent){$parent.PSIsContainer}else{$false};childrenAfter=if($parent -and $parent.PSIsContainer){@(Get-ChildItem -LiteralPath $_.hostPath -Force).Count}else{$null}} }) } else { @() }
  stdoutBytes = $stdoutBytes
  stderrBytes = $stderrBytes
  stdoutSha256 = $stdoutSha256
  stderrSha256 = $stderrSha256
}
$summary | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'result.json') -Encoding utf8
Get-Content -Raw (Join-Path $outputDir 'result.json')
if ($sourceInputPathSetUnchanged -eq $false) {
  exit 1
}
if ($exitCode -ne 0) {
  exit $exitCode
}
