[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [ValidateSet(
    'storage/scalafmtOnly src/main/scala/edu/uic/scholarchain/storage/Contracts.scala src/main/scala/edu/uic/scholarchain/storage/DynamoStore.scala src/main/scala/edu/uic/scholarchain/storage/StorageCallGuard.scala src/main/scala/edu/uic/scholarchain/storage/Vectors.scala src/main/scala/edu/uic/scholarchain/storage/SemanticIngestion.scala src/main/scala/edu/uic/scholarchain/storage/SemanticPorts.scala src/main/scala/edu/uic/scholarchain/storage/SemanticManifestCodec.scala src/main/scala/edu/uic/scholarchain/storage/FileEmbeddingCache.scala',
    'storage/Test/scalafmtOnly src/test/scala/edu/uic/scholarchain/storage/SemanticPortsSuite.scala',
    'rag/scalafmtOnly src/main/scala/edu/uic/scholarchain/rag/SemanticPreparation.scala',
    'rag/Test/scalafmtOnly src/test/scala/edu/uic/scholarchain/rag/SemanticPreparationSuite.scala',
    'root/Test/scalafmtOnly tests/phase8/Phase8IntegrationSuite.scala',
    'Compile/scalafmtSbt'
  )]
  [string]$Task,
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-z0-9-]{1,48}$')]
  [string]$Label
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$buildRoot = Join-Path $repoRoot 'target\phase8-build'
$outputDir = Join-Path $buildRoot $Label
if (Test-Path -LiteralPath $outputDir) {
  throw "Refusing to overwrite existing output: $outputDir"
}
$null = New-Item -ItemType Directory -Path $outputDir
$ignorePath = "target/phase8-build/$Label/stdout.log"
git -C $repoRoot check-ignore --quiet --no-index -- $ignorePath
if ($LASTEXITCODE -ne 0) {
  throw "Generated output is not ignored: $ignorePath"
}
$containerImage = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$jdkSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$expectedJdkSha256 = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
if (-not (Test-Path -LiteralPath $jdkSource -PathType Leaf) -or (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkSource).Hash.ToLowerInvariant() -ne $expectedJdkSha256) { throw 'Pinned local JDK archive is missing or has an unexpected SHA256.' }
$innerScript = @'
set -eu
case "$SCHOLARCHAIN_SBT_TASK" in
  'storage/scalafmtOnly src/main/scala/edu/uic/scholarchain/storage/Contracts.scala src/main/scala/edu/uic/scholarchain/storage/DynamoStore.scala src/main/scala/edu/uic/scholarchain/storage/StorageCallGuard.scala src/main/scala/edu/uic/scholarchain/storage/Vectors.scala src/main/scala/edu/uic/scholarchain/storage/SemanticIngestion.scala src/main/scala/edu/uic/scholarchain/storage/SemanticPorts.scala src/main/scala/edu/uic/scholarchain/storage/SemanticManifestCodec.scala src/main/scala/edu/uic/scholarchain/storage/FileEmbeddingCache.scala'|'storage/Test/scalafmtOnly src/test/scala/edu/uic/scholarchain/storage/SemanticPortsSuite.scala'|'rag/scalafmtOnly src/main/scala/edu/uic/scholarchain/rag/SemanticPreparation.scala'|'rag/Test/scalafmtOnly src/test/scala/edu/uic/scholarchain/rag/SemanticPreparationSuite.scala'|'root/Test/scalafmtOnly tests/phase8/Phase8IntegrationSuite.scala'|'Compile/scalafmtSbt') ;;
  *) printf 'disallowed sbt task: %s\n' "$SCHOLARCHAIN_SBT_TASK" >&2; exit 64 ;;
esac
rm -rf /tmp/jdk
mkdir /tmp/jdk
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export COURSIER_CACHE=/cache/coursier
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set +e
timeout --signal=TERM --kill-after=30s 1200s /tmp/jdk/bin/java -Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true -Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar "$SCHOLARCHAIN_SBT_TASK" > "/workspace/target/phase8-build/$SCHOLARCHAIN_RUN_LABEL/stdout.log" 2> "/workspace/target/phase8-build/$SCHOLARCHAIN_RUN_LABEL/stderr.log"
status=$?
printf '%s\n' "$status" > "/workspace/target/phase8-build/$SCHOLARCHAIN_RUN_LABEL/exit-code"
exit "$status"
'@
$dockerArgs = @(
  'docker','run','--rm','-i','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only',
  '--name',"p8-local-format-$Label",'--hostname','localhost','--workdir','/workspace',
  '--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
  '--env',"SCHOLARCHAIN_SBT_TASK=$Task",'--env',"SCHOLARCHAIN_RUN_LABEL=$Label",
  '--mount','type=bind,source=C:\s6lc261114,target=/workspace',
  '--mount','type=volume,source=scholarchain-p6-cache-source25-1021,target=/cache',
  '--mount',"type=bind,source=$jdkSource,target=/inputs/jdk.tar.gz,readonly",
  '--tmpfs','/tmp:rw,nosuid,exec,size=1g',
  $containerImage,'bash','-c',$innerScript
)
$innerArgv = @(
  '/tmp/jdk/bin/java','-Dsbt.global.base=/cache/global','-Dsbt.boot.directory=/cache/boot','-Dsbt.ivy.home=/cache/ivy',
  '-Dsbt.override.build.repos=true','-Dsbt.repository.config=/cache/repositories','-Dsbt.supershell=false','-Dsbt.log.noformat=true',
  '-Xmx1g','-XX:ActiveProcessorCount=2','-jar','/cache/sbt-launch-1.11.7.jar',$Task
)
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$record = [ordered]@{
  phase = 'phase8-local'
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
  generatedOutput = "target/phase8-build/$Label/"
  startedUtc = $startedUtc
}
$record | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'argv.json') -Encoding utf8
$dockerExe = $dockerArgs[0]
$dockerArgList = $dockerArgs[1..($dockerArgs.Count - 1)]
& $dockerExe @dockerArgList
$exitCode = $LASTEXITCODE
$stdoutPath = Join-Path $outputDir 'stdout.log'
$stderrPath = Join-Path $outputDir 'stderr.log'
$summary = [ordered]@{
  phase = 'phase8-local'
  label = $Label
  task = $Task
  exitCode = $exitCode
  startedUtc = $startedUtc
  finishedUtc = (Get-Date).ToUniversalTime().ToString('o')
  stdoutPath = "target/phase8-build/$Label/stdout.log"
  stderrPath = "target/phase8-build/$Label/stderr.log"
  stdoutBytes = (Get-Item -LiteralPath $stdoutPath).Length
  stderrBytes = (Get-Item -LiteralPath $stderrPath).Length
  stdoutSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $stdoutPath).Hash.ToLowerInvariant()
  stderrSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $stderrPath).Hash.ToLowerInvariant()
}
$summary | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'result.json') -Encoding utf8
Get-Content -Raw (Join-Path $outputDir 'result.json')
if ($exitCode -ne 0) {
  exit $exitCode
}
