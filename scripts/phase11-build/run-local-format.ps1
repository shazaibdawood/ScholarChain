[CmdletBinding()]
param(
  [Parameter(Mandatory)]
  [string]$Task,
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-z0-9-]{1,48}$')]
  [string]$Label,
  [switch]$ValidateOnly
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$taskParts = @($Task -split ' ')
$taskPaths = @()
if ($true) {
  if ($Task -match '[^A-Za-z0-9_./ -]' -or $Task -match '\s{2,}' -or $taskParts.Count -lt 2) { throw 'Malformed scalafmtOnly task.' }
  $taskPaths = @($taskParts[1..($taskParts.Count - 1)])
  if (@($taskPaths | Select-Object -Unique).Count -ne $taskPaths.Count) { throw 'Duplicate source paths are not allowed.' }
  foreach ($sourcePath in $taskPaths) {
    if ($sourcePath -notmatch '^[A-Za-z0-9_./-]+\.scala$' -or $sourcePath -match '(^|/)\.\.?(/|$)') { throw "Unsafe formatter source path: $sourcePath" }
    if ($taskParts[0] -in @('core/scalafmtOnly','storage/scalafmtOnly','rag/scalafmtOnly','services/scalafmtOnly','entityResolution/scalafmtOnly')) {
      $module = $taskParts[0].Split('/')[0]
      $moduleDirectory = if ($module -eq 'entityResolution') { 'entity-resolution' } else { $module }
      if (-not $sourcePath.StartsWith('src/main/scala/')) { throw "Compile formatter path is outside the main Scala source tree: $sourcePath" }
      $moduleRoot = Join-Path $repoRoot "modules\$moduleDirectory"
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $moduleRoot 'src\main\scala'))
    } elseif ($taskParts[0] -in @('core/Test/scalafmtOnly','storage/Test/scalafmtOnly','rag/Test/scalafmtOnly','services/Test/scalafmtOnly','entityResolution/Test/scalafmtOnly')) {
      $module = $taskParts[0].Split('/')[0]
      $moduleDirectory = if ($module -eq 'entityResolution') { 'entity-resolution' } else { $module }
      if (-not $sourcePath.StartsWith('src/test/scala/')) { throw "Test formatter path is outside the test Scala source tree: $sourcePath" }
      $moduleRoot = Join-Path $repoRoot "modules\$moduleDirectory"
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $moduleRoot 'src\test\scala'))
    } elseif ($taskParts[0] -eq 'root/Test/scalafmtOnly') {
      $allowedPrefix = 'tests/phase11/'
      if (-not $sourcePath.StartsWith($allowedPrefix)) { throw "Root formatter path is outside tests/phase11: $sourcePath" }
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $repoRoot 'tests\phase11'))
    } else { throw 'Only core, storage, RAG, entity-resolution, and Phase 11 test scalafmtOnly tasks are allowed.' }
    $fullPath = if ($taskParts[0] -eq 'root/Test/scalafmtOnly') { [IO.Path]::GetFullPath((Join-Path $repoRoot $sourcePath)) } else { [IO.Path]::GetFullPath((Join-Path $moduleRoot $sourcePath)) }
    if (-not $fullPath.StartsWith($allowedRoot + '\',[StringComparison]::OrdinalIgnoreCase) -or -not (Test-Path -LiteralPath $fullPath -PathType Leaf)) { throw "Formatter path missing or outside its owned source root: $sourcePath" }
    $cursor = $fullPath
    while ($cursor.StartsWith($allowedRoot,[StringComparison]::OrdinalIgnoreCase)) {
      $item = Get-Item -LiteralPath $cursor -Force
      if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Formatter paths cannot traverse reparse points: $sourcePath" }
      if ($cursor -eq $allowedRoot) { break }
      $cursor = Split-Path -Parent $cursor
    }
  }
  if ($taskParts[0] -notmatch '^(core|storage|rag|services)(/Test)?/scalafmtOnly$|^entityResolution(/Test)?/scalafmtOnly$|^root/Test/scalafmtOnly$') { throw 'Invalid scalafmtOnly task selector.' }
}
if ($ValidateOnly) { return }
$buildRoot = Join-Path $repoRoot 'target\phase11-build'
$outputDir = Join-Path $buildRoot "format-$Label"
if (Test-Path -LiteralPath $outputDir) {
  throw "Refusing to overwrite existing output: $outputDir"
}
$null = New-Item -ItemType Directory -Path $outputDir
$ignorePath = "target/phase11-build/format-$Label/stdout.log"
git -C $repoRoot check-ignore --quiet --no-index -- $ignorePath
if ($LASTEXITCODE -ne 0) {
  throw "Generated output is not ignored: $ignorePath"
}
$containerImage = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$jdkSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$expectedJdkSha256 = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
if (-not (Test-Path -LiteralPath $jdkSource -PathType Leaf) -or (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkSource).Hash.ToLowerInvariant() -ne $expectedJdkSha256) { throw 'Pinned local JDK archive is missing or has an unexpected SHA256.' }
$expectedHead = '24cd0554a98652fa0886673c61c7bb12a7c07945'
$head = (& git -C $repoRoot rev-parse HEAD).Trim()
if ($head -ne $expectedHead) { throw "Unexpected accepted input HEAD: $head" }
& git -C $repoRoot diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'Refusing format run: staged diff is not empty.' }
$sourceReceipts = foreach ($sourcePath in $taskPaths) {
  $fullPath = if ($taskParts[0] -eq 'root/Test/scalafmtOnly') { Join-Path $repoRoot $sourcePath } else { Join-Path $moduleRoot $sourcePath }
  $item = Get-Item -LiteralPath $fullPath -Force
  [ordered]@{path=$sourcePath;bytes=$item.Length;sha256=(Get-FileHash -Algorithm SHA256 -LiteralPath $fullPath).Hash.ToLowerInvariant()}
}
$innerScript = @'
set -eu
read -r -a task_parts <<< "$SCHOLARCHAIN_SBT_TASK"
if [ "$SCHOLARCHAIN_SBT_TASK" != 'Compile/scalafmtSbt' ]; then
  if [ "${#task_parts[@]}" -lt 2 ] || printf '%s' "$SCHOLARCHAIN_SBT_TASK" | grep -q '[^A-Za-z0-9_./ -]'; then printf 'malformed formatter task\n' >&2; exit 64; fi
  selector="${task_parts[0]}"
  case "$selector" in
    core/scalafmtOnly|storage/scalafmtOnly|rag/scalafmtOnly|services/scalafmtOnly|entityResolution/scalafmtOnly) expected='src/main/scala/' ;;
    core/Test/scalafmtOnly|storage/Test/scalafmtOnly|rag/Test/scalafmtOnly|services/Test/scalafmtOnly|entityResolution/Test/scalafmtOnly) expected='src/test/scala/' ;;
    root/Test/scalafmtOnly) expected='tests/phase11/' ;;
    *) printf 'disallowed formatter selector\n' >&2; exit 64 ;;
  esac
  for source_path in "${task_parts[@]:1}"; do
    [[ "$source_path" == "$expected"*.scala && "$source_path" != *..* && "$source_path" =~ ^[A-Za-z0-9_./-]+\.scala$ ]] || { printf 'unsafe formatter path: %s\n' "$source_path" >&2; exit 64; }
  done
fi
git -C /workspace rev-parse --show-toplevel | grep -Fx '/workspace' >/dev/null
git -C /workspace rev-parse HEAD | grep -Fx "$SCHOLARCHAIN_EXPECTED_HEAD" >/dev/null
git -C /workspace diff --cached --quiet
rm -rf /tmp/jdk
mkdir /tmp/jdk
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export COURSIER_CACHE=/cache/coursier
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set +e
/tmp/jdk/bin/java -Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true -Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar "$SCHOLARCHAIN_SBT_TASK" > "/workspace/target/phase11-build/format-$SCHOLARCHAIN_RUN_LABEL/stdout.log" 2> "/workspace/target/phase11-build/format-$SCHOLARCHAIN_RUN_LABEL/stderr.log"
status=$?
printf '%s\n' "$status" > "/workspace/target/phase11-build/format-$SCHOLARCHAIN_RUN_LABEL/exit-code"
exit "$status"
'@
$innerScript = $innerScript.Replace("`r`n", "`n")
$dockerArgs = @(
  'docker','run','--rm','-i','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only',
  '--name',"p11-local-format-$Label",'--hostname','localhost','--workdir','/workspace',
  '--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
  '--env',"SCHOLARCHAIN_SBT_TASK=$Task",'--env',"SCHOLARCHAIN_RUN_LABEL=$Label",
  '--env',"SCHOLARCHAIN_EXPECTED_HEAD=$expectedHead",
  '--env','GIT_DIR=/workspace/.git','--env','GIT_COMMON_DIR=/workspace/.git','--env','GIT_WORK_TREE=/workspace','--env','GIT_OPTIONAL_LOCKS=0',
  '--env','GIT_CONFIG_COUNT=1','--env','GIT_CONFIG_KEY_0=safe.directory','--env','GIT_CONFIG_VALUE_0=/workspace',
  '--mount',"type=bind,source=$repoRoot,target=/workspace",
  '--mount','type=volume,source=scholarchain-p6-cache-source25-1021,target=/cache',
  '--mount',"type=bind,source=$jdkSource,target=/inputs/jdk.tar.gz,readonly",
  '--tmpfs','/tmp:rw,nosuid,exec,size=1g',
  $containerImage,'timeout','--signal=TERM','--kill-after=30s','1200s','bash','-c',$innerScript
)
$innerArgv = @(
  '/tmp/jdk/bin/java','-Dsbt.global.base=/cache/global','-Dsbt.boot.directory=/cache/boot','-Dsbt.ivy.home=/cache/ivy',
  '-Dsbt.override.build.repos=true','-Dsbt.repository.config=/cache/repositories','-Dsbt.supershell=false','-Dsbt.log.noformat=true',
  '-Xmx1g','-XX:ActiveProcessorCount=2','-jar','/cache/sbt-launch-1.11.7.jar',$Task
)
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$record = [ordered]@{
  phase = 'phase11-local-format'
  label = $Label
  task = $Task
  containerImage = $containerImage
  dockerArgv = $dockerArgs
  innerArgv = $innerArgv
  network = 'none'
  cpuLimit = 2
  memoryLimit = '5g'
  pidsLimit = 512
  expectedHead = $expectedHead
  formatterInputs = @($sourceReceipts)
  generatedOutput = "target/phase11-build/format-$Label/"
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
$stdoutPath = Join-Path $outputDir 'stdout.log'
$stderrPath = Join-Path $outputDir 'stderr.log'
$stdoutExists = Test-Path -LiteralPath $stdoutPath -PathType Leaf
$stderrExists = Test-Path -LiteralPath $stderrPath -PathType Leaf
$stdoutBytes = if ($stdoutExists) { (Get-Item -LiteralPath $stdoutPath).Length } else { 0 }
$stderrBytes = if ($stderrExists) { (Get-Item -LiteralPath $stderrPath).Length } else { 0 }
$stdoutSha256 = if ($stdoutExists) { (Get-FileHash -Algorithm SHA256 -LiteralPath $stdoutPath).Hash.ToLowerInvariant() } else { $null }
$stderrSha256 = if ($stderrExists) { (Get-FileHash -Algorithm SHA256 -LiteralPath $stderrPath).Hash.ToLowerInvariant() } else { $null }
$summary = [ordered]@{
  phase = 'phase11-local-format'
  label = $Label
  task = $Task
  formatterOutputs = @($sourceReceipts | ForEach-Object { $sourcePath = $_.path; $fullPath = if ($taskParts[0] -eq 'root/Test/scalafmtOnly') { Join-Path $repoRoot $sourcePath } else { Join-Path (Join-Path $repoRoot "modules\$moduleDirectory") $sourcePath }; $item = Get-Item -LiteralPath $fullPath -Force; [ordered]@{path=$sourcePath;bytes=$item.Length;sha256=(Get-FileHash -Algorithm SHA256 -LiteralPath $fullPath).Hash.ToLowerInvariant()} })
  exitCode = $exitCode
  startedUtc = $startedUtc
  finishedUtc = (Get-Date).ToUniversalTime().ToString('o')
  stdoutPath = "target/phase11-build/format-$Label/stdout.log"
  stderrPath = "target/phase11-build/format-$Label/stderr.log"
  sbtLogsCreated = ($stdoutExists -and $stderrExists)
  bootstrapExitCodePath = "target/phase11-build/format-$Label/docker-bootstrap.exit-code"
  bootstrapStdoutPath = "target/phase11-build/format-$Label/docker-bootstrap.stdout.log"
  bootstrapStderrPath = "target/phase11-build/format-$Label/docker-bootstrap.stderr.log"
  bootstrapStdoutSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $bootstrapStdoutPath).Hash.ToLowerInvariant()
  bootstrapStderrSha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $bootstrapStderrPath).Hash.ToLowerInvariant()
  stdoutBytes = $stdoutBytes
  stderrBytes = $stderrBytes
  stdoutSha256 = $stdoutSha256
  stderrSha256 = $stderrSha256
}
$summary | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $outputDir 'result.json') -Encoding utf8
Get-Content -Raw (Join-Path $outputDir 'result.json')
if ($exitCode -ne 0) {
  exit $exitCode
}
