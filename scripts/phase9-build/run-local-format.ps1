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
if ($Task -eq 'Compile/scalafmtSbt') {
  $taskPaths = @('build.sbt')
} else {
  if ($Task -match '[^A-Za-z0-9_./ -]' -or $Task -match '\s{2,}' -or $taskParts.Count -lt 2) { throw 'Malformed scalafmtOnly task.' }
  $taskPaths = @($taskParts[1..($taskParts.Count - 1)])
  if (@($taskPaths | Select-Object -Unique).Count -ne $taskPaths.Count) { throw 'Duplicate source paths are not allowed.' }
  foreach ($sourcePath in $taskPaths) {
    if ($sourcePath -notmatch '^[A-Za-z0-9_./-]+\.scala$' -or $sourcePath -match '(^|/)\.\.?(/|$)') { throw "Unsafe formatter source path: $sourcePath" }
    if ($taskParts[0] -in @('core/scalafmtOnly','storage/scalafmtOnly','rag/scalafmtOnly')) {
      $module = $taskParts[0].Split('/')[0]
      $allowedPrefix = "modules/$module/src/main/scala/"
      if (-not $sourcePath.StartsWith('src/main/scala/')) { throw "Compile formatter path is outside the main Scala source tree: $sourcePath" }
      $moduleRoot = Join-Path $repoRoot "modules\$module"
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $moduleRoot 'src\main\scala'))
    } elseif ($taskParts[0] -in @('core/Test/scalafmtOnly','storage/Test/scalafmtOnly','rag/Test/scalafmtOnly')) {
      $module = $taskParts[0].Split('/')[0]
      $allowedPrefix = "modules/$module/src/test/scala/"
      if (-not $sourcePath.StartsWith('src/test/scala/')) { throw "Test formatter path is outside the test Scala source tree: $sourcePath" }
      $moduleRoot = Join-Path $repoRoot "modules\$module"
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $moduleRoot 'src\test\scala'))
    } elseif ($taskParts[0] -eq 'root/Test/scalafmtOnly') {
      $allowedPrefix = 'tests/phase9/'
      if (-not $sourcePath.StartsWith($allowedPrefix)) { throw "Root formatter path is outside tests/phase9: $sourcePath" }
      $allowedRoot = [IO.Path]::GetFullPath((Join-Path $repoRoot 'tests\phase9'))
    } else { throw 'Only core, storage, RAG, and Phase 9 test scalafmtOnly tasks are allowed.' }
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
  if ($Task -ne 'Compile/scalafmtSbt' -and $taskParts[0] -notmatch '^(core|storage|rag)(/Test)?/scalafmtOnly$|^root/Test/scalafmtOnly$') { throw 'Invalid scalafmtOnly task selector.' }
}
if ($ValidateOnly) { return }
$buildRoot = Join-Path $repoRoot 'target\phase9-build'
$outputDir = Join-Path $buildRoot "format-$Label"
if (Test-Path -LiteralPath $outputDir) {
  throw "Refusing to overwrite existing output: $outputDir"
}
$null = New-Item -ItemType Directory -Path $outputDir
$ignorePath = "target/phase9-build/format-$Label/stdout.log"
git -C $repoRoot check-ignore --quiet --no-index -- $ignorePath
if ($LASTEXITCODE -ne 0) {
  throw "Generated output is not ignored: $ignorePath"
}
$containerImage = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$jdkSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$expectedJdkSha256 = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
if (-not (Test-Path -LiteralPath $jdkSource -PathType Leaf) -or (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkSource).Hash.ToLowerInvariant() -ne $expectedJdkSha256) { throw 'Pinned local JDK archive is missing or has an unexpected SHA256.' }
$expectedHead = '2acff17f8fe0db9a26577df7944a57b5854428ff'
$head = (& git -C $repoRoot rev-parse HEAD).Trim()
if ($head -ne $expectedHead) { throw "Unexpected accepted input HEAD: $head" }
& git -C $repoRoot diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'Refusing format run: staged diff is not empty.' }
$excludedPath = Join-Path $repoRoot 'tests\phase4\Phase4AdversarialSuite.scala'
$excludedSha = 'bb256190551a80fb36e0df209493fbcb11c16aa85feb3c3756e9e568ba9c27da'
if ((Get-FileHash -Algorithm SHA256 -LiteralPath $excludedPath).Hash.ToLowerInvariant() -ne $excludedSha) { throw 'Excluded Phase 4 file hash changed.' }
$sourceReceipts = foreach ($sourcePath in $taskPaths) {
  $fullPath = if ($Task -eq 'Compile/scalafmtSbt') { Join-Path $repoRoot 'build.sbt' } elseif ($taskParts[0] -eq 'root/Test/scalafmtOnly') { Join-Path $repoRoot $sourcePath } else { Join-Path $moduleRoot $sourcePath }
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
    core/scalafmtOnly|storage/scalafmtOnly|rag/scalafmtOnly) expected='src/main/scala/' ;;
    core/Test/scalafmtOnly|storage/Test/scalafmtOnly|rag/Test/scalafmtOnly) expected='src/test/scala/' ;;
    root/Test/scalafmtOnly) expected='tests/phase9/' ;;
    *) printf 'disallowed formatter selector\n' >&2; exit 64 ;;
  esac
  for source_path in "${task_parts[@]:1}"; do
    [[ "$source_path" == "$expected"*.scala && "$source_path" != *..* && "$source_path" =~ ^[A-Za-z0-9_./-]+\.scala$ ]] || { printf 'unsafe formatter path: %s\n' "$source_path" >&2; exit 64; }
  done
fi
git -C /workspace rev-parse --show-toplevel | grep -Fx '/workspace' >/dev/null
git -C /workspace rev-parse HEAD | grep -Fx "$SCHOLARCHAIN_EXPECTED_HEAD" >/dev/null
git -C /workspace diff --cached --quiet
printf '%s  %s\n' "$SCHOLARCHAIN_EXCLUDED_SHA" '/workspace/tests/phase4/Phase4AdversarialSuite.scala' | sha256sum -c - >/dev/null
rm -rf /tmp/jdk
mkdir /tmp/jdk
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export COURSIER_CACHE=/cache/coursier
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set +e
/tmp/jdk/bin/java -Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true -Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar "$SCHOLARCHAIN_SBT_TASK" > "/workspace/target/phase9-build/format-$SCHOLARCHAIN_RUN_LABEL/stdout.log" 2> "/workspace/target/phase9-build/format-$SCHOLARCHAIN_RUN_LABEL/stderr.log"
status=$?
printf '%s\n' "$status" > "/workspace/target/phase9-build/format-$SCHOLARCHAIN_RUN_LABEL/exit-code"
exit "$status"
'@
$innerScript = $innerScript.Replace("`r`n", "`n")
$dockerArgs = @(
  'docker','run','--rm','-i','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only',
  '--name',"p9-local-format-$Label",'--hostname','localhost','--workdir','/workspace',
  '--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
  '--env',"SCHOLARCHAIN_SBT_TASK=$Task",'--env',"SCHOLARCHAIN_RUN_LABEL=$Label",
  '--env',"SCHOLARCHAIN_EXPECTED_HEAD=$expectedHead",'--env',"SCHOLARCHAIN_EXCLUDED_SHA=$excludedSha",
  '--env','GIT_DIR=/workspace/.git','--env','GIT_COMMON_DIR=/workspace/.git','--env','GIT_WORK_TREE=/workspace','--env','GIT_OPTIONAL_LOCKS=0',
  '--env','GIT_CONFIG_COUNT=1','--env','GIT_CONFIG_KEY_0=safe.directory','--env','GIT_CONFIG_VALUE_0=/workspace',
  '--mount',"type=bind,source=$repoRoot,target=/workspace",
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
  phase = 'phase9-local-format'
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
  excludedPhase4Sha256 = $excludedSha
  formatterInputs = @($sourceReceipts)
  generatedOutput = "target/phase9-build/format-$Label/"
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
  phase = 'phase9-local-format'
  label = $Label
  task = $Task
  formatterOutputs = @($sourceReceipts | ForEach-Object { $sourcePath = $_.path; $fullPath = if ($Task -eq 'Compile/scalafmtSbt') { Join-Path $repoRoot 'build.sbt' } elseif ($taskParts[0] -eq 'root/Test/scalafmtOnly') { Join-Path $repoRoot $sourcePath } else { Join-Path (Join-Path $repoRoot "modules\$module") $sourcePath }; $item = Get-Item -LiteralPath $fullPath -Force; [ordered]@{path=$sourcePath;bytes=$item.Length;sha256=(Get-FileHash -Algorithm SHA256 -LiteralPath $fullPath).Hash.ToLowerInvariant()} })
  exitCode = $exitCode
  startedUtc = $startedUtc
  finishedUtc = (Get-Date).ToUniversalTime().ToString('o')
  stdoutPath = "target/phase9-build/format-$Label/stdout.log"
  stderrPath = "target/phase9-build/format-$Label/stderr.log"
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
