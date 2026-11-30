[CmdletBinding()]
param(
  [Parameter(Mandatory)][ValidatePattern('^[a-z0-9-]{1,32}$')][string]$Label,
  [ValidateSet('all','query','jobs','evidence','graph','explain')][string]$Role = 'all',
  [Parameter(Mandatory)][ValidateSet('local-fixture')][string]$Mode,
  [ValidateRange(1024,65535)][int]$Port = 18080,
  [ValidateRange(1,300)][int]$MaxDurationSeconds = 120,
  [string]$DataLabel,
  [string]$JobsBaseUrl = '',
  [string]$EvidenceBaseUrl = '',
  [string]$ExplainBaseUrl = '',
  [string]$NetworkLabel
)
$ErrorActionPreference = 'Stop'
function Assert-LoopbackOrigin([string]$Name,[string]$Value) {
  if ([string]::IsNullOrEmpty($Value)) { return }
  if ($Value -cnotmatch '^http://(127\.0\.0\.1|\[::1\]):([0-9]{1,5})$') { throw "$Name must be a literal IP loopback HTTP origin with an explicit port and no path, slash, credentials, query, or fragment." }
  $originPort = 0
  if (-not [int]::TryParse($Matches[2],[ref]$originPort) -or $originPort -lt 1 -or $originPort -gt 65535) { throw "$Name port must be between 1 and 65535." }
}
Assert-LoopbackOrigin 'JobsBaseUrl' $JobsBaseUrl
Assert-LoopbackOrigin 'EvidenceBaseUrl' $EvidenceBaseUrl
Assert-LoopbackOrigin 'ExplainBaseUrl' $ExplainBaseUrl
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$expectedHead = 'e3ff056a5cdcc23000ddda94916861b41c4be8bc'
if ((& git -C $repoRoot rev-parse HEAD).Trim() -ne $expectedHead) { throw 'Unexpected accepted Phase 10 input HEAD.' }
& git -C $repoRoot diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'Refusing local service start: staged diff is not empty.' }
$token = [Environment]::GetEnvironmentVariable('SCHOLARCHAIN_LOCAL_BEARER_TOKEN','Process')
if ([string]::IsNullOrEmpty($token) -or [Text.Encoding]::UTF8.GetByteCount($token) -lt 32 -or [Text.Encoding]::UTF8.GetByteCount($token) -gt 4089) { throw 'SCHOLARCHAIN_LOCAL_BEARER_TOKEN must be present and 32..4089 UTF-8 bytes; its value is never recorded.' }
$runtimeRoot = Join-Path $repoRoot 'target\phase10-runtime'
git -C $repoRoot check-ignore --quiet --no-index -- 'target/phase10-runtime/probe/start.json'
if ($LASTEXITCODE -ne 0) { throw 'Phase 10 runtime evidence path is not ignored.' }
if (-not (Test-Path -LiteralPath $runtimeRoot)) { $null = New-Item -ItemType Directory -Path $runtimeRoot }
$runtimeItem = Get-Item -LiteralPath $runtimeRoot -Force
if (-not $runtimeItem.PSIsContainer -or ($runtimeItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Phase 10 runtime root must be a plain directory.' }
if (-not [string]::IsNullOrEmpty($NetworkLabel)) {
  if ($NetworkLabel -cnotmatch '^[a-z0-9-]{1,32}$' -or $NetworkLabel -eq $Label) { throw 'NetworkLabel must be a different 1..32 character lowercase label.' }
  $anchorName = "p10-local-$NetworkLabel"
  $anchorStartPath = Join-Path (Join-Path $runtimeRoot $NetworkLabel) 'start.json'
  if (-not (Test-Path -LiteralPath $anchorStartPath -PathType Leaf)) { throw 'Network anchor start record is missing.' }
  $anchorRecord = Get-Content -LiteralPath $anchorStartPath -Raw | ConvertFrom-Json -ErrorAction Stop
  if ($anchorRecord.label -ne $NetworkLabel -or $anchorRecord.containerName -ne $anchorName -or $anchorRecord.networkMode -ne 'none' -or $anchorRecord.underlyingIsolation -ne 'none' -or $anchorRecord.tokenValueRecorded -ne $false) { throw 'Network anchor record is not a standalone isolated Phase 10 service.' }
  $anchor = (& docker inspect $anchorName | ConvertFrom-Json -ErrorAction Stop)[0]
  $anchorLabels = $anchor.Config.Labels
  if ($anchor.Id -ne $anchorRecord.containerId -or $anchorLabels.'com.scholarchain.phase' -ne 'phase10-local' -or $anchorLabels.'com.scholarchain.session' -ne $NetworkLabel -or $anchorLabels.'com.scholarchain.managed-by' -ne 'phase10-start-script' -or $anchorLabels.'com.scholarchain.source-head' -ne $expectedHead -or $anchor.Config.Image -ne 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf' -or $anchor.HostConfig.NetworkMode -ne 'none' -or -not $anchor.State.Running) { throw 'Network anchor is not the recorded, running, script-managed container with isolated network mode none.' }
  $networkAnchorId = [string]$anchor.Id
  $networkMode = "container:$networkAnchorId"
  $networkAnchorLabel = $NetworkLabel
} else {
  $networkAnchorId = $null
  $networkMode = 'none'
  $networkAnchorLabel = $null
}
if ([string]::IsNullOrEmpty($DataLabel)) { $DataLabel = $Label }
if ($DataLabel -cnotmatch '^[a-z0-9-]{1,32}$') { throw 'DataLabel must use 1..32 lowercase letters, digits, or hyphens.' }
$sessionDir = Join-Path $runtimeRoot $Label
if (Test-Path -LiteralPath $sessionDir) { throw "Refusing to reuse runtime data directory: $sessionDir" }
$null = New-Item -ItemType Directory -Path $sessionDir
$dataSessionDir = Join-Path $runtimeRoot $DataLabel
$runtimeRootFull = [IO.Path]::GetFullPath($runtimeRoot).TrimEnd('\')
$dataSessionFull = [IO.Path]::GetFullPath($dataSessionDir)
if (-not $dataSessionFull.StartsWith($runtimeRootFull + '\',[StringComparison]::OrdinalIgnoreCase)) { throw 'Data label resolved outside the Phase 10 runtime root.' }
if (-not (Test-Path -LiteralPath $dataSessionDir)) { $null = New-Item -ItemType Directory -Path $dataSessionDir }
$dataSessionItem = Get-Item -LiteralPath $dataSessionDir -Force
if (-not $dataSessionItem.PSIsContainer -or ($dataSessionItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Data-label root must be a plain directory inside the Phase 10 runtime root.' }
$dataDir = Join-Path $dataSessionDir 'data'
if (-not (Test-Path -LiteralPath $dataDir)) { $null = New-Item -ItemType Directory -Path $dataDir }
$dataItem = Get-Item -LiteralPath $dataDir -Force
if (-not $dataItem.PSIsContainer -or ($dataItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Shared data directory must be a plain directory.' }
$clientSource = @'
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Set;

class LocalServiceClient {
  private static final int MAX_RESPONSE_BYTES = 512 * 1024;
  private static final String QUERY = "{\"question\":\"Rank researchers by publication count from 1840 to 1850.\",\"constraints\":{\"yearFrom\":1840,\"yearTo\":1850},\"analysis\":{\"rankingMetric\":\"PUBLICATION_COUNT\",\"includeTeamSize\":false,\"includeBridgeMetrics\":false,\"includeCommunities\":false,\"includePaths\":false},\"retrieval\":{\"graphLimit\":10,\"vectorLimit\":10,\"maxPathDepth\":4},\"output\":{\"includeEvidence\":true,\"includeScores\":false,\"includeUncertainty\":true},\"mode\":\"synchronous\"}";
  private static final String ASYNC_QUERY = QUERY.replace("\"synchronous\"", "\"asynchronous\"");
  private static final String UNSUPPORTED_QUERY = QUERY.replace("\"includeTeamSize\":false", "\"includeTeamSize\":true");

  private static HttpResponse.BodyHandler<byte[]> boundedBody() {
    return info -> new HttpResponse.BodySubscriber<byte[]>() {
      private final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
      private final java.util.concurrent.CompletableFuture<byte[]> result = new java.util.concurrent.CompletableFuture<>();
      private java.util.concurrent.Flow.Subscription subscription;
      public java.util.concurrent.CompletionStage<byte[]> getBody() { return result; }
      public void onSubscribe(java.util.concurrent.Flow.Subscription value) { subscription = value; value.request(1); }
      public void onNext(java.util.List<java.nio.ByteBuffer> buffers) {
        for (java.nio.ByteBuffer buffer : buffers) {
          int count = buffer.remaining();
          if (out.size() + count > MAX_RESPONSE_BYTES) {
            subscription.cancel();
            result.completeExceptionally(new java.io.IOException("response exceeded the 512 KiB client cap"));
            return;
          }
          byte[] chunk = new byte[count];
          buffer.get(chunk);
          out.write(chunk, 0, chunk.length);
        }
        subscription.request(1);
      }
      public void onError(Throwable error) { result.completeExceptionally(error); }
      public void onComplete() { result.complete(out.toByteArray()); }
    };
  }

  private static HttpResponse<byte[]> send(HttpClient client, String base, String path, String token, boolean authorized, String method, String body, String idempotency) throws Exception {
    HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(25));
    if (authorized) builder.header("Authorization", "Bearer " + token);
    if (method.equals("POST")) builder.header("Content-Type", "application/json").header("Idempotency-Key", idempotency).POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
    else builder.GET();
    return client.send(builder.build(), boundedBody());
  }

  private static String pathFor(String operation, String id) {
    return switch (operation) {
      case "health" -> "/healthz";
      case "ready" -> "/readyz";
      case "metrics", "unauthorized" -> "/metrics";
      case "query", "async", "unsupported" -> "/v1/query";
      case "job" -> "/v1/jobs/" + id;
      case "result" -> "/v1/query-results/" + id;
      case "evidence" -> id.startsWith("query:") ? "/v1/queries/" + id + "/evidence" : "/v1/evidence/" + id;
      case "explain" -> "/v1/explain/" + id;
      default -> throw new IllegalArgumentException("unsupported operation");
    };
  }

  private static String bodyFor(String operation) {
    if (operation.equals("async")) return ASYNC_QUERY;
    if (operation.equals("unsupported")) return UNSUPPORTED_QUERY;
    return QUERY;
  }

  private static boolean expected(String operation, int status) {
    return switch (operation) {
      case "health", "ready", "metrics", "query" -> status == 200;
      case "async" -> status == 202;
      case "job" -> status == 200 || status == 404;
      case "result", "evidence", "explain" -> status == 200 || status == 404 || status == 409;
      case "unauthorized" -> status == 401;
      case "unsupported" -> status == 422;
      default -> false;
    };
  }

  private static HttpResponse<byte[]> exchange(HttpClient client, String base, String operation, String id, String token, String idempotency) throws Exception {
    boolean authorized = !operation.equals("unauthorized");
    String method = Set.of("query", "async", "unsupported").contains(operation) ? "POST" : "GET";
    return send(client, base, pathFor(operation, id), token, authorized, method, bodyFor(operation), idempotency);
  }

  private static String safeBody(byte[] bytes, String token) throws Exception {
    String value = new String(bytes, StandardCharsets.UTF_8);
    if (token != null && !token.isEmpty()) value = value.replace(token, "[REDACTED]");
    return value;
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 5) throw new IllegalArgumentException("expected base URL, operation, resource ID, idempotency key, and bounded wait seconds");
    String base = args[0], operation = args[1], id = args[2], idempotency = args[3];
    String token = System.getenv("SCHOLARCHAIN_LOCAL_BEARER_TOKEN");
    if (token == null || token.getBytes(StandardCharsets.UTF_8).length < 32) throw new IllegalStateException("local bearer token is unavailable");
    int waitSeconds = Integer.parseInt(args[4]);
    if (waitSeconds < 0 || waitSeconds > 120) throw new IllegalArgumentException("wait seconds must be 0..120");
    HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    long readyDeadline = System.nanoTime() + Duration.ofSeconds(waitSeconds).toNanos();
    boolean alive = false;
    String probePath = Set.of("query", "async", "ready", "job", "result", "evidence", "explain", "unsupported").contains(operation) ? "/readyz" : "/healthz";
    while (!alive) {
      try {
        HttpResponse<byte[]> probe = send(client, base, probePath, token, false, "GET", "", idempotency);
        alive = probe.statusCode() == 200;
      } catch (Exception ignored) { }
      if (alive || System.nanoTime() >= readyDeadline) break;
      Thread.sleep(500);
    }
    if (!alive) { System.err.println("service did not become ready before the bounded wait expired"); System.exit(3); }
    HttpResponse<byte[]> response = exchange(client, base, operation, id, token, idempotency);
    if (operation.equals("job") || response.statusCode() == 409) {
      long deadline = System.nanoTime() + Duration.ofSeconds(waitSeconds).toNanos();
      String text = safeBody(response.body(), token);
      while (System.nanoTime() < deadline &&
          (response.statusCode() == 409 || (operation.equals("job") && text.matches("(?s).*\\\"state\\\"\\s*:\\s*\\\"(QUEUED|RUNNING)\\\".*")))) {
        Thread.sleep(250);
        response = exchange(client, base, operation, id, token, idempotency);
        text = safeBody(response.body(), token);
      }
    }
    byte[] responseBytes = response.body();
    String digest = java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(responseBytes));
    System.out.println("operation=" + operation + " status=" + response.statusCode() + " responseBytes=" + responseBytes.length + " responseSha256=" + digest);
    System.out.println("body=" + safeBody(responseBytes, token));
    if (!expected(operation, response.statusCode())) System.exit(2);
  }
}
'@
$clientPath = Join-Path $sessionDir 'LocalServiceClient.java'
[IO.File]::WriteAllText($clientPath,$clientSource,[Text.UTF8Encoding]::new($false))
$containerImage = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
$jdkSource = 'C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\target\phase6-runtime\OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$jdkSha = '3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e'
if (-not (Test-Path -LiteralPath $jdkSource -PathType Leaf) -or (Get-FileHash -Algorithm SHA256 -LiteralPath $jdkSource).Hash.ToLowerInvariant() -ne $jdkSha) { throw 'Pinned local JDK archive is missing or has an unexpected SHA256.' }
$containerName = "p10-local-$Label"
$containerTask = "services/runMain edu.uic.scholarchain.services.LocalServiceMain --role $Role --mode local-fixture --host 127.0.0.1 --port $Port --data-dir /workspace/target/phase10-runtime/$DataLabel/data --max-duration-seconds $MaxDurationSeconds"
if (-not [string]::IsNullOrEmpty($JobsBaseUrl)) { $containerTask += " --jobs-base-url $JobsBaseUrl" }
if (-not [string]::IsNullOrEmpty($EvidenceBaseUrl)) { $containerTask += " --evidence-base-url $EvidenceBaseUrl" }
if (-not [string]::IsNullOrEmpty($ExplainBaseUrl)) { $containerTask += " --explain-base-url $ExplainBaseUrl" }
$innerScript = @'
set -eu
rm -rf /tmp/jdk
mkdir /tmp/jdk
tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1
export JAVA_HOME=/tmp/jdk
export COURSIER_CACHE=/cache/coursier
export PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
timeout --signal=TERM --kill-after=2s 10s /tmp/jdk/bin/java --describe-module jdk.compiler >/dev/null 2>&1
: > /tmp/phase10-jdk.ready
service_pid=0
watchdog_pid=0
handle_signal() {
  trap - TERM INT
  status=143
  if [ "$service_pid" -gt 0 ]; then
    kill -TERM "$service_pid" 2>/dev/null || true
    wait "$service_pid"
    status=$?
    service_pid=0
  fi
  if [ "$watchdog_pid" -gt 0 ]; then
    kill -TERM "$watchdog_pid" 2>/dev/null || true
    wait "$watchdog_pid" 2>/dev/null || true
    watchdog_pid=0
  fi
  printf '%s\n' "$status" > "/workspace/target/phase10-runtime/$SCHOLARCHAIN_LOCAL_LABEL/service.exit-code"
  exit "$status"
}
trap handle_signal TERM INT
/tmp/jdk/bin/java -Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true -Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar "$SCHOLARCHAIN_LOCAL_TASK" > "/workspace/target/phase10-runtime/$SCHOLARCHAIN_LOCAL_LABEL/service.stdout.log" 2> "/workspace/target/phase10-runtime/$SCHOLARCHAIN_LOCAL_LABEL/service.stderr.log" &
service_pid=$!
(
  sleep "$((SCHOLARCHAIN_LOCAL_MAX_DURATION_SECONDS + 1200))"
  kill -TERM "$service_pid" 2>/dev/null || exit 0
  sleep 30
  kill -KILL "$service_pid" 2>/dev/null || exit 0
) &
watchdog_pid=$!
set +e
wait "$service_pid"
status=$?
set -e
service_pid=0
kill -TERM "$watchdog_pid" 2>/dev/null || true
wait "$watchdog_pid" 2>/dev/null || true
watchdog_pid=0
printf '%s\n' "$status" > "/workspace/target/phase10-runtime/$SCHOLARCHAIN_LOCAL_LABEL/service.exit-code"
exit "$status"
'@
$innerScript = $innerScript.Replace("`r`n", "`n")
$networkArgs = if ($networkAnchorId) { @('--network',$networkMode) } else { @('--network','none','--hostname','localhost') }
$dockerArgs = @('run','--detach','--pull=never','--cpus','2','--memory','5g','--pids-limit','512','--read-only','--name',$containerName) + $networkArgs + @('--workdir','/workspace','--label','com.scholarchain.phase=phase10-local','--label',"com.scholarchain.session=$Label",'--label','com.scholarchain.managed-by=phase10-start-script','--label',"com.scholarchain.source-head=$expectedHead",'--env','JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.defaultLogLevel=warn','--env','SCHOLARCHAIN_LOCAL_BEARER_TOKEN','--env',"SCHOLARCHAIN_LOCAL_TASK=$containerTask",'--env',"SCHOLARCHAIN_LOCAL_LABEL=$Label",'--env',"SCHOLARCHAIN_LOCAL_MAX_DURATION_SECONDS=$MaxDurationSeconds",'--mount',"type=bind,source=$repoRoot,target=/workspace",'--mount','type=volume,source=scholarchain-p6-cache-source25-1021,target=/cache','--mount',"type=bind,source=$jdkSource,target=/inputs/jdk.tar.gz,readonly",'--tmpfs','/tmp:rw,nosuid,exec,size=1g',$containerImage,'bash','-c',$innerScript)
if (@(& docker ps -a --filter "name=^/$containerName$" --format '{{.Names}}').Count -gt 0) { throw "Refusing to reuse container name: $containerName" }
$startedUtc = (Get-Date).ToUniversalTime().ToString('o')
$dockerId = (& docker @dockerArgs).Trim()
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($dockerId)) { throw 'Docker did not start the bounded local service container.' }
$inspect = (& docker inspect $containerName | ConvertFrom-Json -ErrorAction Stop)[0]
$labels = $inspect.Config.Labels
if ($labels.'com.scholarchain.phase' -ne 'phase10-local' -or $labels.'com.scholarchain.session' -ne $Label -or $labels.'com.scholarchain.managed-by' -ne 'phase10-start-script' -or $labels.'com.scholarchain.source-head' -ne $expectedHead) { throw 'Started container labels do not match this session.' }
if ($inspect.HostConfig.NetworkMode -ne $networkMode) { throw 'Started container network mode does not match its recorded loopback isolation.' }
if (-not $inspect.State.Running) { throw 'Docker container exited while the bounded service launcher was starting.' }
$record = [ordered]@{phase='phase10-local-service';label=$Label;dataLabel=$DataLabel;containerName=$containerName;containerId=$dockerId;role=$Role;mode=$Mode;host='127.0.0.1';port=$Port;maxDurationSeconds=$MaxDurationSeconds;sbtWallTimeoutSeconds=($MaxDurationSeconds+1200);timeoutGraceSeconds=30;dataDirectory="target/phase10-runtime/$DataLabel/data";serviceLinkOrigins=[ordered]@{jobs=$JobsBaseUrl;evidence=$EvidenceBaseUrl;explain=$ExplainBaseUrl};tokenInjectedFromEnvironment='SCHOLARCHAIN_LOCAL_BEARER_TOKEN';tokenValueRecorded=$false;networkMode=$networkMode;network=$networkMode;networkLabel=$networkAnchorLabel;networkAnchorId=$networkAnchorId;underlyingIsolation='none';containerImage=$containerImage;jdkSha256=$jdkSha;sourceHead=$expectedHead;startedUtc=$startedUtc;dockerArgv=$dockerArgs}
$record | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $sessionDir 'start.json') -Encoding utf8
[ordered]@{containerName=$containerName;containerId=$dockerId;label=$Label;dataLabel=$DataLabel;role=$Role;mode=$Mode;host='127.0.0.1';port=$Port;maxDurationSeconds=$MaxDurationSeconds;networkMode=$networkMode;networkLabel=$networkAnchorLabel;outputDirectory="target/phase10-runtime/$Label/";dataDirectory="target/phase10-runtime/$DataLabel/data"} | ConvertTo-Json -Depth 4
