ARG LOCAL_FIXTURE_BASE=eclipse-temurin:17.0.20.1_1-jre-jammy@sha256:b3054a20e1a851574cdb1692dd0db5310c647e62214a2a7abecbec1b9e3ae8f1
ARG LOCAL_PRODUCTION_BASE=scholarchain-phase6-normal-check:t12-20261020@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf

FROM eclipse-temurin:17.0.20.1_1-jre-jammy@sha256:b3054a20e1a851574cdb1692dd0db5310c647e62214a2a7abecbec1b9e3ae8f1 AS jobs-base

RUN groupadd --system scholarchain && useradd --system --gid scholarchain --create-home scholarchain
WORKDIR /opt/scholarchain
COPY --chown=scholarchain:scholarchain target/phase2-jobs/*.jar /opt/scholarchain/jobs/
ENV JAVA_TOOL_OPTIONS="-XX:InitialRAMPercentage=25.0 -XX:MaxRAMPercentage=75.0"
USER scholarchain

FROM ${LOCAL_FIXTURE_BASE} AS local-fixture
WORKDIR /opt/scholarchain/local-fixture
COPY --chown=65534:65534 target/phase13-service/ /opt/scholarchain/local-fixture/
USER 65534:65534
ENTRYPOINT ["sh", "-c", "exec java -XX:ActiveProcessorCount=2 -cp \"$(cat /opt/scholarchain/local-fixture/classpath.txt)\" edu.uic.scholarchain.services.LocalServiceMain --mode local-fixture --host 127.0.0.1 --port 8080 --data-dir /tmp/scholarchain-fixture --max-duration-seconds 180"]

FROM ${LOCAL_PRODUCTION_BASE} AS production-base
USER root
WORKDIR /opt/scholarchain/production
COPY --chown=10001:10001 target/phase13-production/classes/ /opt/scholarchain/production/classes/
COPY --chown=10001:10001 target/phase13-production/lib/ /opt/scholarchain/production/lib/
COPY --chown=10001:10001 target/phase13-production/model/ /opt/scholarchain/production/model/
COPY --chown=10001:10001 target/phase13-production/bin/ /opt/scholarchain/production/bin/
COPY --chown=10001:10001 target/phase13-production/classpath.txt target/phase13-production/manifest.txt target/phase13-production/production-roles.txt target/phase13-production/production-main.txt target/phase13-production/production-manifest.txt /opt/scholarchain/production/
COPY --chown=10001:10001 target/phase13-production/application-binding.json /opt/scholarchain/production/application-binding.json
COPY --chown=10001:10001 target/phase13-production/python-runtime/site-packages/ /usr/local/lib/python3.12/dist-packages/
COPY --chown=10001:10001 target/phase13-production/python-runtime/manifest.json target/phase13-production/python-runtime/offline-install-manifest.json target/phase13-production/python-runtime/requirements.lock target/phase13-production/python-runtime/acquisition.log /opt/scholarchain/production/python-runtime-provenance/
RUN chown 10001:10001 /tmp && chmod 1777 /tmp
VOLUME ["/tmp"]
RUN set -eu; \
    test "$(python -I -B -c 'import sys; print(sys.version.split()[0])')" = "3.12.3"; \
    test "$(python -I -B -c 'import sysconfig; print(sysconfig.get_path("platlib"))')" = "/usr/local/lib/python3.12/dist-packages"; \
    python -I -B -c 'import importlib.metadata as m, numpy, onnxruntime, tokenizers, sys; expected={"numpy":"2.4.1","onnxruntime":"1.24.2","tokenizers":"0.22.2"}; assert sys.version.split()[0]=="3.12.3" and {name:m.version(name) for name in expected}==expected'; \
    python -I -B -c 'import importlib.metadata as m, json; rows=json.load(open("/opt/scholarchain/production/python-runtime-provenance/manifest.json", encoding="utf-8"))["wheels"]; assert len(rows)==29 and all(m.version(row["name"])==row["version"] for row in rows)'; \
    python -I -B -c 'import hashlib, json, re; path="/opt/scholarchain/production/application-binding.json"; d=json.load(open(path, encoding="utf-8")); expected={"schema","sourceCommit","candidateContentSha256","sourceKind","productionRuntimeManifestSha256"}; assert type(d) is dict and set(d)==expected and d["schema"]=="scholarchain.phase13.application-binding.v1" and re.fullmatch(r"[0-9a-f]{40}",d["sourceCommit"]) and re.fullmatch(r"[0-9a-f]{64}",d["candidateContentSha256"]) and d["sourceKind"] in {"COMMITTED","UNCOMMITTED_CANDIDATE"} and re.fullmatch(r"[0-9a-f]{64}",d["productionRuntimeManifestSha256"]); actual=hashlib.sha256(open("/opt/scholarchain/production/production-manifest.txt","rb").read()).hexdigest(); assert d["productionRuntimeManifestSha256"]==actual'; \
    test "$(sha256sum /usr/bin/prlimit | cut -d ' ' -f 1)" = "17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069"; \
    prlimit --version | grep -F "2.39.3" >/dev/null; \
    java -XshowSettings:properties -version 2>&1 | grep -F "java.runtime.version = 17.0.20+8" >/dev/null
USER 10001:10001
ENV HOME=/tmp TMPDIR=/tmp JAVA_HOME=/opt/java/openjdk \
    JAVA_TOOL_OPTIONS="-XX:InitialRAMPercentage=25 -XX:MaxRAMPercentage=70 -XX:+UseContainerSupport -XX:ActiveProcessorCount=2 -Djava.io.tmpdir=/tmp" \
    PYTHONNOUSERSITE=1 SCHOLARCHAIN_MINILM_PYTHON=/usr/bin/python3.12 \
    SCHOLARCHAIN_MINILM_WORKER=/opt/scholarchain/production/bin/local_minilm_worker.py \
    SCHOLARCHAIN_MINILM_ASSET_ROOT=/opt/scholarchain/production/model \
    SCHOLARCHAIN_PRLIMIT=/usr/bin/prlimit
LABEL io.scholarchain.production.java-runtime="17.0.20+8" \
      io.scholarchain.production.python-runtime="3.12.3" \
      io.scholarchain.production.prlimit="2.39.3" \
      io.scholarchain.production.prlimit-sha256="17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069"
ENV PATH="/opt/java/openjdk/bin:${PATH}"
ENTRYPOINT ["sh", "-c", "set -eu; tmp_probe=\"$(mktemp /tmp/.scholarchain-write-check.XXXXXX)\" || { echo '/tmp is not writable' >&2; exit 73; }; rm -f \"$tmp_probe\" || { echo '/tmp write check cleanup failed' >&2; exit 73; }; role=\"${SCHOLARCHAIN_SERVICE_ROLE:-}\"; test -n \"$role\"; case \"$role\" in query|graph|vector|ranking|synthesis|verification|worker) ;; *) echo 'invalid SCHOLARCHAIN_SERVICE_ROLE' >&2; exit 64 ;; esac; config_file=\"${SCHOLARCHAIN_PRODUCTION_CONFIG:-}\"; config_json=\"${SCHOLARCHAIN_PRODUCTION_CONFIG_JSON:-}\"; if [ -n \"$config_file\" ] && [ -n \"$config_json\" ]; then echo 'set only one production configuration source' >&2; exit 64; fi; if [ -n \"$config_file\" ]; then test -r \"$config_file\" || { echo 'production config file is not readable' >&2; exit 64; }; set -- --config \"$config_file\"; elif [ -n \"$config_json\" ]; then set -- --config-env SCHOLARCHAIN_PRODUCTION_CONFIG_JSON; else echo 'production configuration is required' >&2; exit 64; fi; exec java -XX:ActiveProcessorCount=2 -Djdk.httpclient.disableRetryConnect=true -Djdk.httpclient.enableAllMethodRetry=false -Djdk.httpclient.redirects.retrylimit=1 -cp \"$(cat /opt/scholarchain/production/classpath.txt)\" edu.uic.scholarchain.services.ProductionServiceMain --role \"$role\" \"$@\""]

FROM production-base AS semantic-manifest-operator
RUN set -eu; set -- /opt/scholarchain/production/classes/*/edu/uic/scholarchain/services/SemanticManifestExecutionMain.class; test "$#" -eq 1 && test -f "$1"
ENTRYPOINT ["sh", "-c", "set -eu; exec java -XX:ActiveProcessorCount=2 -Djdk.httpclient.disableRetryConnect=true -Djdk.httpclient.enableAllMethodRetry=false -Djdk.httpclient.redirects.retrylimit=1 -cp \"$(cat /opt/scholarchain/production/classpath.txt)\" edu.uic.scholarchain.services.SemanticManifestExecutionMain \"$@\"", "--"]
CMD ["run"]

FROM jobs-base AS jobs

