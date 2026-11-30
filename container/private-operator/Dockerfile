# Candidate only. No image build has been executed.
ARG PRIVATE_OPERATOR_BASE_IMAGE
FROM ${PRIVATE_OPERATOR_BASE_IMAGE} AS offline_verify

ARG PRIVATE_OPERATOR_BASE_IMAGE
ARG PRIVATE_OPERATOR_SOURCE_COMMIT
ARG PRIVATE_OPERATOR_SOURCE_TREE
ARG PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256
ARG PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256
ARG PRIVATE_OPERATOR_APPLICATION_SOURCE_REVISION
ARG PRIVATE_OPERATOR_APP_PLATFORM_DIGEST
ARG PRIVATE_OPERATOR_TOOL_CLOSURE_SHA256
ARG PRIVATE_OPERATOR_AWS_CLI_SHA256
ARG PRIVATE_OPERATOR_GIT_SHA256
ARG PRIVATE_OPERATOR_D1_REQUEST_SHA256

USER root
WORKDIR /opt/scholarchain/source
COPY --chown=10001:10001 source/ /opt/scholarchain/source/
RUN chown 10001:10001 /opt/scholarchain/source
COPY tools/aws-cli/ /opt/operator-tools/aws-cli/
COPY tools/git/ /opt/operator-tools/git/
COPY verify_tool_closure.py /opt/operator-build/verify_tool_closure.py
COPY verify_d1_request.py /opt/operator-build/verify_d1_request.py
COPY verify_build_inputs.py /opt/operator-build/verify_build_inputs.py
COPY tools/tool-closure.json /opt/operator-build/tool-closure.json
COPY validation/d1-request.json /opt/operator-build/d1-request.json

ENV PATH="/opt/operator-tools/git/bin:/opt/operator-tools/aws-cli/v2/current/dist:/opt/java/openjdk/bin:${PATH}" \
    HOME=/tmp TMPDIR=/tmp PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 \
    LANG=C.UTF-8 GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_OPTIONAL_LOCKS=0 \
    PYTHONPATH=/opt/scholarchain/source

RUN --network=none set -eu; \
    python3.12 -B /opt/operator-build/verify_build_inputs.py \
      --source /opt/scholarchain/source \
      --inventory-sha256 "${PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256}" \
      --source-manifest-sha256 "${PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256}" \
      --application-source-revision "${PRIVATE_OPERATOR_APPLICATION_SOURCE_REVISION}" \
      --base-image "${PRIVATE_OPERATOR_BASE_IMAGE}" \
      --base-platform-digest "${PRIVATE_OPERATOR_APP_PLATFORM_DIGEST}"; \
    python3.12 -B /opt/operator-build/verify_tool_closure.py \
      --root /opt/operator-tools --manifest /opt/operator-build/tool-closure.json \
      --sha256 "${PRIVATE_OPERATOR_TOOL_CLOSURE_SHA256}" \
      --aws-cli-sha256 "${PRIVATE_OPERATOR_AWS_CLI_SHA256}" \
      --git-sha256 "${PRIVATE_OPERATOR_GIT_SHA256}"

# These source and D1 checks run at the final runtime UID and with the source
# checkout writable only to that UID. The actual read-only runtime behavior is
# separately asserted in the exact-image offline qualification.
USER 10001:10001
RUN --network=none set -eu; \
    test "$(/opt/operator-tools/git/bin/git -C /opt/scholarchain/source rev-parse --verify HEAD)" = "${PRIVATE_OPERATOR_SOURCE_COMMIT}"; \
    test "$(/opt/operator-tools/git/bin/git -C /opt/scholarchain/source rev-parse HEAD^{tree})" = "${PRIVATE_OPERATOR_SOURCE_TREE}"; \
    test -z "$(/opt/operator-tools/git/bin/git -C /opt/scholarchain/source status --porcelain --untracked-files=normal)"; \
    python3.12 -B /opt/operator-build/verify_tool_closure.py \
      --root /opt/operator-tools --manifest /opt/operator-build/tool-closure.json \
      --sha256 "${PRIVATE_OPERATOR_TOOL_CLOSURE_SHA256}" \
      --aws-cli-sha256 "${PRIVATE_OPERATOR_AWS_CLI_SHA256}" \
      --git-sha256 "${PRIVATE_OPERATOR_GIT_SHA256}" --probe-versions; \
    python3.12 -B -c 'import sys; from pathlib import Path; from scripts.phase14 import operations; result=operations.verify_private_operator_build_inventory(Path("/opt/scholarchain/source"), sys.argv[1], expected_application_source_revision=sys.argv[2]); assert result["status"] == "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED" and result["fileCount"] == 10' \
      "${PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256}" "${PRIVATE_OPERATOR_APPLICATION_SOURCE_REVISION}"; \
    python3.12 -B /opt/operator-build/verify_d1_request.py \
      /opt/operator-build/d1-request.json "${PRIVATE_OPERATOR_D1_REQUEST_SHA256}"

# The validation request and its verifier are not copied into the operator
# runtime. The final image has a separate operator identity from the app base.
FROM ${PRIVATE_OPERATOR_BASE_IMAGE} AS private_operator
ARG PRIVATE_OPERATOR_BASE_IMAGE
ARG PRIVATE_OPERATOR_SOURCE_COMMIT
ARG PRIVATE_OPERATOR_SOURCE_TREE
ARG PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256
ARG PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256
ARG PRIVATE_OPERATOR_TOOL_CLOSURE_SHA256
ARG PRIVATE_OPERATOR_AWS_CLI_SHA256
ARG PRIVATE_OPERATOR_GIT_SHA256
ARG PRIVATE_OPERATOR_APPLICATION_SOURCE_REVISION
ARG PRIVATE_OPERATOR_APP_PLATFORM_DIGEST

USER root
WORKDIR /opt/scholarchain/source
COPY --from=offline_verify --chown=10001:10001 /opt/scholarchain/source/ /opt/scholarchain/source/
RUN chown 10001:10001 /opt/scholarchain/source
COPY --from=offline_verify /opt/operator-tools/aws-cli/v2/current/ /opt/aws-cli/v2/current/
COPY --from=offline_verify /opt/operator-tools/git/ /opt/git/
ENV PATH="/opt/git/bin:/opt/aws-cli/v2/current/dist:/opt/java/openjdk/bin:${PATH}" \
    HOME=/tmp TMPDIR=/tmp PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 \
    LANG=C.UTF-8 GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_OPTIONAL_LOCKS=0 \
    PYTHONPATH=/opt/scholarchain/source
LABEL io.scholarchain.runtime-kind="private-phase15-operator" \
      io.scholarchain.operator.source-commit="${PRIVATE_OPERATOR_SOURCE_COMMIT}" \
      io.scholarchain.operator.source-tree="${PRIVATE_OPERATOR_SOURCE_TREE}" \
      io.scholarchain.operator.phase15-source-commit="${PRIVATE_OPERATOR_SOURCE_COMMIT}" \
      io.scholarchain.operator.source-manifest-sha256="${PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256}" \
      io.scholarchain.operator.source-content-sha256="${PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256}" \
      io.scholarchain.operator.build-inventory-sha256="${PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256}" \
      io.scholarchain.operator.base-app-source-revision="${PRIVATE_OPERATOR_APPLICATION_SOURCE_REVISION}" \
      io.scholarchain.operator.base-app-platform-digest="${PRIVATE_OPERATOR_APP_PLATFORM_DIGEST}" \
      io.scholarchain.operator.tool-closure-sha256="${PRIVATE_OPERATOR_TOOL_CLOSURE_SHA256}" \
      io.scholarchain.operator.aws-cli-sha256="${PRIVATE_OPERATOR_AWS_CLI_SHA256}" \
      io.scholarchain.operator.git-sha256="${PRIVATE_OPERATOR_GIT_SHA256}" \
      io.scholarchain.operator.base-app-image="${PRIVATE_OPERATOR_BASE_IMAGE}" \
      io.scholarchain.operator.build-status="SOURCE_AND_TOOL_INPUTS_VERIFIED_NOT_RUNTIME_QUALIFIED"
USER 10001:10001
ENTRYPOINT ["/usr/bin/python3.12", "-B", "-m", "scripts.phase14.private_operator_worker"]
