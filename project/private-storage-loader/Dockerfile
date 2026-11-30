ARG BASE_IMAGE
FROM ${BASE_IMAGE}
ARG AUX_SOURCE_COMMIT
ARG BASE_APP_COMMIT
WORKDIR /opt/scholarchain/production
LABEL org.opencontainers.image.revision="candidate-context" \
      org.scholarchain.aux-source-commit="${AUX_SOURCE_COMMIT}" \
      org.scholarchain.base-app-commit="${BASE_APP_COMMIT}"
COPY --chown=10001:10001 private-storage-loader-driver.jar /opt/scholarchain/production/loader/private-storage-loader-driver.jar
COPY --chown=10001:10001 entrypoint.sh /usr/local/bin/private-storage-loader-entrypoint
USER 10001:10001
ENTRYPOINT ["sh","/usr/local/bin/private-storage-loader-entrypoint"]
CMD []