FROM scholarchain:phase13-production-463d6a7beeee-71235e85f7e6
COPY --chown=10001:10001 overlay/ /opt/scholarchain/production/local-overlay/
COPY --chown=10001:10001 data/ /demo/data/
COPY --chown=10001:10001 index/ /demo/index/
COPY --chown=10001:10001 config.host-docker-internal.json config.loopback.json selftest-request.json selftest.py /demo/
COPY --chown=10001:10001 run-local-query.sh /opt/scholarchain/production/bin/run-local-query.sh
RUN chmod 0555 /opt/scholarchain/production/bin/run-local-query.sh /demo/selftest.py
USER 10001:10001
WORKDIR /opt/scholarchain/production
EXPOSE 8088
ENTRYPOINT ["/opt/scholarchain/production/bin/run-local-query.sh"]