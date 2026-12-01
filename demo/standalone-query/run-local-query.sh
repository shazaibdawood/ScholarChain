#!/bin/sh
set -eu
cd /opt/scholarchain/production
APP_CP="/opt/scholarchain/production/local-overlay:$(cat /opt/scholarchain/production/classpath.txt)"
exec java -XX:ActiveProcessorCount=2 -Djdk.httpclient.disableRetryConnect=true -Djdk.httpclient.enableAllMethodRetry=false -Djdk.httpclient.redirects.retrylimit=1 -cp "$APP_CP" edu.uic.scholarchain.services.LocalEvidenceQueryMain --config "${SCHOLARCHAIN_LOCAL_QUERY_CONFIG:-/demo/config.host-docker-internal.json}"