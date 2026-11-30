#!/bin/sh
set -eu
if [ "$#" -ne 1 ] || [ "$1" != "/opt/scholarchain/production/loader/input/request.json" ]; then
  echo 'expected only the mounted bounded request file at /opt/scholarchain/production/loader/input/request.json' >&2
  exit 64
fi
request="$1"
test -f "$request" && test -r "$request" && test ! -L "$request" || { echo 'request must be a readable regular file' >&2; exit 64; }
bytes="$(wc -c < "$request")"
test "$bytes" -gt 0 && test "$bytes" -le 1048576 || { echo 'request file must be 1..1048576 bytes' >&2; exit 64; }
exec java -XX:ActiveProcessorCount=2 -Djdk.httpclient.disableRetryConnect=true -Djdk.httpclient.enableAllMethodRetry=false -Djdk.httpclient.redirects.retrylimit=1 -cp "/opt/scholarchain/production/loader/private-storage-loader-driver.jar:$(cat /opt/scholarchain/production/classpath.txt)" edu.uic.scholarchain.storage.PublishedStorageLoaderMain "$request"


