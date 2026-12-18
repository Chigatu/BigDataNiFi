#!/bin/sh
set -eu
cd "$(dirname "$0")"
./compose build producer nifi
./compose up -d --no-build --wait --wait-timeout 480 nifi metabase
./compose run --rm --no-deps producer
./check.sh
printf 'NiFi       http://127.0.0.1:%s/nifi/\n' "${NIFI_PORT:-18085}"
printf 'Metabase   http://127.0.0.1:%s/\n' "${MB_PORT:-13005}"
