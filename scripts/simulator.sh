#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
state=$(mktemp -d)
trap 'rm -rf "$state"' EXIT
echo "Simulator listener on ws://127.0.0.1:9000/demo-charger (tag demo-tag)"
env -i HOME="$HOME" PATH="$PATH" OCPP_DATA_DIR="$state" OCPP_LISTEN_HOST=127.0.0.1 \
    OCPP_ALLOWED_CLIENT_IP=127.0.0.1 OCPP_ALLOWED_ID_TAGS=demo-tag OCPP_REMOTE_START_ID_TAG=demo-tag \
    uv run --locked ocpp-solar-controller
