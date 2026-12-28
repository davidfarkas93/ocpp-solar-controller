#!/bin/sh
# Use direct Docker access where available. On a sudo-only VM, elevate just Docker.
set -eu
cd "$(dirname "$0")/.."
if ! docker info >/dev/null 2>&1; then
    sudo -n docker info >/dev/null
    docker() { sudo -n docker "$@"; }
fi
case "${1:-}" in
    build) docker build -t ocpp-solar-controller:review . ;;
    test) . ./scripts/test-docker.sh ;;
    tls) . ./scripts/test-tls.sh ;;
    compose) docker compose config --quiet && docker compose build ;;
    *) echo "Use sh scripts/docker.sh build|test|tls|compose" >&2; exit 2 ;;
esac
