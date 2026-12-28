#!/bin/sh
# Run from a Docker-capable shell. No host ports, deployment volumes or LAN.
set -eu
cd "$(dirname "$0")/.."
image=ocpp-solar-controller:review
broker=
app=
cleanup() {
    if [ -n "$app" ]; then docker rm -fv "$app" >/dev/null || true; fi
    if [ -n "$broker" ]; then docker rm -fv "$broker" >/dev/null || true; fi
}
trap cleanup EXIT
docker build -q -t "$image" .
docker build -q --target test -t "$image-tests" .
docker run --rm --network none "$image-tests"
docker run --rm --network none "$image" ocpp-solar-controller --version
broker=$(docker run -d --network none eclipse-mosquitto:2)
mqtt() { docker exec "$broker" mosquitto_pub -q 1 "$@"; }
wait_for() {
    for attempt in 1 2 3 4 5 6 7 8 9 10; do
        if docker exec "$broker" mosquitto_sub -W 1 -C 1 -t "$1" | grep -q "$2"; then
            return
        fi
        sleep 1
    done
    echo "Missing expected MQTT state on $1" >&2
    exit 1
}
sleep 1
mode=scharger/controller/command/mode
state=scharger/controller/state
charger=ocpp_observer/scharger/state
mqtt -r -t "$mode" -m Always
app=$(docker run -d --network "container:$broker" -e MQTT_HOST=127.0.0.1 \
    -e OCPP_ALLOWED_ID_TAGS=demo-valid -e OCPP_EVENT_LOG_BYTES=1024 "$image")
wait_for "$state" '"mode":"Off"'
mqtt -t "$mode" -m Solar
wait_for "$state" '"mode":"Solar"'
mqtt -t "$mode" -m Off
wait_for "$state" '"mode":"Off"'
simulate() {
    docker exec -i "$app" python -B - "$1" <<'PY'
import asyncio
import json
import sys
import websockets

async def run():
    url = "ws://127.0.0.1:9000/private-demo-peer"
    try:
        async with websockets.connect(url, origin="https://example.invalid", subprotocols=["ocpp1.6"]):
            raise AssertionError("Browser origin accepted")
    except websockets.exceptions.InvalidStatusCode as error:
        assert error.status_code == 403
    async with websockets.connect(url) as probe:
        await asyncio.wait_for(probe.wait_closed(), 4)
        assert probe.close_code == 1002
    async with websockets.connect(url, subprotocols=["ocpp1.6"]) as ws:
        async def call(action, **payload):
            await ws.send(json.dumps([2, "demo", action, payload]))
            result = json.loads(await asyncio.wait_for(ws.recv(), 4))
            assert result[:2] == [3, "demo"], result
            return result[2]
        if sys.argv[1] == "start":
            for action in ("Authorize", "StartTransaction"):
                denied = await call(action, idTag="demo-private")
                assert denied["idTagInfo"]["status"] == "Invalid"
            assert (await call("Authorize", idTag="demo-valid"))["idTagInfo"]["status"] == "Accepted"
            tx = await call("StartTransaction", idTag="demo-valid", connectorId=1, meterStart=1000)
            assert tx["transactionId"] == 1
            await call("StopTransaction", transactionId=99, meterStop=1020)
            await call("MeterValues", transactionId=99, connectorId=1, meterValue=[])
            for _ in range(12):
                await call("MeterValues", transactionId=1, connectorId=1, meterValue=[])
        else:
            assert (await call("StopTransaction", transactionId=1, meterStop=1020))["idTagInfo"]["status"] == "Accepted"
            tx = await call("StartTransaction", idTag="demo-valid", connectorId=1, meterStart=1020)
            assert tx["transactionId"] == 2
            await call("StopTransaction", transactionId=2, meterStop=1030)
asyncio.run(run())
PY
}
simulate start
wait_for "$charger" '"active_transaction_id":1'
docker stop "$app" >/dev/null
wait_for ocpp_observer/scharger/availability offline
mqtt -r -t "$charger" -n
docker start "$app" >/dev/null
wait_for ocpp_observer/scharger/availability online
wait_for "$charger" '"active_transaction_id":1'
simulate stop
wait_for "$charger" '"transaction_active":false'
docker exec "$app" sh -ec '
    test "$(id -u)" = 65534
    test -s /data/events.previous.jsonl
    if grep -Eq "private-demo-peer|demo-private|demo-valid" /data/events*.jsonl /data/latest.json; then
        exit 1
    fi
'
if docker logs "$app" 2>&1 | grep -Eq 'private-demo-peer|demo-private|demo-valid|Traceback'; then
    echo "Unexpected container log output" >&2
    exit 1
fi
echo "Isolated OCPP, MQTT, rotation, restart and privacy checks passed"
