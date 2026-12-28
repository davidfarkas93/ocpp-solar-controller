#!/bin/sh
# Disposable certificates only. No host ports, external broker or real secrets.
set -eu
cd "$(dirname "$0")/.."
image=ocpp-solar-controller:review
dir=$(mktemp -d)
broker=
app=
cleanup() {
    if [ -n "$app" ]; then docker rm -fv "$app" >/dev/null || true; fi
    if [ -n "$broker" ]; then docker rm -fv "$broker" >/dev/null || true; fi
    rm -rf "$dir"
}
trap cleanup EXIT
docker build -q -t "$image" .
mkdir "$dir/broker" "$dir/app" "$dir/probe"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/ca.key" -out "$dir/ca.crt" -days 1 -subj /CN=simulation-ca \
    -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
    -addext subjectKeyIdentifier=hash
for name in broker app probe; do
    path="$dir/$name"
    cp "$dir/ca.crt" "$path/ca.crt"
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -keyout "$path/key.pem" -out "$path/request" -subj "/CN=$name"
    cat > "$path/ext" <<'EXT'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid:always
subjectAltName=IP:127.0.0.1
extendedKeyUsage=serverAuth,clientAuth
EXT
    openssl x509 -req -in "$path/request" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
        -CAcreateserial -out "$path/cert.pem" -days 1 -extfile "$path/ext"
    openssl verify -x509_strict -CAfile "$dir/ca.crt" "$path/cert.pem"
    # Synthetic keys are shared only inside the private temporary directory.
    chmod 755 "$path"
    chmod 644 "$path"/*.pem "$path"/*.crt
done
cat > "$dir/broker/mosquitto.conf" <<'CONF'
listener 8883 127.0.0.1
cafile /tls/ca.crt
certfile /tls/cert.pem
keyfile /tls/key.pem
require_certificate true
use_identity_as_username true
allow_anonymous false
acl_file /tls/acl
CONF
cat > "$dir/broker/acl" <<'ACL'
user app
topic write ocpp_observer/scharger/#
topic write scharger/controller/#
topic write homeassistant/#
topic read homeassistant/status
topic read scharger/controller/command/#
topic read scharger/controller/input/#
topic read ocpp_observer/scharger/command/#
user probe
topic read ocpp_observer/scharger/availability
ACL
chmod 644 "$dir/broker/acl" "$dir/broker/mosquitto.conf"
broker=$(docker create --network none eclipse-mosquitto:2 mosquitto -c /tls/mosquitto.conf)
docker cp "$dir/broker" "$broker:/tls"
docker cp "$dir/probe" "$broker:/probe"
docker start "$broker" >/dev/null
app=$(docker create --network "container:$broker" \
    -e OCPP_LISTEN_HOST=0.0.0.0 -e OCPP_ALLOWED_CLIENT_IP=127.0.0.1 \
    -e OCPP_ALLOWED_ID_TAGS=sim -e OCPP_REMOTE_START_ID_TAG=sim \
    -e OCPP_TLS_CA=/tls/ca.crt -e OCPP_TLS_CERT=/tls/cert.pem -e OCPP_TLS_KEY=/tls/key.pem \
    -e MQTT_HOST=127.0.0.1 -e MQTT_TLS_CA=/tls/ca.crt \
    -e MQTT_TLS_CERT=/tls/cert.pem -e MQTT_TLS_KEY=/tls/key.pem "$image")
docker cp "$dir/app" "$app:/tls"
docker start "$app" >/dev/null
sleep 2
docker exec "$broker" mosquitto_sub -h 127.0.0.1 -p 8883 --cafile /probe/ca.crt \
    --cert /probe/cert.pem --key /probe/key.pem -W 8 -C 1 \
    -t ocpp_observer/scharger/availability | grep -qx online
cat > "$dir/probe/test.py" <<'PYTEST'
import asyncio
import json
import ssl
import websockets

async def main():
    context = ssl.create_default_context(cafile="/tmp/ca.crt")
    url = "wss://127.0.0.1:9000/demo"
    try:
        async with websockets.connect(url, ssl=context, subprotocols=["ocpp1.6"]):
            raise AssertionError("Missing charger certificate accepted")
    except (OSError, websockets.exceptions.InvalidHandshake):
        pass
    context.load_cert_chain("/tmp/cert.pem", "/tmp/key.pem")
    async with websockets.connect(url, ssl=context, subprotocols=["ocpp1.6"]) as ws:
        await ws.send(json.dumps([2,"1","Authorize",{"idTag":"sim"}]))
        reply = json.loads(await asyncio.wait_for(ws.recv(), 3))
        assert reply[2]["idTagInfo"]["status"] == "Accepted", reply
asyncio.run(main())
PYTEST
tar -C "$dir/probe" -cf - cert.pem key.pem ca.crt test.py | docker run --rm -i \
    --network "container:$broker" "$image" sh -ec 'cd /tmp; tar xf -; python -B test.py'
echo "Authenticated MQTT and OCPP TLS checks passed"
