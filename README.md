# OCPP Solar Controller

A solar-aware OCPP 1.6 EV charging controller with Home Assistant integration.
It manages one Huawei SCharger over WebSocket and uses MQTT discovery for
controls, power measurements and session history. Solar mode adjusts a
transaction's power ceiling using surplus generation and per-phase grid
measurements. Charge Now temporarily overrides the selected mode.

The controller supports a subset of OCPP 1.6 JSON. It assumes separate site
power protection and uses Europe/Budapest for local accounting. Compatibility
with other charger models is unverified. See [Charging controls and telemetry](docs/control.md)
for modes, ownership rules, topic contracts and confirmation timeouts.

## Development

Use uv 0.14.0 and Python 3.15.3. The importable package lives directly under
`ocpp_solar_controller/`. Run commands from the repository root.

```sh
uv sync --locked
uv run --locked ocpp-solar-controller --version
uv run --locked pytest
sh scripts/check.sh
```

The check script runs Ruff lint and format checks, pytest, and builds the
wheel and source distribution in `dist/`. Use `uv run --locked ruff format .`
to apply formatting. Change dependencies in `pyproject.toml`, then run
`uv lock` and review the lockfile. The installed CLI and
`python -m ocpp_solar_controller` use the same entry point.
Importing the package does not start the controller or open its database.

### Zed

Open this repository as the worktree root. In the command palette select
**task: spawn** and filter for **OCPP**. The project tasks in
`.zed/tasks.json` run on the connected development host. Start with
**OCPP: Check all • Python**. Docker tasks require local Docker access or
noninteractive sudo for Docker. They never deploy the controller.

## Try a simulator

```sh
sh scripts/simulator.sh
```

The script uses a temporary data directory, disables MQTT, and starts the
loopback listener with a synthetic tag. It discards the simulator state on exit.

Connect a simulator to `ws://127.0.0.1:9000/demo-charger` using subprotocol
`ocpp1.6` and tag `demo-tag`. Press Ctrl+C to stop.

## Docker

Build and run an isolated instance with an empty named volume. This example
exposes no host ports. Only a client inside the container's network namespace
can reach its loopback listener.

```sh
docker build -t ocpp-solar-controller:local .
docker run --rm --network none -v ocpp-demo:/data ocpp-solar-controller:local
```

The image runs as UID and GID 65534. A new named volume inherits the image's
writable data directory. An existing bind mount must already be writable by
that user. Keep one writer per data directory. Use a separate volume for
testing. Runtime data can restore automatic operation after restart.

## Before connecting a charger

| Setting | Default | Effect |
| --- | --- | --- |
| `OCPP_LISTEN_HOST` | `127.0.0.1` | Bind address inside the process's network namespace |
| `OCPP_LISTEN_PORT` | `9000` | WebSocket port |
| `OCPP_ALLOWED_CLIENT_IP` | Loopback for local use | Required for a non-loopback listener. Only this exact source IP can connect |
| `OCPP_AUTH_MODE` | `allowlist` | Require an allowed tag for authorization and starts |
| `OCPP_ALLOWED_ID_TAGS` | Empty | Comma-separated, case-sensitive tags, at most 20 characters each. Empty denies all starts |
| `OCPP_REMOTE_START_ID_TAG` | `HA_AUTO_CHARGE` | Must also be allowed to send remote starts in allowlist mode |
| `MQTT_HOST` | Empty | Setting this enables MQTT v5 discovery, telemetry and command subscriptions |
| `OCPP_DATA_DIR` | `/data` | SQLite, journal and snapshots |
| `OCPP_EVENT_LOG_BYTES` | `8388608` | Rotation threshold per journal segment, minimum 1024 |

## Network security

Loopback simulators can use plaintext without TLS settings. A network listener
defaults to mutual TLS. A remote MQTT broker defaults to TLS with certificate
and hostname verification. Configuration is validated before reading the journal
or opening SQLite. No TLS failure causes a fallback to plaintext.

- **Charger** — Set `OCPP_TRANSPORT=mtls`, the exact charger IP and the
  network bind address. Mount `OCPP_TLS_CERT` (server certificate chain),
  `OCPP_TLS_KEY` (private key), and `OCPP_TLS_CA` (a dedicated CA for this
  charger's client certificate). Each setting is a file path. Configure the
  charger to trust the server and use `wss://` with `ocpp1.6`. The endpoint
  rejects WebSocket requests carrying an Origin header. Check firmware support
  before cutover. A shared client CA trusts every certificate it issues.
- **Tags** — For a network deployment include the remote start tag and all
  authorized physical tags in `OCPP_ALLOWED_ID_TAGS`. Missing remote permission
  stops startup. The explicit `trusted-client` policy accepts any tag from
  the admitted charger. It requires an empty tag list.
- **Broker** — Use `MQTT_TRANSPORT=tls` and the broker certificate's DNS name
  in `MQTT_HOST`. The default TLS port is 8883. Set `MQTT_TLS_CA` for a
  private CA or use the system trust store. Supply `MQTT_USERNAME` and
  `MQTT_PASSWORD` or a client certificate and key using `MQTT_TLS_CERT` and
  `MQTT_TLS_KEY`. Restrict command and telemetry publishers with broker ACLs.
  MQTT state and Home Assistant discovery can contain serial numbers.
- **Secrets** — Keep credentials outside Git. Mount key files read-only,
  readable by UID 65534. Keep device traffic on an isolated network. Avoid
  internet exposure and shared reverse proxy addresses.

## Upgrading an existing installation

1. Schedule an idle window. Stop automation and the old writer after checking
   there is no active transaction, pending command or armed override. Record the
   old image, mode and counters. Back up the entire directory including any
   SQLite WAL and SHM files, journal, snapshots and configuration. Store this
   encrypted archive separately. Verify a restore before proceeding.
2. Test an isolated copy with MQTT disabled. Compare database integrity,
   session history, counters, policy, solar data and the next transaction ID.
   Keep the original raw event history outside rotation. Use a fresh restored
   copy for the actual cutover. Keep credentials outside the working data mount.
3. For an existing Compose service named `ocpp-observer`, the optional
   [migration override](compose.migration.yaml) preserves service identity,
   topic prefixes and previous tag acceptance. It explicitly enables
   **unencrypted** transport for existing equipment on a trusted private LAN.
   It requires a single allowed charger IP and MQTT credentials.
   The override sets `OCPP_REQUIRE_RESTORE=1` to reject a missing or empty
   database, journal or state file before opening the store.
   Use only if the existing endpoints cannot support TLS during migration.
   Do not use this override for a new installation.
4. Preload the tested image. Set `SOLAR_CONTROLLER_IMAGE` to its immutable
   reference and `SOLAR_CONTROLLER_DATA` to the absolute path of the restored
   working directory. Validate the merge from the existing stack directory
   with `docker compose -f compose.yaml -f /path/to/compose.migration.yaml config --quiet`.
   Confirm the merged mount and image privately. Do not publish rendered
   configuration. Enable TLS separately on each endpoint by removing its
   `legacy-plaintext` override and configuring certificates and ports.
5. Start only one writer. Verify OCPP negotiation, broker availability,
   entity identity, mode, energy totals and limits before enabling automation.
   A fresh instance starts in Off, but restored state can resume automatic
   operation. Check a supervised start and stop.
6. Roll back before new activity by stopping the new instance and restoring
   the untouched old directory and old image. If new activity occurred,
   preserve both copies and reconcile them first. The legacy reader cannot
   interpret the new journal checkpoints.

## Data retention

The first startup streams legacy JSONL. New rows contain an event name,
timestamp, optional action and a transaction checkpoint. They omit raw frames,
tags, IP addresses and charger names. Startup normally reads just the final
checkpoint. A partial tail triggers streaming recovery. Rotation keeps
`events.jsonl` and one `events.previous.jsonl` on a filesystem that supports
hard links and atomic rename. Leave rotation to the application.

Legacy logs may contain private payloads and exceed the new limit until they
rotate out. Rotation does not erase existing backups or bound SQLite history.
Keep `state.json` and the database private. `latest.json` contains only the
last call time and action. Console logs redact dynamic fields.

## Verification

- `sh test.sh` runs pytest with isolated data and no environment credentials.
  Pass a file or filter, for example `sh test.sh tests/test_release.py -k replay`.
- `sh scripts/docker.sh build` builds the multi-stage runtime image. It contains
  a non-editable installation without uv, pytest, Ruff or the test suite.
- `sh scripts/docker.sh test` runs pytest against the installed package inside
  the test image, then exercises the production image with disposable Mosquitto
  and a simulated charger on isolated loopback.
- `sh scripts/docker.sh tls` uses OpenSSL and Docker to verify authenticated
  MQTT and OCPP and reject a charger without a client certificate.
- `sh scripts/docker.sh compose` validates and builds the isolated example.
  `docker compose up` uses a dedicated simulator volume and no external network.
  Keep the private migration override separate from this example.

## License

[MIT](LICENSE)
