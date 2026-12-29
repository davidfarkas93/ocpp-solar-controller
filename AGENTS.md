# OCPP Solar Controller

Python 3.15.3, uv 0.14.0 and the flat ocpp_solar_controller package.
Use `uv sync --locked` and `sh scripts/check.sh` for lint, formatting checks, pytest and packaging.
Run `sh scripts/docker.sh test` and `sh scripts/docker.sh tls` for disposable integration tests.
Use `sh scripts/simulator.sh` for the loopback listener. Use synthetic inputs only.
Never connect tests to a real broker, charger or live data directory.
Keep imports inert. Preserve transaction ownership, restart recovery, stop handling
and atomic energy accounting. Document behavior changes in docs/control.md.
Keep credentials, private deployment details and runtime state outside Git.
Do not commit .venv, dist, caches or generated certificates. Commit uv.lock.

## Editor tasks

Open Zed’s task picker and run `OCPP: Check all • Python` for the standard check. The command source is [.zed/tasks.json](.zed/tasks.json). Agents should inspect the selected task and run its command from this directory. Keep command changes in that file. Do not start deployment or hardware tasks as part of verification.

See the [architecture and verification decision](WORKFLOW.md). Use the Workflow tasks in [.zed/tasks.json](.zed/tasks.json) to review context and changes.
