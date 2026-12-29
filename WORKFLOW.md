# Solar charging controller

## Architecture

The Python package coordinates solar charging decisions and charger communication. Tests exercise the package separately from the container runtime.

- [ocpp_solar_controller](ocpp_solar_controller)
- [tests](tests)
- [scripts](scripts)
- [pyproject.toml](pyproject.toml)
- [uv.lock](uv.lock)

## Decision 001 · Verification boundary

Use the locked Python environment for reproducible checks. Validate charging decisions with simulated inputs. Container deployment and device control remain separate operations.

## Developer checks

Run **OCPP: Check all • Python** in [Zed tasks](.zed/tasks.json) from this directory. The catalog is the command source. Review the [project constraints](AGENTS.md) before edits. Review changes and context through the Workflow tasks.
