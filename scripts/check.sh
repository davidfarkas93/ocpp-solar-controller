#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
sh test.sh
uv build --no-sources
