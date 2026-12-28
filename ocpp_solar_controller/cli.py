"""Command-line entry point. Merely importing the package never starts a service."""

import argparse
import asyncio
import os
from importlib.metadata import version


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="ocpp-solar-controller",
        description="Run the solar-aware OCPP 1.6 controller using environment settings.",
    )
    parser.add_argument("--version", action="version", version=version("ocpp-solar-controller"))
    parser.parse_args()
    os.umask(0o077)
    from . import observer

    observer.initialize()
    asyncio.run(observer.main())
