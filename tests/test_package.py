import os
import subprocess
import sys
from importlib.metadata import version

import pytest


def test_imports_are_inert(tmp_path):
    code = """
import logging, pkgutil, importlib
import ocpp_solar_controller as package
before = list(logging.getLogger().handlers)
for module in pkgutil.iter_modules(package.__path__, package.__name__ + "."):
    importlib.import_module(module.name)
from ocpp_solar_controller import observer
assert not any(hasattr(observer, name) for name in ("controller_store", "mqtt_publisher", "charging_controller"))
assert logging.getLogger().handlers == before
"""
    subprocess.run(
        [sys.executable, "-I", "-c", code],
        cwd=tmp_path,
        check=True,
        env=dict(os.environ, OCPP_DATA_DIR=str(tmp_path), OCPP_REQUIRE_RESTORE="1"),
    )
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "command", [["ocpp-solar-controller"], [sys.executable, "-m", "ocpp_solar_controller"]]
)
def test_version_without_startup(command, tmp_path):
    output = subprocess.check_output(
        [*command, "--version"],
        text=True,
        cwd=tmp_path,
        env=dict(os.environ, OCPP_DATA_DIR=str(tmp_path), OCPP_REQUIRE_RESTORE="1"),
    )
    assert output.strip() == version("ocpp-solar-controller")
    assert not list(tmp_path.iterdir())
