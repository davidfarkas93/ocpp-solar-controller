"""Isolate every test and subprocess from real charger and broker settings."""

import os

import pytest


@pytest.fixture(scope="session", autouse=True)
def isolated_environment(tmp_path_factory):
    with pytest.MonkeyPatch.context() as env:
        for name in list(os.environ):
            if name.startswith(("OCPP_", "MQTT_", "CONTROLLER_")):
                env.delenv(name)
        env.setenv("OCPP_DATA_DIR", str(tmp_path_factory.mktemp("controller")))
        yield
