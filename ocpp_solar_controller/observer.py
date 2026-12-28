"""Solar-aware OCPP 1.6 charging controller with Home Assistant integration."""

import asyncio
import json
import logging
import os
import signal
import threading
import time
from contextlib import suppress
from dataclasses import fields
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import websockets
from websockets.exceptions import ConnectionClosed

from .access_policy import AccessPolicy, PrivateLog
from .charging_controller import (
    RUNTIME_POLICY_SPECS,
    ActionKind,
    ChargerSnapshot,
    ChargingController,
    ControllerAction,
    ControllerConfig,
    ControllerMode,
    SiteTelemetry,
    migrate_runtime_policy_overrides,
)
from .controller_store import ControllerStore, EnergyAttribution
from .event_journal import (
    MAX_TRANSACTION_ID,
    MIN_TRANSACTION_ID,
    Journal,
    recover,
    safe_action,
    unrelated_transaction,
    valid_transaction_id,
)
from .forecast_intelligence import ForecastTelemetry
from .solar_intelligence import SolarSample
from .transport import broker_context, charger_context

SESSION_HISTORY_FIELDS = (
    "session_id",
    "transaction_id",
    "started_at",
    "ended_at",
    "mode",
    "ownership",
    "automatic_start",
    "energy_kwh",
    "pv_energy_kwh",
    "grid_energy_kwh",
    "unclassified_energy_kwh",
    "pv_share_pct",
    "duration_s",
    "charging_s",
    "ocpp_limit_changes",
    "emma_interventions",
    "stop_reason",
)


def compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def public_session_record(session: dict[str, Any]) -> dict[str, Any]:
    return {key: session.get(key) for key in SESSION_HISTORY_FIELDS}


LOG = logging.getLogger("ocpp-solar-controller")
write_lock = asyncio.Lock()
controller_action_lock = asyncio.Lock()
latest: dict[str, Any] = {}
main_event_loop: asyncio.AbstractEventLoop | None = None
active_websocket: websockets.WebSocketServerProtocol | None = None
active_charge_point_id: str | None = None
pending_remote_starts: set[str] = set()
pending_remote_stops: dict[str, int] = {}
pending_smart_charging_calls: dict[str, tuple[str, int | None, int]] = {}
pending_read_only_calls: dict[str, str] = {}
remote_start_confirmation_task: asyncio.Task[None] | None = None
remote_stop_confirmation_task: asyncio.Task[None] | None = None


def transaction_state_from_events() -> tuple[bool | None, int | None, int]:
    return recover(EVENTS_FILE)


def initial_state() -> dict[str, Any]:
    state: dict[str, Any] = {
        "connected": False,
        "charging": False,
        "transaction_active": False,
        "active_transaction_id": None,
        "status": "Unknown",
        "error_code": "NoError",
        "phase_count": 0,
        "charging_power_kw": None,
        "current_l1_a": None,
        "current_l2_a": None,
        "current_l3_a": None,
        "voltage_l1_v": None,
        "voltage_l2_v": None,
        "voltage_l3_v": None,
        "total_energy_kwh": None,
        "session_energy_kwh": None,
        "session_start": None,
        "session_duration_s": None,
        "last_seen": None,
        "last_stop_reason": None,
        "charge_point_id": None,
        "vendor": "Huawei",
        "model": "SCharger 22KT-S0",
        "serial_number": None,
        "firmware_version": None,
        "meter_start_kwh": None,
        "last_remote_start": None,
        "remote_start_status": None,
        "remote_start_error": None,
        "last_remote_stop": None,
        "remote_stop_status": None,
        "remote_stop_error": None,
        "charging_limit_w": None,
        "pending_charging_limit_w": None,
        "last_charging_limit_request": None,
        "charging_limit_status": None,
        "charging_limit_error": None,
        "last_meter_value": None,
    }
    try:
        saved = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(saved, dict):
            state.update(saved)
    except json.JSONDecodeError, OSError:
        pass
    if recovered_transaction_active is not None:
        state["transaction_active"] = recovered_transaction_active
        state["active_transaction_id"] = recovered_transaction_id
    # A process restart must never claim that the charger is still connected.
    state["connected"] = False
    state["charging"] = False
    return state


state_lock = threading.Lock()


def controller_config() -> ControllerConfig:
    """Use dataclass defaults for unset values and keep the original env names."""
    settings: dict[str, int | float | bool] = {
        "start_confirmation_s": REMOTE_START_CONFIRM_TIMEOUT_S,
        "candidate_step_w": SMART_CHARGING_STEP_W,
        "charge_now_limit_w": SMART_CHARGING_MAX_W,
    }
    for field in fields(ControllerConfig):
        if field.name in settings or field.name in {"timezone_name", "pv_capture_tolerance_w"}:
            continue
        value = os.getenv(f"CONTROLLER_{field.name.upper()}")
        if value is None:
            continue
        if isinstance(field.default, bool):
            settings[field.name] = value.strip().lower() not in {"0", "false", "no", "off"}
        else:
            settings[field.name] = type(field.default)(value)
    return ControllerConfig(**settings)


last_controller_state: str | None = None
last_controller_reason_code: str | None = None
last_emma_limiting = False
last_controller_transaction_active = False
last_solar_opportunity_active = False
last_forecast_stale = False

READ_ONLY_CONFIGURATION_KEYS = [
    "SupportedFeatureProfiles",
    "HeartbeatInterval",
    "WebSocketPingInterval",
    "MeterValueSampleInterval",
    "MeterValuesSampledData",
    "ClockAlignedDataInterval",
    "MeterValuesAlignedData",
    "StopTxnSampledData",
    "StopTxnAlignedData",
    "ChargeProfileMaxStackLevel",
    "ChargingScheduleAllowedChargingRateUnit",
    "ChargingScheduleMaxPeriods",
    "MaxChargingProfilesInstalled",
]

READ_ONLY_DIAGNOSTIC_CONFIGURATION_KEYS = [
    "AllowOfflineTxForUnknownId",
    "AuthorizeRemoteTxRequests",
    "LocalAuthorizeOffline",
    "LocalPreAuthorize",
    "LocalAuthListEnabled",
]

METER_VALUES_SAMPLED_DATA = "Energy.Active.Import.Register,Power.Active.Import,Current.Import,Voltage"


MQTT_ENTITIES: dict[str, dict[str, Any]] = {
    "status": {"name": "Status", "icon": "mdi:ev-station"},
    "charging_power_kw": {
        "name": "Charging power",
        "device_class": "power",
        "state_class": "measurement",
        "unit_of_measurement": "kW",
        "icon": "mdi:flash",
    },
    "phase_count": {
        "name": "Active phases",
        "state_class": "measurement",
        "icon": "mdi:sine-wave",
    },
    **{
        f"{kind}_l{phase}_{unit.lower()}": {
            "name": f"L{phase} {kind}",
            "device_class": kind,
            "state_class": "measurement",
            "unit_of_measurement": unit,
        }
        for kind, unit in (("current", "A"), ("voltage", "V"))
        for phase in (1, 2, 3)
    },
    "total_energy_kwh": {
        "name": "Total charged energy",
        "device_class": "energy",
        "state_class": "total_increasing",
        "unit_of_measurement": "kWh",
        "icon": "mdi:counter",
    },
    "session_energy_kwh": {
        "name": "Session energy",
        "device_class": "energy",
        "unit_of_measurement": "kWh",
        "icon": "mdi:battery-charging",
    },
    "session_start": {
        "name": "Session start",
        "device_class": "timestamp",
        "icon": "mdi:clock-start",
    },
    "session_duration_s": {
        "name": "Session duration",
        "device_class": "duration",
        "state_class": "measurement",
        "unit_of_measurement": "s",
        "icon": "mdi:timer-outline",
    },
    "last_seen": {
        "name": "Last seen",
        "device_class": "timestamp",
        "entity_category": "diagnostic",
        "icon": "mdi:clock-check-outline",
    },
    "error_code": {
        "name": "OCPP error",
        "entity_category": "diagnostic",
        "icon": "mdi:alert-circle-outline",
    },
    "last_stop_reason": {
        "name": "Last stop reason",
        "entity_category": "diagnostic",
        "icon": "mdi:stop-circle-outline",
    },
    "firmware_version": {
        "name": "Firmware version",
        "entity_category": "diagnostic",
        "icon": "mdi:chip",
    },
    "last_remote_start": {
        "name": "Last remote start request",
        "device_class": "timestamp",
        "entity_category": "diagnostic",
        "icon": "mdi:clock-start",
    },
    "remote_start_status": {
        "name": "Remote start status",
        "entity_category": "diagnostic",
        "icon": "mdi:play-network-outline",
    },
    "remote_start_error": {
        "name": "Remote start error",
        "entity_category": "diagnostic",
        "icon": "mdi:alert-circle-outline",
    },
    "active_transaction_id": {
        "name": "Active transaction ID",
        "entity_category": "diagnostic",
        "icon": "mdi:identifier",
    },
    "last_remote_stop": {
        "name": "Last remote stop request",
        "device_class": "timestamp",
        "entity_category": "diagnostic",
        "icon": "mdi:clock-end",
    },
    "remote_stop_status": {
        "name": "Remote stop status",
        "entity_category": "diagnostic",
        "icon": "mdi:stop-network-outline",
    },
    "remote_stop_error": {
        "name": "Remote stop error",
        "entity_category": "diagnostic",
        "icon": "mdi:alert-circle-outline",
    },
    "last_charging_limit_request": {
        "name": "Last charging limit request",
        "device_class": "timestamp",
        "entity_category": "diagnostic",
        "icon": "mdi:clock-edit-outline",
    },
    "charging_limit_status": {
        "name": "Charging limit status",
        "entity_category": "diagnostic",
        "icon": "mdi:speedometer",
    },
    "charging_limit_error": {
        "name": "Charging limit error",
        "entity_category": "diagnostic",
        "icon": "mdi:alert-circle-outline",
    },
}

MQTT_BINARY_ENTITIES: dict[str, dict[str, Any]] = {
    "connected": {
        "name": "OCPP connected",
        "device_class": "connectivity",
    },
    "charging": {
        "name": "Charging",
        "device_class": "battery_charging",
    },
    "transaction_active": {
        "name": "Transaction active",
        "icon": "mdi:playlist-play",
    },
}


def utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def ocpp_request_id(prefix: str) -> str:
    """Return an OCPP 1.6 CALL UniqueId safely below the 36-char limit."""
    return f"{prefix[:8]}-{time.time_ns():x}"


def parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def numeric_value(value: Any) -> float | None:
    try:
        return float(value)
    except TypeError, ValueError:
        return None


def normalized_measurement(value: Any, unit: str, target: str) -> float | None:
    number = numeric_value(value)
    if number is None:
        return None
    if target == "kW" and unit == "W":
        return number / 1000
    if target == "kWh" and unit == "Wh":
        return number / 1000
    return number


def mqtt_device() -> dict[str, Any]:
    with state_lock:
        state = dict(charger_state)
    device: dict[str, Any] = {
        "identifiers": [MQTT_DEVICE_ID],
        "name": "Huawei Smart Charger",
        "manufacturer": state.get("vendor") or "Huawei",
        "model": state.get("model") or "SCharger 22KT-S0",
    }
    if state.get("serial_number"):
        device["serial_number"] = state["serial_number"]
    if state.get("firmware_version"):
        device["sw_version"] = state["firmware_version"]
    return device


class MqttPublisher:
    def __init__(self) -> None:
        self.enabled = bool(MQTT_HOST)
        self.connected = False
        if not self.enabled:
            LOG.info("MQTT publishing disabled: MQTT_HOST is not configured")
            return

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"ocpp-observer-{MQTT_DEVICE_ID}",
            protocol=mqtt.MQTTv5,
        )
        if MQTT_SSL is not None:
            self.client.tls_set_context(MQTT_SSL)
        if MQTT_USERNAME:
            self.client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        self.client.will_set(
            f"{MQTT_TOPIC_PREFIX}/availability",
            payload="offline",
            qos=1,
            retain=True,
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    def start(self) -> None:
        if not self.enabled:
            return
        LOG.info("Connecting MQTT host=%s port=%s", MQTT_HOST, MQTT_PORT)
        self.client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
        self.client.loop_start()

    def stop(self) -> None:
        if not self.enabled:
            return
        if self.connected:
            self.client.publish(
                f"{MQTT_TOPIC_PREFIX}/availability",
                "offline",
                qos=1,
                retain=True,
            ).wait_for_publish(timeout=2)
        self.client.disconnect()
        self.client.loop_stop()

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None,
    ) -> None:
        del userdata, flags, properties
        if reason_code.is_failure:
            LOG.error("MQTT connection failed reason=%s", reason_code)
            return
        self.connected = True
        LOG.info("MQTT connected host=%s port=%s", MQTT_HOST, MQTT_PORT)
        client.subscribe("homeassistant/status", qos=1)
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/command/charging_limit_w", qos=1)
        for command in (
            "mode",
            "charge_now_power_w",
            "charge_now_duration",
            "charge_now_max",
            "charge_now_start",
            "return_to_automatic",
            "stop",
            "policy/#",
        ):
            client.subscribe(f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/{command}", qos=1)
        for source in ("site", "forecast"):
            client.subscribe(f"{MQTT_CONTROLLER_TOPIC_PREFIX}/input/{source}", qos=1)
        client.subscribe(f"{MQTT_TOPIC_PREFIX}/command/clear_charging_limit", qos=1)
        self.publish_discovery()
        self.publish_state()

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None,
    ) -> None:
        del client, userdata, disconnect_flags, properties
        self.connected = False
        LOG.warning("MQTT disconnected reason=%s", reason_code)

    def _on_message(self, client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        del client, userdata
        if message.retain and (
            message.topic.startswith(f"{MQTT_TOPIC_PREFIX}/command/")
            or message.topic.startswith(f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/")
        ):
            LOG.warning("Ignoring retained MQTT command topic=%s", message.topic)
            return
        if message.topic == "homeassistant/status" and message.payload == b"online":
            self.publish_discovery()
            self.publish_state()
        elif message.topic == f"{MQTT_TOPIC_PREFIX}/command/charging_limit_w":
            try:
                requested_limit_w = int(round(float(message.payload.decode("ascii"))))
            except ValueError, OverflowError:
                LOG.warning("Invalid MQTT charging limit payload=%r", message.payload)
                update_charger_state(
                    charging_limit_status="Failed",
                    charging_limit_error="Charging limit must be a number in watts",
                )
                return
            queue_set_charging_limit(requested_limit_w, "mqtt_number")
        elif (
            message.topic == f"{MQTT_TOPIC_PREFIX}/command/clear_charging_limit"
            and message.payload == b"PRESS"
        ):
            queue_clear_charging_limit("mqtt_button")
        elif message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/mode":
            try:
                mode = ControllerMode(message.payload.decode("utf-8"))
            except ValueError, OverflowError:
                LOG.warning("Invalid controller mode payload=%r", message.payload)
                return
            queue_controller_mode(mode)
        elif message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/policy":
            try:
                payload = json.loads(message.payload)
                if not isinstance(payload, dict):
                    raise ValueError("policy command must be a JSON object")
                unknown = set(payload) - {"set", "reset", "reset_all"}
                if unknown:
                    raise ValueError(f"unknown policy command fields: {sorted(unknown)}")
                set_values = payload.get("set", {})
                reset_keys = payload.get("reset", [])
                reset_all = payload.get("reset_all", False)
                if not isinstance(set_values, dict):
                    raise ValueError("policy set must be an object")
                if not isinstance(reset_keys, list) or not all(isinstance(key, str) for key in reset_keys):
                    raise ValueError("policy reset must be a string array")
                if not isinstance(reset_all, bool):
                    raise ValueError("policy reset_all must be boolean")
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                LOG.warning("Invalid runtime policy command: %s", exc)
                queue_runtime_policy_error(str(exc))
                return
            queue_runtime_policy(set_values, reset_keys, reset_all)
        elif message.topic.startswith(f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/policy/"):
            key = message.topic.rsplit("/", 1)[-1]
            if key == "reset_all" and message.payload == b"PRESS":
                queue_runtime_policy({}, [], True)
                return
            spec = RUNTIME_POLICY_SPECS.get(key)
            if spec is not None and spec.value_type is bool:
                value_text = message.payload.decode("ascii", errors="ignore").upper()
                if value_text not in {"ON", "OFF"}:
                    queue_runtime_policy_error(f"{key} must be ON or OFF")
                    return
                queue_runtime_policy({key: value_text == "ON"}, [], False)
                return
            try:
                value = float(message.payload.decode("ascii"))
            except ValueError, OverflowError:
                queue_runtime_policy_error(f"{key} must be numeric")
                return
            queue_runtime_policy({key: value}, [], False)
        elif message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/input/site":
            try:
                payload = json.loads(message.payload)
                if not isinstance(payload, dict):
                    raise ValueError("site telemetry must be a JSON object")
                telemetry = SiteTelemetry.from_payload(payload)
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                LOG.warning("Invalid controller site telemetry: %s", exc)
                return
            queue_controller_telemetry(telemetry)
        elif message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/input/forecast":
            try:
                payload = json.loads(message.payload)
                if not isinstance(payload, dict):
                    raise ValueError("forecast must be a JSON object")
                forecast = ForecastTelemetry.from_payload(payload)
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                LOG.warning("Invalid controller forecast: %s", exc)
                queue_forecast_error(str(exc))
                return
            queue_controller_forecast(forecast)
        elif message.topic == (f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_power_w"):
            try:
                power_w = int(round(float(message.payload.decode("ascii"))))
            except ValueError, OverflowError:
                LOG.warning("Invalid Charge Now power payload=%r", message.payload)
                return
            queue_charge_now_power(power_w)
        elif message.topic == (f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_duration"):
            try:
                duration_name = message.payload.decode("utf-8")
            except UnicodeDecodeError:
                return
            queue_charge_now_duration(duration_name)
        elif (
            message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_max"
            and message.payload == b"PRESS"
        ):
            queue_charge_now_max()
        elif (
            message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_start"
            and message.payload == b"PRESS"
        ):
            queue_charge_now_start()
        elif (
            message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/return_to_automatic"
            and message.payload == b"PRESS"
        ):
            queue_return_to_automatic()
        elif message.topic == f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/stop" and message.payload == b"PRESS":
            queue_manual_stop()

    def publish_discovery(self) -> None:
        if not self.enabled or not self.connected:
            return
        device = mqtt_device()
        availability = [{"topic": f"{MQTT_TOPIC_PREFIX}/availability"}]
        session_availability = [{"topic": f"{MQTT_TOPIC_PREFIX}/session_availability"}]
        origin = {"name": "OCPP Solar Controller", "sw_version": version("ocpp-solar-controller")}

        def discover(component: str, key: str, payload: dict | None = None) -> None:
            # Empty retained messages remove obsolete discovery entries.
            topic = f"homeassistant/{component}/{MQTT_DEVICE_ID}/{key}/config"
            data = "" if payload is None else compact_json(payload | {"device": device, "origin": origin})
            self.client.publish(topic, data, qos=1, retain=True)

        for key, entity in MQTT_ENTITIES.items():
            payload = {
                **entity,
                "unique_id": f"{MQTT_DEVICE_ID}_{key}",
                "state_topic": f"{MQTT_TOPIC_PREFIX}/state",
                "value_template": f"{{{{ value_json.{key} }}}}",
                "availability": availability,
            }
            discover("sensor", key, payload)
        for key, entity in MQTT_BINARY_ENTITIES.items():
            payload = {
                **entity,
                "unique_id": f"{MQTT_DEVICE_ID}_{key}",
                "state_topic": f"{MQTT_TOPIC_PREFIX}/state",
                "value_template": (f"{{{{ 'ON' if value_json.{key} else 'OFF' }}}}"),
                "payload_on": "ON",
                "payload_off": "OFF",
                "availability": availability,
            }
            discover("binary_sensor", key, payload)
        # Delete the retained legacy controls. Their command topics are no
        # longer subscribed; the controller contract owns start and stop.
        for legacy_control in ("remote_start", "remote_stop"):
            discover("button", legacy_control)
        charging_limit_payload = {
            "name": "Charging power limit",
            "unique_id": f"{MQTT_DEVICE_ID}_charging_limit_w",
            "command_topic": f"{MQTT_TOPIC_PREFIX}/command/charging_limit_w",
            "state_topic": f"{MQTT_TOPIC_PREFIX}/state",
            "value_template": (
                "{{ value_json.charging_limit_w if value_json.charging_limit_w is number else '' }}"
            ),
            "min": SMART_CHARGING_MIN_W,
            "max": SMART_CHARGING_MAX_W,
            "step": SMART_CHARGING_STEP_W,
            "mode": "slider",
            "unit_of_measurement": "W",
            "device_class": "power",
            "availability": session_availability,
            "icon": "mdi:speedometer",
            "entity_category": "config",
        }
        discover("number", "charging_limit_w", charging_limit_payload)
        clear_limit_button_payload = {
            "name": "Clear charging power limit",
            "unique_id": f"{MQTT_DEVICE_ID}_clear_charging_limit",
            "command_topic": (f"{MQTT_TOPIC_PREFIX}/command/clear_charging_limit"),
            "payload_press": "PRESS",
            "availability": session_availability,
            "icon": "mdi:speedometer-slow",
            "entity_category": "config",
        }
        discover("button", "clear_charging_limit", clear_limit_button_payload)
        controller_entities = {
            "base_mode": ("ev_base_mode", "EV Base Mode", {}),
            "state": ("ev_controller_state", "EV Controller State", {}),
            "intent": ("ev_controller_intent", "EV Controller Intent", {}),
            "reason": ("ev_controller_reason", "EV Controller Reason", {}),
            "reason_code": ("ev_controller_reason_code", "EV Reason Code", {}),
            "next_intent": ("ev_next_intent", "EV Next Intent", {}),
            "next_action_at": (
                "ev_next_action_at",
                "EV Next Action At",
                {"device_class": "timestamp"},
            ),
            "next_action_in_s": (
                "ev_next_action_in",
                "EV Next Action In",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "requested_power_w": (
                "ev_requested_power",
                "EV Requested Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "target_power_w": (
                "ev_target_power",
                "EV Target Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "active_ocpp_limit_w": (
                "ev_active_ocpp_limit",
                "EV Active OCPP Limit",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pending_ocpp_limit_w": (
                "ev_pending_ocpp_limit",
                "EV Pending OCPP Limit",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "actual_ev_power_w": (
                "ev_charging_power",
                "EV Charging Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "actual_pv_to_ev_w": (
                "ev_pv_to_ev_power",
                "EV PV to EV Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "actual_grid_to_ev_w": (
                "ev_grid_to_ev_power",
                "EV Grid to EV Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "actual_pv_share_pct": (
                "ev_pv_share",
                "EV PV Share",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "grid_l1_w": (
                "ev_grid_l1_power",
                "EV Grid L1 Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "grid_l2_w": (
                "ev_grid_l2_power",
                "EV Grid L2 Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "grid_l3_w": (
                "ev_grid_l3_power",
                "EV Grid L3 Power",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "active_phases": ("ev_active_phases", "EV Active Phases", {"state_class": "measurement"}),
            "telemetry_age_s": (
                "ev_telemetry_age",
                "EV Telemetry Age",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "transaction_pressure": ("ev_transaction_pressure", "EV Transaction Pressure", {}),
            "start_confidence": (
                "ev_start_confidence",
                "EV Start Confidence",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "start_confidence_threshold": (
                "ev_start_confidence_threshold",
                "EV Start Confidence Threshold",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "required_start_stability_s": (
                "ev_required_start_stability",
                "EV Required Start Stability",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "pv_stability_pct": (
                "ev_pv_stability",
                "EV PV Stability",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "cloud_volatility": ("ev_cloud_volatility", "EV Cloud Volatility", {}),
            "expected_solar_window_min": (
                "ev_expected_solar_window",
                "EV Expected Solar Window",
                {"device_class": "duration", "unit_of_measurement": "min"},
            ),
            "dynamic_grace_s": (
                "ev_dynamic_grace",
                "EV Dynamic Grace",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "expected_pv_capture_kwh": (
                "ev_expected_pv_capture",
                "EV Expected PV Capture",
                {"device_class": "energy", "state_class": "measurement", "unit_of_measurement": "kWh"},
            ),
            "local_expected_pv_capture_kwh": (
                "ev_local_expected_pv_capture",
                "EV Local Expected PV Capture",
                {"device_class": "energy", "state_class": "measurement", "unit_of_measurement": "kWh"},
            ),
            "pv_avg_1m_w": (
                "ev_pv_average_1m",
                "EV PV Average 1m",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pv_avg_5m_w": (
                "ev_pv_average_5m",
                "EV PV Average 5m",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pv_avg_15m_w": (
                "ev_pv_average_15m",
                "EV PV Average 15m",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pv_stddev_5m_w": (
                "ev_pv_stddev_5m",
                "EV PV Stddev 5m",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pv_stddev_15m_w": (
                "ev_pv_stddev_15m",
                "EV PV Stddev 15m",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "pv_slope_5m_w_per_min": (
                "ev_pv_slope_5m",
                "EV PV Slope 5m",
                {"state_class": "measurement", "unit_of_measurement": "W/min"},
            ),
            "pv_slope_15m_w_per_min": (
                "ev_pv_slope_15m",
                "EV PV Slope 15m",
                {"state_class": "measurement", "unit_of_measurement": "W/min"},
            ),
            "pv_drop_count_30m": ("ev_pv_drops_30m", "EV PV Drops 30m", {"state_class": "measurement"}),
            "pv_recovery_count_30m": (
                "ev_pv_recoveries_30m",
                "EV PV Recoveries 30m",
                {"state_class": "measurement"},
            ),
            "median_drop_duration_s": (
                "ev_median_pv_drop",
                "EV Median PV Drop",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "median_recovery_s": (
                "ev_median_pv_recovery",
                "EV Median PV Recovery",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "solar_envelope_w": (
                "ev_solar_envelope",
                "EV Solar Envelope",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "solar_envelope_ratio_pct": (
                "ev_solar_envelope_ratio",
                "EV Solar Envelope Ratio",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "solar_envelope_days": (
                "ev_solar_envelope_days",
                "EV Solar Envelope Days",
                {"state_class": "measurement"},
            ),
            "seasonal_policy_state": ("ev_seasonal_policy_state", "EV Seasonal Policy State", {}),
            "seasonal_policy_factor_pct": (
                "ev_seasonal_policy_factor",
                "EV Seasonal Policy Factor",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "seasonal_envelope_peak_w": (
                "ev_seasonal_envelope_peak",
                "EV Seasonal Envelope Peak",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "seasonal_operating_curve_days": (
                "ev_seasonal_operating_days",
                "EV Seasonal Operating Days",
                {"state_class": "measurement"},
            ),
            "seasonal_operating_baseline_pv_w": (
                "ev_seasonal_operating_baseline_pv",
                "EV Seasonal Operating Baseline PV",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "seasonal_operating_window_min": (
                "ev_seasonal_operating_window",
                "EV Seasonal Operating Window",
                {"device_class": "duration", "unit_of_measurement": "min"},
            ),
            "seasonal_operating_capture_kwh": (
                "ev_seasonal_operating_capture",
                "EV Seasonal Operating Capture",
                {
                    "device_class": "energy",
                    "state_class": "measurement",
                    "unit_of_measurement": "kWh",
                },
            ),
            "effective_start_grid_assist_w": (
                "ev_effective_start_grid_assist",
                "EV Effective Start Grid Assist",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "running_grid_assist_w": (
                "ev_running_grid_assist",
                "EV Running Grid Assist",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "effective_running_grid_assist_w": (
                "ev_effective_running_grid_assist",
                "EV Effective Running Grid Assist",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "minimum_useful_pv_w": (
                "ev_minimum_useful_pv",
                "EV Minimum Useful PV",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "solar_readiness_threshold_w": (
                "ev_solar_readiness_threshold",
                "EV Solar Readiness Threshold",
                {"device_class": "power", "unit_of_measurement": "W"},
            ),
            "local_dynamic_grace_s": (
                "ev_local_dynamic_grace",
                "EV Local Dynamic Grace",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "forecast_provider": ("ev_forecast_provider", "EV Forecast Provider", {}),
            "forecast_valid_until": (
                "ev_forecast_valid_until",
                "EV Forecast Valid Until",
                {"device_class": "timestamp"},
            ),
            "forecast_age_s": (
                "ev_forecast_age",
                "EV Forecast Age",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "forecast_quality_pct": (
                "ev_forecast_quality",
                "EV Forecast Quality",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "forecast_condition": ("ev_forecast_condition", "EV Forecast Trend", {}),
            "forecast_weather_condition": (
                "ev_forecast_weather_condition",
                "EV Forecast Weather Condition",
                {},
            ),
            "forecast_expected_window_min": (
                "ev_forecast_expected_window",
                "EV Forecast Expected Window",
                {"device_class": "duration", "unit_of_measurement": "min"},
            ),
            "effective_expected_window_min": (
                "ev_effective_expected_window",
                "EV Effective Expected Window",
                {"device_class": "duration", "unit_of_measurement": "min"},
            ),
            "solar_readiness": (
                "ev_solar_readiness",
                "EV Solar Readiness",
                {},
            ),
            "solar_readiness_reason": (
                "ev_solar_readiness_reason",
                "EV Solar Readiness Reason",
                {},
            ),
            "next_solar_window_start_at": (
                "ev_next_solar_window_start",
                "EV Next Solar Window Start",
                {"device_class": "timestamp"},
            ),
            "solar_window_end_at": (
                "ev_solar_window_end",
                "EV Solar Window End",
                {"device_class": "timestamp"},
            ),
            "solar_window_remaining_min": (
                "ev_solar_window_remaining",
                "EV Solar Window Remaining",
                {"device_class": "duration", "unit_of_measurement": "min"},
            ),
            "expected_solar_charge_kwh": (
                "ev_expected_solar_charge",
                "EV Expected Solar Charge",
                {
                    "device_class": "energy",
                    "state_class": "measurement",
                    "unit_of_measurement": "kWh",
                },
            ),
            "forecast_confidence_adjustment": (
                "ev_forecast_confidence_adjustment",
                "EV Forecast Confidence Adjustment",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "forecast_grace_adjustment_s": (
                "ev_forecast_grace_adjustment",
                "EV Forecast Grace Adjustment",
                {"state_class": "measurement", "unit_of_measurement": "s"},
            ),
            "cloud_cover_now_pct": (
                "ev_cloud_cover_now",
                "EV Cloud Cover Now",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "cloud_cover_next_30m_pct": (
                "ev_cloud_cover_next_30m",
                "EV Cloud Cover Next 30m",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "cloud_cover_next_60m_pct": (
                "ev_cloud_cover_next_60m",
                "EV Cloud Cover Next 60m",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "solar_irradiance_now_w_m2": (
                "ev_solar_irradiance_now",
                "EV Solar Irradiance Now",
                {"state_class": "measurement", "unit_of_measurement": "W/m²"},
            ),
            "solar_irradiance_next_30m_w_m2": (
                "ev_solar_irradiance_next_30m",
                "EV Solar Irradiance Next 30m",
                {"state_class": "measurement", "unit_of_measurement": "W/m²"},
            ),
            "solar_irradiance_next_60m_w_m2": (
                "ev_solar_irradiance_next_60m",
                "EV Solar Irradiance Next 60m",
                {"state_class": "measurement", "unit_of_measurement": "W/m²"},
            ),
            "precipitation_probability_pct": (
                "ev_precipitation_probability",
                "EV Precipitation Probability",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "forecast_error": ("ev_forecast_error", "EV Forecast Error", {}),
            "transaction_ownership": ("ev_transaction_ownership", "EV Transaction Ownership", {}),
            "statistics_integrity": ("ev_statistics_integrity", "EV Statistics Integrity", {}),
            "starts_today": ("ev_starts_today", "EV Starts Today", {}),
            "starts_last_hour": ("ev_starts_last_hour", "EV Starts Last Hour", {}),
            "auto_start_soft_budget": ("ev_auto_start_soft_budget", "EV Auto Start Soft Budget", {}),
            "auto_start_hard_limit": ("ev_auto_start_hard_limit", "EV Auto Start Hard Limit", {}),
            "session_energy_kwh": (
                "ev_session_energy",
                "EV Session Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "session_pv_energy_kwh": (
                "ev_session_pv_energy",
                "EV Session PV Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "session_grid_energy_kwh": (
                "ev_session_grid_energy",
                "EV Session Grid Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "session_pv_share_pct": (
                "ev_session_pv_share",
                "EV Session PV Share",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "session_charging_s": (
                "ev_session_duration",
                "EV Session Duration",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "charge_now_armed_at": (
                "ev_charge_now_armed_at",
                "EV Charge Now Armed At",
                {"device_class": "timestamp"},
            ),
            "charge_now_started_at": (
                "ev_charge_now_started_at",
                "EV Charge Now Started At",
                {"device_class": "timestamp"},
            ),
            "charge_now_expires_at": (
                "ev_charge_now_expires_at",
                "EV Charge Now Expires At",
                {"device_class": "timestamp"},
            ),
            "charge_now_remaining_s": (
                "ev_charge_now_remaining",
                "EV Charge Now Remaining",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "charge_now_return_mode": ("ev_charge_now_return_mode", "EV Charge Now Return Mode", {}),
            "resume_mode_after_unplug": ("ev_resume_mode_after_unplug", "EV Resume Mode After Unplug", {}),
            "last_session_id": ("ev_last_session", "EV Last Completed Session", {}),
            "last_session_started_at": (
                "ev_last_session_started",
                "EV Last Session Started",
                {"device_class": "timestamp"},
            ),
            "last_session_ended_at": (
                "ev_last_session_ended",
                "EV Last Session Ended",
                {"device_class": "timestamp"},
            ),
            "last_session_energy_kwh": (
                "ev_last_session_energy",
                "EV Last Session Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "last_session_pv_energy_kwh": (
                "ev_last_session_pv_energy",
                "EV Last Session PV Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "last_session_grid_energy_kwh": (
                "ev_last_session_grid_energy",
                "EV Last Session Grid Energy",
                {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
            ),
            "last_session_pv_share_pct": (
                "ev_last_session_pv_share",
                "EV Last Session PV Share",
                {"state_class": "measurement", "unit_of_measurement": "%"},
            ),
            "last_session_duration_s": (
                "ev_last_session_duration",
                "EV Last Session Duration",
                {"device_class": "duration", "unit_of_measurement": "s"},
            ),
            "last_session_mode": ("ev_last_session_mode", "EV Last Session Mode", {}),
            "last_session_stop_reason": ("ev_last_session_stop_reason", "EV Last Session Stop Reason", {}),
            "ev_energy_total_kwh": (
                "ev_energy_total",
                "EV Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "pv_to_ev_total_kwh": (
                "ev_pv_to_ev_energy_total",
                "EV PV Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "grid_to_ev_total_kwh": (
                "ev_grid_to_ev_energy_total",
                "EV Grid Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "unclassified_energy_total_kwh": (
                "ev_unclassified_energy_total",
                "EV Unclassified Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "grid_to_ev_l1_total_kwh": (
                "ev_grid_to_ev_energy_l1_total",
                "EV Grid L1 Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "grid_to_ev_l2_total_kwh": (
                "ev_grid_to_ev_energy_l2_total",
                "EV Grid L2 Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "grid_to_ev_l3_total_kwh": (
                "ev_grid_to_ev_energy_l3_total",
                "EV Grid L3 Energy Total",
                {"device_class": "energy", "state_class": "total_increasing", "unit_of_measurement": "kWh"},
            ),
            "auto_sessions_total": (
                "ev_auto_sessions_total",
                "EV Auto Sessions Total",
                {"state_class": "total_increasing"},
            ),
            "manual_sessions_total": (
                "ev_manual_sessions_total",
                "EV Manual Sessions Total",
                {"state_class": "total_increasing"},
            ),
            "controller_stops_total": (
                "ev_controller_stops_total",
                "EV Controller Stops Total",
                {"state_class": "total_increasing"},
            ),
            "controller_restarts_total": (
                "ev_controller_restarts_total",
                "EV Controller Restarts Total",
                {"state_class": "total_increasing"},
            ),
            "emma_interventions_total": (
                "ev_emma_interventions_total",
                "EV EMMA Interventions Total",
                {"state_class": "total_increasing"},
            ),
            "solar_windows_used_total": (
                "ev_solar_windows_used_total",
                "EV Solar Windows Used Total",
                {"state_class": "total_increasing"},
            ),
            "solar_windows_rejected_total": (
                "ev_solar_windows_rejected_total",
                "EV Solar Windows Rejected Total",
                {"state_class": "total_increasing"},
            ),
        }
        period_names = {"day": "Today", "month": "This Month", "year": "This Year"}
        for period, display_period in period_names.items():
            controller_entities.update(
                {
                    f"{period}_energy_kwh": (
                        f"ev_{period}_energy",
                        f"EV {display_period} Energy",
                        {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
                    ),
                    f"{period}_pv_energy_kwh": (
                        f"ev_{period}_pv_energy",
                        f"EV {display_period} PV Energy",
                        {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
                    ),
                    f"{period}_grid_energy_kwh": (
                        f"ev_{period}_grid_energy",
                        f"EV {display_period} Grid Energy",
                        {"device_class": "energy", "state_class": "total", "unit_of_measurement": "kWh"},
                    ),
                    f"{period}_pv_share_pct": (
                        f"ev_{period}_pv_share",
                        f"EV {display_period} PV Share",
                        {"state_class": "measurement", "unit_of_measurement": "%"},
                    ),
                    f"{period}_session_count": (
                        f"ev_{period}_sessions",
                        f"EV {display_period} Sessions",
                        {"state_class": "measurement"},
                    ),
                }
            )
        for key, (object_id, name, metadata) in controller_entities.items():
            payload = {
                "name": name,
                "unique_id": object_id,
                "default_entity_id": f"sensor.{object_id}",
                "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
                "value_template": f"{{{{ value_json.{key} }}}}",
                "availability": availability,
                "entity_category": "diagnostic",
                **metadata,
            }
            if metadata.get("device_class") in {"power", "energy"} and "state_class" not in metadata:
                payload["state_class"] = "measurement"
            discover("sensor", object_id, payload)
        classes = {"W": "power", "s": "duration", "min": "duration", "kWh": "energy"}
        for key, spec in RUNTIME_POLICY_SPECS.items():
            object_id = f"ev_policy_{key}"
            component = "switch" if spec.value_type is bool else "number"
            payload = {
                "name": f"EV {spec.name}",
                "unique_id": object_id,
                "default_entity_id": f"{component}.{object_id}",
                "command_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/policy/{key}",
                "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
                "availability": availability,
                "entity_category": "config",
            }
            if component == "switch":
                payload.update(
                    value_template=f"{{{{ 'ON' if value_json.policy_effective.{key} else 'OFF' }}}}",
                    payload_on="ON",
                    payload_off="OFF",
                )
            else:
                payload.update(
                    value_template=f"{{{{ value_json.policy_effective.{key} }}}}",
                    min=spec.minimum,
                    max=spec.maximum,
                    step=spec.step,
                    mode="box",
                )
                if spec.unit is not None:
                    payload["unit_of_measurement"] = spec.unit
                if spec.unit in classes:
                    payload["device_class"] = classes[spec.unit]
            discover(component, object_id, payload)
        policy_status = {
            "name": "EV Runtime Policy Overrides",
            "unique_id": "ev_policy_overrides",
            "default_entity_id": "sensor.ev_policy_overrides",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            "value_template": "{{ value_json.policy_override_count }}",
            "json_attributes_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            "json_attributes_template": (
                "{{ {'deploy': value_json.policy_deploy, "
                "'effective': value_json.policy_effective, "
                "'overrides': value_json.policy_overrides, "
                "'sources': value_json.policy_sources, "
                "'revision': value_json.policy_revision, "
                "'last_error': value_json.policy_last_error} | tojson }}"
            ),
            "availability": availability,
            "entity_category": "diagnostic",
            "icon": "mdi:tune-variant",
        }
        discover("sensor", "ev_policy_overrides", policy_status)
        mode_payload = {
            "name": "EV Charge Mode",
            "unique_id": "ev_charge_mode",
            "default_entity_id": "select.ev_charge_mode",
            "command_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/mode",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            "value_template": "{{ value_json.mode }}",
            "options": [mode.value for mode in ControllerMode],
            "availability": availability,
            "icon": "mdi:ev-station",
        }
        discover("select", "ev_charge_mode", mode_payload)
        charge_now_power_payload = {
            "name": "EV Charge Now Power",
            "unique_id": "ev_charge_now_power",
            "default_entity_id": "number.ev_charge_now_power",
            "command_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_power_w",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            "value_template": "{{ value_json.charge_now_power_w }}",
            "min": charging_controller.config.charge_now_min_w,
            "max": SMART_CHARGING_MAX_W,
            "step": SMART_CHARGING_STEP_W,
            "mode": "slider",
            "device_class": "power",
            "unit_of_measurement": "W",
            "availability": availability,
        }
        discover("number", "ev_charge_now_power", charge_now_power_payload)
        duration_payload = {
            "name": "EV Charge Now Duration",
            "unique_id": "ev_charge_now_duration",
            "default_entity_id": "select.ev_charge_now_duration",
            "command_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/charge_now_duration",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            "value_template": "{{ value_json.charge_now_duration }}",
            "options": list(CHARGE_NOW_DURATIONS),
            "availability": availability,
        }
        discover("select", "ev_charge_now_duration", duration_payload)
        for object_id, name, command in (
            ("ev_charge_now_start", "EV Charge Now Start", "charge_now_start"),
            ("ev_charge_now_max", "EV Charge Now Max Preset", "charge_now_max"),
            (
                "ev_return_to_automatic",
                "EV Return to Automatic",
                "return_to_automatic",
            ),
            ("ev_charge_stop", "EV Charge Stop", "stop"),
            ("ev_policy_reset_all", "EV Policy Reset All", "policy/reset_all"),
        ):
            payload = {
                "name": name,
                "unique_id": object_id,
                "default_entity_id": f"button.{object_id}",
                "command_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/command/{command}",
                "payload_press": "PRESS",
                "availability": availability,
            }
            if object_id == "ev_policy_reset_all":
                payload["entity_category"] = "config"
            discover("button", object_id, payload)
        for key, object_id, name in (
            ("emma_limiting", "ev_emma_limiting", "EV EMMA Limiting"),
            ("ocpp_connected", "ev_ocpp_connected", "EV OCPP Connected"),
            ("three_phase_ok", "ev_three_phase", "EV Three Phase"),
            ("telemetry_stale", "ev_telemetry_stale", "EV Telemetry Stale"),
            ("cloud_drop_active", "ev_cloud_drop", "EV Cloud Drop"),
            ("forecast_enabled", "ev_forecast_enabled", "EV Forecast Enabled"),
            ("forecast_available", "ev_forecast_available", "EV Forecast Available"),
            ("forecast_active", "ev_forecast_active", "EV Forecast Active"),
            ("forecast_stale", "ev_forecast_stale", "EV Forecast Stale"),
            (
                "learned_solar_window_active",
                "ev_solar_window_active",
                "EV Solar Window Active",
            ),
            (
                "capacity_solar_window_active",
                "ev_capacity_solar_window_active",
                "EV Capacity Solar Window Active",
            ),
            (
                "restart_inhibited_until_unplug",
                "ev_restart_inhibited_until_unplug",
                "EV Restart Inhibited Until Unplug",
            ),
            ("charge_now_armed", "ev_charge_now_armed", "EV Charge Now Armed"),
            ("charge_now_active", "ev_charge_now_active", "EV Charge Now Active"),
            (
                "charge_now_override_active",
                "ev_charge_now_override_active",
                "EV Charge Now Override Active",
            ),
        ):
            payload = {
                "name": name,
                "unique_id": object_id,
                "default_entity_id": f"binary_sensor.{object_id}",
                "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
                "value_template": f"{{{{ 'ON' if value_json.{key} else 'OFF' }}}}",
                "payload_on": "ON",
                "payload_off": "OFF",
                "availability": availability,
                "entity_category": "diagnostic",
            }
            discover("binary_sensor", object_id, payload)
        # Clear retained discovery for removed controls and policy tiers.
        # Without these tombstones Home Assistant keeps obsolete entities.
        for component, object_id in (
            ("number", "ev_solar_boost_power"),
            ("button", "ev_solar_boost_start"),
            ("button", "ev_solar_boost_cancel"),
            ("binary_sensor", "ev_solar_boost_active"),
            ("sensor", "ev_solar_boost_power_state"),
            ("sensor", "ev_solar_boost_transaction"),
            ("sensor", "ev_solar_boost_started"),
            ("sensor", "ev_solar_boost_error"),
            ("button", "ev_return_to_solar"),
            ("sensor", "ev_effective_preferred_grid_assist"),
            ("sensor", "ev_effective_normal_grid_assist"),
            ("number", "ev_policy_preferred_grid_assist_w"),
            ("number", "ev_policy_normal_grid_assist_w"),
            ("number", "ev_policy_absolute_grid_assist_w"),
            ("number", "ev_policy_minimum_pv_capture_w"),
            ("number", "ev_policy_seasonal_preferred_grid_assist_max_w"),
            ("number", "ev_policy_seasonal_normal_grid_assist_max_w"),
            ("number", "ev_policy_seasonal_low_envelope_w"),
            ("number", "ev_policy_seasonal_high_envelope_w"),
        ):
            discover(component, object_id)
        session_history_payload = {
            "name": "EV Session History",
            "unique_id": "ev_session_history",
            "default_entity_id": "sensor.ev_session_history",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/sessions",
            "value_template": "{{ value_json | length }}",
            "json_attributes_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/sessions",
            "json_attributes_template": "{{ {'sessions': value_json} | tojson }}",
            "availability": availability,
            "entity_category": "diagnostic",
            "icon": "mdi:history",
        }
        discover("sensor", "ev_session_history", session_history_payload)
        session_event_payload = {
            "name": "EV Charging Session",
            "unique_id": "ev_charging_session",
            "default_entity_id": "event.ev_charging_session",
            "state_topic": f"{MQTT_CONTROLLER_TOPIC_PREFIX}/session_event",
            "event_types": ["completed"],
            "availability": availability,
            "icon": "mdi:car-clock",
        }
        discover("event", "ev_charging_session", session_event_payload)
        if main_event_loop is not None:
            main_event_loop.call_soon_threadsafe(self.publish_controller_state)

    def publish_state(self) -> None:
        if not self.enabled or not self.connected:
            return
        with state_lock:
            state = {key: value for key, value in charger_state.items() if not key.startswith("meter_start")}
        self.client.publish(
            f"{MQTT_TOPIC_PREFIX}/state",
            compact_json(state),
            qos=1,
            retain=True,
        )
        self.client.publish(
            f"{MQTT_TOPIC_PREFIX}/availability",
            "online",
            qos=1,
            retain=True,
        )
        active_transaction_id = state.get("active_transaction_id")
        session_online = (
            bool(state.get("connected"))
            and bool(state.get("transaction_active"))
            and valid_transaction_id(active_transaction_id)
        )
        self.client.publish(
            f"{MQTT_TOPIC_PREFIX}/session_availability",
            "online" if session_online else "offline",
            qos=1,
            retain=True,
        )

    def publish_controller_state(self) -> None:
        if not self.enabled or not self.connected:
            return
        sessions = [public_session_record(session) for session in controller_store.recent_sessions()]
        self.client.publish(
            f"{MQTT_CONTROLLER_TOPIC_PREFIX}/state",
            compact_json(controller_public_state(datetime.now(UTC))),
            qos=1,
            retain=True,
        )
        self.client.publish(
            f"{MQTT_CONTROLLER_TOPIC_PREFIX}/sessions",
            compact_json(sessions),
            qos=1,
            retain=True,
        )

    def publish_session_event(self, session: dict[str, Any]) -> None:
        if not self.enabled or not self.connected:
            return
        self.client.publish(
            f"{MQTT_CONTROLLER_TOPIC_PREFIX}/session_event",
            compact_json({"event_type": "completed", **public_session_record(session)}),
            qos=1,
            retain=False,
        )

    def publish_controller_event(self, event: dict[str, Any]) -> None:
        if not self.enabled or not self.connected:
            return
        self.client.publish(
            f"{MQTT_CONTROLLER_TOPIC_PREFIX}/event",
            compact_json(event),
            qos=1,
            retain=False,
        )


def controller_public_state(now: datetime) -> dict[str, Any]:
    state = charging_controller.snapshot(now)
    with state_lock:
        active_ocpp_limit_w = charger_state.get("charging_limit_w")
        pending_ocpp_limit_w = charger_state.get("pending_charging_limit_w")
    # Preserve the original entity as a compatibility alias while exposing
    # unambiguous names for new dashboard consumers.
    state["requested_power_w"] = active_ocpp_limit_w
    state["active_ocpp_limit_w"] = active_ocpp_limit_w
    state["pending_ocpp_limit_w"] = pending_ocpp_limit_w
    state["charge_now_duration"] = next(
        (
            name
            for name, seconds in CHARGE_NOW_DURATIONS.items()
            if seconds == charging_controller.charge_now_duration_s
        ),
        "Until stopped",
    )
    counters = controller_store.counters()
    attributed_total = (
        counters["pv_to_ev_total_wh"]
        + counters["grid_to_ev_total_wh"]
        + counters["unclassified_energy_total_wh"]
    )
    state["statistics_integrity"] = (
        "ok" if abs(counters["ev_energy_total_wh"] - attributed_total) <= 1 else "warning"
    )
    for key, value in counters.items():
        if key.endswith("_wh"):
            state[key.removesuffix("_wh") + "_kwh"] = round(value / 1000, 3)
        else:
            state[key] = round(value)
    state.update(controller_store.session_snapshot())
    state.update(controller_store.period_aggregates(now))
    last = controller_store.last_completed_session() or {}
    state["last_session_id"] = last.get("session_id")
    for key in (
        "started_at",
        "ended_at",
        "energy_kwh",
        "pv_energy_kwh",
        "grid_energy_kwh",
        "pv_share_pct",
        "duration_s",
        "mode",
        "stop_reason",
    ):
        state[f"last_session_{key}"] = last.get(key)
    with state_lock:
        charger = dict(charger_state)
    state.update(
        actual_ev_power_w=round((numeric_value(charger.get("charging_power_kw")) or 0) * 1000),
        active_phases=int(charger.get("phase_count") or 0),
        ocpp_connected=bool(charger.get("connected")),
    )
    telemetry = charging_controller.telemetry
    if telemetry is not None:
        state.update(
            grid_l1_w=round(telemetry.grid_l1_w),
            grid_l2_w=round(telemetry.grid_l2_w),
            grid_l3_w=round(telemetry.grid_l3_w),
            pv_power_w=(round(telemetry.pv_power_w) if telemetry.pv_power_w is not None else None),
        )
    return state


def queue_controller_mode(mode: ControllerMode) -> None:
    loop = main_event_loop
    if loop is not None:
        loop.call_soon_threadsafe(apply_controller_mode, mode)


def apply_controller_mode(mode: ControllerMode) -> None:
    now = datetime.now(UTC)
    charging_controller.set_mode(mode, now)
    LOG.info("Charging controller mode=%s", mode.value)
    mqtt_publisher.publish_controller_event(
        {
            "timestamp": utc_now(),
            "event": "base_mode_changed",
            "mode": mode.value,
        }
    )
    controller_store.save_runtime(charging_controller.export_runtime())
    mqtt_publisher.publish_controller_state()
    schedule_controller_evaluation()


def queue_controller_telemetry(telemetry: SiteTelemetry) -> None:
    loop = main_event_loop
    if loop is not None:
        loop.call_soon_threadsafe(apply_controller_telemetry, telemetry)


def apply_controller_telemetry(telemetry: SiteTelemetry) -> None:
    if not charging_controller.update_telemetry(telemetry):
        return
    if telemetry.pv_power_w is not None:
        controller_store.record_solar_sample(SolarSample(telemetry.observed_at, telemetry.pv_power_w))
        envelope, days = controller_store.solar_envelope()
        charging_controller.set_solar_envelope(envelope, days)
        seasonal_curve, seasonal_days = controller_store.seasonal_operating_curve(
            charging_controller.config.seasonal_operating_window_days,
            charging_controller.config.seasonal_operating_percentile_pct,
            charging_controller.config.seasonal_operating_min_days,
        )
        charging_controller.set_seasonal_operating_curve(seasonal_curve, seasonal_days)
    for event in charging_controller.drain_solar_events():
        controller_store.record_cloud_event(event)
        payload = {
            "timestamp": event.timestamp.astimezone(UTC).isoformat(),
            "event": event.kind,
            "started_at": event.started_at.astimezone(UTC).isoformat(),
            "reference_power_w": event.reference_power_w,
            "minimum_power_w": event.minimum_power_w,
            "duration_s": event.duration_s,
            "recovered": event.recovered,
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
    mqtt_publisher.publish_controller_state()


def queue_controller_forecast(forecast: ForecastTelemetry) -> None:
    loop = main_event_loop
    if loop is not None:
        loop.call_soon_threadsafe(apply_controller_forecast, forecast)


def apply_controller_forecast(forecast: ForecastTelemetry) -> None:
    if not charging_controller.update_forecast(forecast):
        return
    state = charging_controller.snapshot(datetime.now(UTC))
    payload = {
        "timestamp": utc_now(),
        "event": "forecast_updated",
        "provider": state.get("forecast_provider"),
        "quality_pct": state.get("forecast_quality_pct"),
        "condition": state.get("forecast_condition"),
        "confidence_adjustment": state.get("forecast_confidence_adjustment"),
        "grace_adjustment_s": state.get("forecast_grace_adjustment_s"),
    }
    mqtt_publisher.publish_controller_event(payload)
    asyncio.create_task(persist(payload))
    mqtt_publisher.publish_controller_state()


def queue_forecast_error(error: str) -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        charging_controller.invalidate_forecast(error, datetime.now(UTC))
        payload = {
            "timestamp": utc_now(),
            "event": "forecast_invalid",
            "error": error,
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        mqtt_publisher.publish_controller_state()

    loop.call_soon_threadsafe(apply)


def queue_runtime_policy(
    set_values: dict[str, Any],
    reset_keys: list[str],
    reset_all: bool,
) -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        try:
            state = charging_controller.apply_runtime_policy(
                set_values=set_values,
                reset_keys=reset_keys,
                reset_all=reset_all,
                now=datetime.now(UTC),
            )
        except ValueError as exc:
            apply_runtime_policy_error(str(exc))
            return
        controller_store.save_policy_overrides(charging_controller.runtime_policy_overrides)
        seasonal_curve, seasonal_days = controller_store.seasonal_operating_curve(
            charging_controller.config.seasonal_operating_window_days,
            charging_controller.config.seasonal_operating_percentile_pct,
            charging_controller.config.seasonal_operating_min_days,
        )
        charging_controller.set_seasonal_operating_curve(seasonal_curve, seasonal_days)
        payload = {
            "timestamp": utc_now(),
            "event": ("config_reset" if reset_all or reset_keys else "config_updated"),
            "set": set_values,
            "reset": reset_keys,
            "reset_all": reset_all,
            "override_count": state["policy_override_count"],
            "revision": state["policy_revision"],
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        mqtt_publisher.publish_controller_state()

    loop.call_soon_threadsafe(apply)


def apply_runtime_policy_error(error: str) -> None:
    charging_controller.reject_runtime_policy(error)
    payload = {
        "timestamp": utc_now(),
        "event": "config_rejected",
        "error": error,
    }
    mqtt_publisher.publish_controller_event(payload)
    asyncio.create_task(persist(payload))
    mqtt_publisher.publish_controller_state()


def queue_runtime_policy_error(error: str) -> None:
    loop = main_event_loop
    if loop is not None:
        loop.call_soon_threadsafe(apply_runtime_policy_error, error)


CHARGE_NOW_DURATIONS = frozendict(
    {
        "Until stopped": None,
        "30 minutes": 30 * 60,
        "1 hour": 60 * 60,
        "2 hours": 2 * 60 * 60,
    }
)


def queue_charge_now_power(power_w: int) -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        try:
            charging_controller.set_charge_now_power(power_w)
        except ValueError as exc:
            LOG.warning("Rejected Charge Now power: %s", exc)
            return
        controller_store.save_runtime(charging_controller.export_runtime())
        payload = {
            "timestamp": utc_now(),
            "event": "charge_now_power_changed",
            "power_w": charging_controller.charge_now_power_w,
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        mqtt_publisher.publish_controller_state()
        if charging_controller.charge_now_started_at is not None:
            schedule_controller_evaluation()

    loop.call_soon_threadsafe(apply)


def queue_charge_now_duration(duration_name: str) -> None:
    if duration_name not in CHARGE_NOW_DURATIONS:
        LOG.warning("Rejected Charge Now duration=%r", duration_name)
        return
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        expired = charging_controller.set_charge_now_duration(
            CHARGE_NOW_DURATIONS[duration_name], datetime.now(UTC)
        )
        controller_store.save_runtime(charging_controller.export_runtime())
        mqtt_publisher.publish_controller_state()
        if expired:
            schedule_controller_evaluation()

    loop.call_soon_threadsafe(apply)


def queue_charge_now_max() -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        charging_controller.set_charge_now_power(SMART_CHARGING_MAX_W)
        controller_store.save_runtime(charging_controller.export_runtime())
        payload = {
            "timestamp": utc_now(),
            "event": "charge_now_power_changed",
            "power_w": charging_controller.charge_now_power_w,
            "source": "max_preset",
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        mqtt_publisher.publish_controller_state()
        if charging_controller.charge_now_started_at is not None:
            schedule_controller_evaluation()

    loop.call_soon_threadsafe(apply)


def queue_charge_now_start() -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        if not charging_controller.arm_charge_now(datetime.now(UTC)):
            LOG.debug("Charge Now start ignored: an override is already active or armed")
            mqtt_publisher.publish_controller_state()
            return
        payload = {
            "timestamp": utc_now(),
            "event": "charge_now_armed",
            "return_mode": charging_controller.mode.value,
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        controller_store.save_runtime(charging_controller.export_runtime())
        mqtt_publisher.publish_controller_state()
        schedule_controller_evaluation()

    loop.call_soon_threadsafe(apply)


def queue_return_to_automatic() -> None:
    loop = main_event_loop
    if loop is None:
        return

    def apply() -> None:
        if not charging_controller.charge_now_override_active:
            LOG.debug("Return to Automatic ignored: Charge Now is not active or armed")
            return
        was_active = charging_controller.charge_now_started_at is not None
        was_armed = not was_active
        transaction_id = charging_controller.last_transaction_id
        return_mode = charging_controller.return_to_automatic(datetime.now(UTC))
        controller_store.save_runtime(charging_controller.export_runtime())
        payload = {
            "timestamp": utc_now(),
            "event": ("charge_now_returned_to_automatic" if was_active else "charge_now_cancelled"),
            "transaction_id": transaction_id,
            "was_armed": was_armed,
            "return_mode": return_mode.value,
        }
        mqtt_publisher.publish_controller_event(payload)
        asyncio.create_task(persist(payload))
        mqtt_publisher.publish_controller_state()
        schedule_controller_evaluation()

    loop.call_soon_threadsafe(apply)


def queue_manual_stop() -> None:
    loop = main_event_loop
    if loop is None:
        return

    def schedule() -> None:
        charging_controller.note_manual_stop(datetime.now(UTC))
        controller_store.save_runtime(charging_controller.export_runtime())
        mqtt_publisher.publish_controller_state()
        asyncio.create_task(manual_remote_stop())

    loop.call_soon_threadsafe(schedule)


async def manual_remote_stop() -> None:
    websocket = active_websocket
    charge_point_id = active_charge_point_id
    if websocket is None or charge_point_id is None:
        update_charger_state(
            remote_stop_status="Failed",
            remote_stop_error="Charger is not connected",
        )
        return
    await send_remote_stop(websocket, charge_point_id, "mqtt_manual_stop")


def queue_set_charging_limit(limit_w: int, reason: str) -> None:
    if (
        charging_controller.mode != ControllerMode.OFF
        or charging_controller.charge_now_override_active
        or charging_controller.charge_now_stop_on_return
    ):
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error=("Manual limit requires Off base mode without a Charge Now override"),
        )
        return
    if not SMART_CHARGING_MIN_W <= limit_w <= SMART_CHARGING_MAX_W:
        LOG.warning("Charging limit outside configured range limit_w=%s", limit_w)
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error=(
                f"Limit must be between {SMART_CHARGING_MIN_W} and {SMART_CHARGING_MAX_W} W"
            ),
        )
        return
    if (limit_w - SMART_CHARGING_MIN_W) % SMART_CHARGING_STEP_W != 0:
        LOG.warning("Charging limit does not match configured step limit_w=%s", limit_w)
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error=(
                f"Limit must use {SMART_CHARGING_STEP_W} W steps starting at {SMART_CHARGING_MIN_W} W"
            ),
        )
        return
    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
        active_transaction_id = charger_state.get("active_transaction_id")
    if not transaction_active or not valid_transaction_id(active_transaction_id):
        LOG.info("Cannot set charging limit: no active transaction")
        update_charger_state(
            charging_limit_status="No active transaction",
            charging_limit_error=None,
        )
        return
    loop = main_event_loop
    websocket = active_websocket
    charge_point_id = active_charge_point_id
    if loop is None or websocket is None or charge_point_id is None:
        LOG.warning("Cannot set charging limit: charger is not connected")
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error="Charger is not connected",
        )
        return

    def schedule() -> None:
        asyncio.create_task(send_set_charging_limit(websocket, charge_point_id, limit_w, reason))

    loop.call_soon_threadsafe(schedule)


def queue_clear_charging_limit(reason: str) -> None:
    if (
        charging_controller.mode != ControllerMode.OFF
        or charging_controller.charge_now_override_active
        or charging_controller.charge_now_stop_on_return
    ):
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error=(
                "Manual profile clearing requires Off base mode without a Charge Now override"
            ),
        )
        return
    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
        active_transaction_id = charger_state.get("active_transaction_id")
    if not transaction_active or not valid_transaction_id(active_transaction_id):
        LOG.info("Cannot clear charging limit: no active transaction")
        update_charger_state(
            charging_limit_status="No active transaction",
            charging_limit_error=None,
        )
        return
    loop = main_event_loop
    websocket = active_websocket
    charge_point_id = active_charge_point_id
    if loop is None or websocket is None or charge_point_id is None:
        LOG.warning("Cannot clear charging limit: charger is not connected")
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error="Charger is not connected",
        )
        return

    def schedule() -> None:
        asyncio.create_task(send_clear_charging_limit(websocket, charge_point_id, reason))

    loop.call_soon_threadsafe(schedule)


def cancel_confirmation_task(task: asyncio.Task[None] | None) -> None:
    if task is not None and not task.done():
        task.cancel()


async def remote_start_confirmation_timeout(request_timestamp: str) -> None:
    try:
        await asyncio.sleep(REMOTE_START_CONFIRM_TIMEOUT_S)
    except asyncio.CancelledError:
        return
    with state_lock:
        still_current = charger_state.get("last_remote_start") == request_timestamp and charger_state.get(
            "remote_start_status"
        ) in {"Requested", "Waiting for response", "Waiting for charging"}
    if still_current:
        LOG.warning("Remote start timed out waiting for charging confirmation")
        pending_remote_starts.clear()
        update_charger_state(
            remote_start_status="Failed",
            remote_start_error=(
                f"Charging was not confirmed within {REMOTE_START_CONFIRM_TIMEOUT_S} seconds"
            ),
        )


async def remote_stop_confirmation_timeout(transaction_id_to_stop: int) -> None:
    try:
        await asyncio.sleep(REMOTE_STOP_CONFIRM_TIMEOUT_S)
    except asyncio.CancelledError:
        return
    with state_lock:
        still_active = charger_state.get(
            "active_transaction_id"
        ) == transaction_id_to_stop and charger_state.get("transaction_active")
    if still_active:
        LOG.warning("Remote stop timed out transaction_id=%s", transaction_id_to_stop)
        pending_remote_stops.clear()
        update_charger_state(
            remote_stop_status="Failed",
            remote_stop_error=(
                f"Transaction {transaction_id_to_stop} did not stop within "
                f"{REMOTE_STOP_CONFIRM_TIMEOUT_S} seconds"
            ),
        )


async def smart_charging_call_timeout(request_id: str, action_name: str) -> None:
    try:
        await asyncio.sleep(REMOTE_STOP_CONFIRM_TIMEOUT_S)
    except asyncio.CancelledError:
        return
    pending = pending_smart_charging_calls.pop(request_id, None)
    if pending is None:
        return
    operation, requested_limit_w, _transaction_id = pending
    LOG.warning("Smart charging command timed out action=%s", action_name)
    updates: dict[str, Any] = {
        "charging_limit_status": "Failed",
        "charging_limit_error": (
            f"{action_name} did not respond within {REMOTE_STOP_CONFIRM_TIMEOUT_S} seconds"
        ),
    }
    with state_lock:
        pending_limit_w = charger_state.get("pending_charging_limit_w")
    if operation == "set" and pending_limit_w == requested_limit_w:
        updates["pending_charging_limit_w"] = None
    update_charger_state(**updates)


def confirm_remote_start(source: str) -> None:
    global remote_start_confirmation_task

    with state_lock:
        waiting = charger_state.get("remote_start_status") in {
            "Requested",
            "Waiting for response",
            "Waiting for charging",
        }
    if not waiting:
        return
    LOG.info("Remote start confirmed source=%s", source)
    cancel_confirmation_task(remote_start_confirmation_task)
    remote_start_confirmation_task = None
    update_charger_state(
        remote_start_status="Charging confirmed",
        remote_start_error=None,
    )


def confirm_remote_stop(transaction_id_stopped: int | None, source: str) -> None:
    global remote_stop_confirmation_task

    pending_ids = set(pending_remote_stops.values())
    with state_lock:
        waiting = charger_state.get("remote_stop_status") in {
            "Requested",
            "Accepted - waiting for stop",
        }
    if not waiting or (
        transaction_id_stopped is not None and pending_ids and transaction_id_stopped not in pending_ids
    ):
        return
    LOG.info(
        "Remote stop confirmed transaction_id=%s source=%s",
        transaction_id_stopped,
        source,
    )
    pending_remote_stops.clear()
    cancel_confirmation_task(remote_stop_confirmation_task)
    remote_stop_confirmation_task = None
    update_charger_state(remote_stop_status="Stopped", remote_stop_error=None)


async def send_remote_start(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    reason: str,
    limit_w: int | None = None,
) -> None:
    global remote_start_confirmation_task

    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
    if transaction_active:
        LOG.info("Skipping remote start: transaction already active")
        update_charger_state(
            remote_start_status="Already active",
            remote_start_error=None,
        )
        return
    if pending_remote_starts:
        LOG.info("Skipping remote start: request already pending")
        update_charger_state(
            remote_start_status="Waiting for response",
            remote_start_error=None,
        )
        return

    if not ACCESS.accepts(REMOTE_START_ID_TAG):
        LOG.warning("Remote start blocked by tag policy")
        update_charger_state(
            remote_start_status="Failed",
            remote_start_error="Remote start tag is not authorized",
        )
        return

    request_timestamp = utc_now()
    request_id = ocpp_request_id("rstart")
    payload: dict[str, Any] = {
        "connectorId": 1,
        "idTag": REMOTE_START_ID_TAG,
    }
    if limit_w is not None:
        payload["chargingProfile"] = {
            "chargingProfileId": SMART_CHARGING_PROFILE_ID,
            "stackLevel": max(1, SMART_CHARGING_STACK_LEVEL),
            "chargingProfilePurpose": "TxProfile",
            "chargingProfileKind": "Relative",
            "chargingSchedule": {
                "chargingRateUnit": "W",
                "chargingSchedulePeriod": [{"startPeriod": 0, "limit": limit_w}],
            },
        }
    request = [
        2,
        request_id,
        "RemoteStartTransaction",
        payload,
    ]
    pending_remote_starts.add(request_id)
    LOG.info(
        "TX charge_point=%s action=RemoteStartTransaction reason=%s limit_w=%s",
        charge_point_id,
        reason,
        limit_w,
    )
    update_charger_state(
        last_remote_start=request_timestamp,
        remote_start_status="Requested",
        remote_start_error=None,
    )
    cancel_confirmation_task(remote_start_confirmation_task)
    remote_start_confirmation_task = asyncio.create_task(remote_start_confirmation_timeout(request_timestamp))
    await persist(
        {
            "timestamp": request_timestamp,
            "event": "ocpp_remote_start",
            "charge_point_id": charge_point_id,
            "reason": reason,
            "message": request,
        }
    )
    try:
        await websocket.send(compact_json(request))
    except ConnectionClosed:
        pending_remote_starts.discard(request_id)
        cancel_confirmation_task(remote_start_confirmation_task)
        remote_start_confirmation_task = None
        update_charger_state(
            remote_start_status="Failed",
            remote_start_error="Charger disconnected while sending request",
        )
        raise


async def send_remote_stop(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    reason: str,
) -> None:
    global remote_stop_confirmation_task

    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
        active_transaction_id = charger_state.get("active_transaction_id")
    if not transaction_active or not isinstance(active_transaction_id, int):
        LOG.info("Skipping remote stop: no active transaction ID")
        update_charger_state(
            remote_stop_status="No active transaction",
            remote_stop_error=None,
        )
        return
    if active_transaction_id in pending_remote_stops.values():
        LOG.info(
            "Skipping remote stop: request already pending transaction_id=%s",
            active_transaction_id,
        )
        update_charger_state(
            remote_stop_status="Accepted - waiting for stop",
            remote_stop_error=None,
        )
        return

    request_timestamp = utc_now()
    request_id = ocpp_request_id("rstop")
    request = [
        2,
        request_id,
        "RemoteStopTransaction",
        {"transactionId": active_transaction_id},
    ]
    pending_remote_stops[request_id] = active_transaction_id
    LOG.info(
        "TX charge_point=%s action=RemoteStopTransaction reason=%s transaction_id=%s",
        charge_point_id,
        reason,
        active_transaction_id,
    )
    update_charger_state(
        last_remote_stop=request_timestamp,
        remote_stop_status="Requested",
        remote_stop_error=None,
    )
    cancel_confirmation_task(remote_stop_confirmation_task)
    remote_stop_confirmation_task = asyncio.create_task(
        remote_stop_confirmation_timeout(active_transaction_id)
    )
    await persist(
        {
            "timestamp": request_timestamp,
            "event": "ocpp_remote_stop",
            "charge_point_id": charge_point_id,
            "reason": reason,
            "message": request,
        }
    )
    try:
        await websocket.send(compact_json(request))
    except ConnectionClosed:
        pending_remote_stops.pop(request_id, None)
        cancel_confirmation_task(remote_stop_confirmation_task)
        remote_stop_confirmation_task = None
        update_charger_state(
            remote_stop_status="Failed",
            remote_stop_error="Charger disconnected while sending request",
        )
        raise


async def send_set_charging_limit(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    limit_w: int,
    reason: str,
) -> None:
    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
        active_transaction_id = charger_state.get("active_transaction_id")
        current_limit_w = charger_state.get("charging_limit_w")
        current_status = charger_state.get("charging_limit_status")

    if not transaction_active or not valid_transaction_id(active_transaction_id):
        LOG.info("Skipping charging limit: no active transaction")
        update_charger_state(
            charging_limit_status="No active transaction",
            charging_limit_error=None,
        )
        return

    if current_limit_w == limit_w and current_status == "Accepted":
        LOG.info(
            "Skipping charging limit: already set transaction_id=%s limit_w=%s",
            active_transaction_id,
            limit_w,
        )
        return
    if any(
        action == "set" and pending_limit_w == limit_w and pending_transaction_id == active_transaction_id
        for action, pending_limit_w, pending_transaction_id in pending_smart_charging_calls.values()
    ):
        LOG.info(
            "Skipping charging limit: identical request pending transaction_id=%s limit_w=%s",
            active_transaction_id,
            limit_w,
        )
        return
    if pending_smart_charging_calls:
        LOG.warning("Skipping charging limit: another profile request is pending")
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error="Another charging profile request is pending",
        )
        return

    request_timestamp = utc_now()
    request_id = ocpp_request_id("scp")
    request = [
        2,
        request_id,
        "SetChargingProfile",
        {
            "connectorId": 1,
            "csChargingProfiles": {
                "chargingProfileId": SMART_CHARGING_PROFILE_ID,
                "transactionId": active_transaction_id,
                "stackLevel": max(1, SMART_CHARGING_STACK_LEVEL),
                "chargingProfilePurpose": "TxProfile",
                "chargingProfileKind": "Relative",
                "chargingSchedule": {
                    "chargingRateUnit": "W",
                    "chargingSchedulePeriod": [
                        {
                            "startPeriod": 0,
                            "limit": limit_w,
                        }
                    ],
                },
            },
        },
    ]
    pending_smart_charging_calls[request_id] = (
        "set",
        limit_w,
        active_transaction_id,
    )
    asyncio.create_task(smart_charging_call_timeout(request_id, "SetChargingProfile"))
    LOG.info(
        "TX charge_point=%s action=SetChargingProfile reason=%s transaction_id=%s limit_w=%s profile_id=%s",
        charge_point_id,
        reason,
        active_transaction_id,
        limit_w,
        SMART_CHARGING_PROFILE_ID,
    )
    update_charger_state(
        last_charging_limit_request=request_timestamp,
        pending_charging_limit_w=limit_w,
        charging_limit_status="Requested",
        charging_limit_error=None,
    )
    await persist(
        {
            "timestamp": request_timestamp,
            "event": "ocpp_set_charging_profile",
            "charge_point_id": charge_point_id,
            "reason": reason,
            "transaction_id": active_transaction_id,
            "message": request,
        }
    )
    try:
        await websocket.send(compact_json(request))
    except ConnectionClosed:
        pending_smart_charging_calls.pop(request_id, None)
        update_charger_state(
            pending_charging_limit_w=None,
            charging_limit_status="Failed",
            charging_limit_error="Charger disconnected while sending request",
        )
        raise


async def send_clear_charging_limit(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    reason: str,
) -> None:
    with state_lock:
        transaction_active = bool(charger_state.get("transaction_active"))
        active_transaction_id = charger_state.get("active_transaction_id")

    if not transaction_active or not valid_transaction_id(active_transaction_id):
        LOG.info("Skipping clear charging limit: no active transaction")
        update_charger_state(
            charging_limit_status="No active transaction",
            charging_limit_error=None,
        )
        return

    if any(
        action == "clear" and pending_transaction_id == active_transaction_id
        for action, _pending_limit_w, pending_transaction_id in pending_smart_charging_calls.values()
    ):
        LOG.info(
            "Skipping clear charging limit: request already pending transaction_id=%s",
            active_transaction_id,
        )
        return
    if pending_smart_charging_calls:
        LOG.warning("Skipping clear charging limit: another profile request is pending")
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error="Another charging profile request is pending",
        )
        return

    request_timestamp = utc_now()
    request_id = ocpp_request_id("ccp")
    request = [
        2,
        request_id,
        "ClearChargingProfile",
        {
            "id": SMART_CHARGING_PROFILE_ID,
            "connectorId": 1,
            "chargingProfilePurpose": "TxProfile",
        },
    ]
    pending_smart_charging_calls[request_id] = (
        "clear",
        None,
        active_transaction_id,
    )
    asyncio.create_task(smart_charging_call_timeout(request_id, "ClearChargingProfile"))
    LOG.info(
        "TX charge_point=%s action=ClearChargingProfile reason=%s transaction_id=%s profile_id=%s",
        charge_point_id,
        reason,
        active_transaction_id,
        SMART_CHARGING_PROFILE_ID,
    )
    update_charger_state(
        last_charging_limit_request=request_timestamp,
        charging_limit_status="Clear requested",
        charging_limit_error=None,
    )
    await persist(
        {
            "timestamp": request_timestamp,
            "event": "ocpp_clear_charging_profile",
            "charge_point_id": charge_point_id,
            "reason": reason,
            "transaction_id": active_transaction_id,
            "message": request,
        }
    )
    try:
        await websocket.send(compact_json(request))
    except ConnectionClosed:
        pending_smart_charging_calls.pop(request_id, None)
        update_charger_state(
            charging_limit_status="Failed",
            charging_limit_error="Charger disconnected while sending request",
        )
        raise


async def send_read_only_query(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    label: str,
    action: str,
    payload: dict[str, Any],
) -> None:
    """Send one serialized read-only OCPP query."""
    request_id = ocpp_request_id(f"rd-{label.lower()}")
    pending_read_only_calls[request_id] = label
    request = [2, request_id, action, payload]
    LOG.info(
        "TX charge_point=%s action=%s mode=read_only",
        charge_point_id,
        action,
    )
    await persist(
        {
            "timestamp": utc_now(),
            "event": "ocpp_read_only_query",
            "charge_point_id": charge_point_id,
            "query": label,
            "message": request,
        }
    )
    await websocket.send(compact_json(request))


def update_charger_state(**updates: Any) -> None:
    with state_lock:
        charger_state.update(updates)
        # MQTT callbacks and asyncio must not race on the same temporary file.
        try:
            temporary = STATE_FILE.with_suffix(".tmp")
            temporary.write_text(
                json.dumps(charger_state, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            temporary.replace(STATE_FILE)
        except OSError as exc:
            LOG.error("Unable to persist charger state: %s", exc)
    mqtt_publisher.publish_state()


def meter_updates(payload: dict[str, Any], received_at: str) -> dict[str, Any]:
    updates: dict[str, Any] = {"last_seen": received_at}
    for meter_value in payload.get("meterValue", []):
        sample_timestamp = meter_value.get("timestamp") or received_at
        updates["last_meter_value"] = sample_timestamp
        for sample in meter_value.get("sampledValue", []):
            measurand = sample.get("measurand", "Energy.Active.Import.Register")
            phase = sample.get("phase")
            unit = sample.get("unit", "")
            value = sample.get("value")
            if measurand == "Power.Active.Import" and not phase:
                updates["charging_power_kw"] = normalized_measurement(value, unit, "kW")
            elif measurand == "Current.Import" and phase in {"L1", "L2", "L3"}:
                updates[f"current_{phase.lower()}_a"] = numeric_value(value)
            elif measurand == "Voltage" and phase in {"L1-N", "L2-N", "L3-N"}:
                updates[f"voltage_{phase[0:2].lower()}_v"] = numeric_value(value)
            elif measurand == "Energy.Active.Import.Register" and not phase:
                updates["total_energy_kwh"] = normalized_measurement(value, unit, "kWh")

        start = parse_timestamp(charger_state.get("session_start"))
        sample_time = parse_timestamp(sample_timestamp)
        if start and sample_time and sample_time >= start:
            updates["session_duration_s"] = int((sample_time - start).total_seconds())

    currents = [
        updates.get(key, charger_state.get(key)) for key in ("current_l1_a", "current_l2_a", "current_l3_a")
    ]
    updates["phase_count"] = sum(1 for current in currents if current is not None and current >= 1.0)
    total_energy = updates.get("total_energy_kwh")
    meter_start = charger_state.get("meter_start_kwh")
    if total_energy is not None and meter_start is not None:
        updates["session_energy_kwh"] = round(max(0.0, total_energy - meter_start), 3)
    return updates


def process_ocpp_state(action: str, payload: dict[str, Any], received_at: str, charge_point_id: str) -> None:
    with state_lock:
        previous_transaction_id = charger_state.get("active_transaction_id")
    if unrelated_transaction(action, payload, previous_transaction_id):
        # The caller still sends the normal OCPP reply for a delayed stop.
        LOG.warning("Ignoring unrelated transaction frame")
        return
    updates: dict[str, Any] = {
        "last_seen": received_at,
        "charge_point_id": charge_point_id,
    }
    if action == "BootNotification":
        updates.update(
            vendor=payload.get("chargePointVendor") or charger_state.get("vendor"),
            model=payload.get("chargePointModel") or charger_state.get("model"),
            serial_number=(
                payload.get("chargePointSerialNumber")
                or payload.get("chargeBoxSerialNumber")
                or charger_state.get("serial_number")
            ),
            firmware_version=(payload.get("firmwareVersion") or charger_state.get("firmware_version")),
        )
    elif action == "StatusNotification" and payload.get("connectorId", 1) != 0:
        status = payload.get("status", "Unknown")
        updates.update(
            status=status,
            charging=status == "Charging",
            error_code=payload.get("errorCode") or "NoError",
        )
        if status == "Available":
            updates["transaction_active"] = False
            updates["active_transaction_id"] = None
            updates["charging_limit_w"] = None
            updates["pending_charging_limit_w"] = None
            updates["charging_limit_status"] = "No active transaction"
            updates["charging_limit_error"] = None
        if status in {"Available", "Unavailable", "Faulted"}:
            updates.update(
                phase_count=0,
                charging_power_kw=0.0,
                current_l1_a=0.0,
                current_l2_a=0.0,
                current_l3_a=0.0,
            )
    elif action == "StartTransaction":
        meter_start = numeric_value(payload.get("meterStart"))
        updates.update(
            transaction_active=True,
            charging_limit_w=None,
            pending_charging_limit_w=None,
            charging_limit_status="Session started",
            charging_limit_error=None,
            session_start=payload.get("timestamp") or received_at,
            session_duration_s=0,
            session_energy_kwh=0.0,
            meter_start_kwh=(meter_start / 1000 if meter_start is not None else None),
            total_energy_kwh=(meter_start / 1000 if meter_start is not None else None),
            last_meter_value=payload.get("timestamp") or received_at,
            last_stop_reason=None,
        )
    elif action == "MeterValues":
        updates.update(meter_updates(payload, received_at))
        observed_transaction_id = payload.get("transactionId")
        with state_lock:
            transaction_is_active = bool(charger_state.get("transaction_active"))
        if transaction_is_active and isinstance(observed_transaction_id, int):
            updates["active_transaction_id"] = observed_transaction_id
    elif action == "StopTransaction":
        stopped_transaction_id = payload.get("transactionId")
        meter_stop = numeric_value(payload.get("meterStop"))
        meter_start = charger_state.get("meter_start_kwh")
        if meter_stop is not None:
            updates["total_energy_kwh"] = meter_stop / 1000
            if meter_start is not None:
                updates["session_energy_kwh"] = round(max(0.0, meter_stop / 1000 - meter_start), 3)
        end_timestamp = next(
            (
                item.get("timestamp")
                for item in reversed(payload.get("transactionData", []))
                if any(sample.get("context") == "Transaction.End" for sample in item.get("sampledValue", []))
            ),
            received_at,
        )
        session_start = parse_timestamp(charger_state.get("session_start"))
        session_end = parse_timestamp(end_timestamp)
        if session_start and session_end and session_end >= session_start:
            updates["session_duration_s"] = int((session_end - session_start).total_seconds())
        updates.update(
            transaction_active=False,
            active_transaction_id=None,
            charging_limit_w=None,
            pending_charging_limit_w=None,
            charging_limit_status="No active transaction",
            charging_limit_error=None,
            charging=False,
            last_stop_reason=payload.get("reason") or "Unknown",
            phase_count=0,
            charging_power_kw=0.0,
            current_l1_a=0.0,
            current_l2_a=0.0,
            current_l3_a=0.0,
        )
    update_charger_state(**updates)
    if action == "StatusNotification" and payload.get("connectorId", 1) != 0:
        status = payload.get("status")
        if status == "Charging":
            confirm_remote_start("StatusNotification: Charging")
        elif status == "Available":
            confirm_remote_stop(
                previous_transaction_id if isinstance(previous_transaction_id, int) else None,
                "StatusNotification: Available",
            )
            # Available can be shorter than the periodic controller interval
            # when a cable is unplugged and immediately reconnected. Evaluate
            # synchronously while the edge is still observable so the
            # restart-inhibition latch is reliably released.
            schedule_controller_evaluation()
    elif action == "MeterValues":
        measured_power = updates.get("charging_power_kw")
        with state_lock:
            transaction_is_active = bool(charger_state.get("transaction_active"))
        if (
            transaction_is_active
            and isinstance(measured_power, (int, float))
            and measured_power >= REMOTE_START_CONFIRM_POWER_KW
        ):
            confirm_remote_start("MeterValues: measured power")
    elif action == "StopTransaction":
        confirm_remote_stop(
            stopped_transaction_id if isinstance(stopped_transaction_id, int) else None,
            "StopTransaction",
        )
    if action == "BootNotification":
        mqtt_publisher.publish_discovery()


async def persist(event: dict[str, Any]) -> None:
    async with write_lock:
        journal.append(event)
        if event["event"] not in ("ocpp_message", "authorization_denied", "connected"):
            return
        temporary = LATEST_FILE.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(latest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        temporary.replace(LATEST_FILE)


def next_transaction_id() -> int:
    global transaction_id

    # Be defensive even if the recovered value came from an older/corrupt
    # state. Wrapping is practically unreachable but keeps the invariant true.
    if not valid_transaction_id(transaction_id):
        transaction_id = MIN_TRANSACTION_ID

    assigned = transaction_id
    transaction_id += 1
    if transaction_id > MAX_TRANSACTION_ID:
        transaction_id = MIN_TRANSACTION_ID
    return assigned


def call_result(action: str, payload: dict[str, Any]) -> dict[str, Any]:
    if action == "BootNotification":
        return {"status": "Accepted", "currentTime": utc_now(), "interval": 60}
    if action == "Heartbeat":
        return {"currentTime": utc_now()}
    if action == "Authorize":
        return {"idTagInfo": {"status": "Accepted"}}
    if action == "StartTransaction":
        assigned = next_transaction_id()
        update_charger_state(active_transaction_id=assigned)
        return {"transactionId": assigned, "idTagInfo": {"status": "Accepted"}}
    if action == "StopTransaction":
        return {"idTagInfo": {"status": "Accepted"}}
    if action in {
        "StatusNotification",
        "MeterValues",
        "DiagnosticsStatusNotification",
        "FirmwareStatusNotification",
        "SecurityEventNotification",
    }:
        return {}
    if action == "DataTransfer":
        return {"status": "UnknownVendorId"}
    raise KeyError(action)


def websocket_is_open(websocket: websockets.WebSocketServerProtocol) -> bool:
    return not bool(getattr(websocket, "closed", False))


async def finalize_websocket_session(
    websocket: websockets.WebSocketServerProtocol,
    charge_point_id: str,
    peer_ip: str,
) -> bool:
    """Clear shared state only when the closing socket still owns it."""
    global active_charge_point_id, active_websocket
    global remote_start_confirmation_task, remote_stop_confirmation_task

    if active_websocket is not websocket:
        LOG.info(
            "Ignoring close from non-active OCPP session charge_point=%s ip=%s",
            charge_point_id,
            peer_ip,
        )
        await persist(
            {
                "timestamp": utc_now(),
                "event": "non_active_connection_closed",
                "charge_point_id": charge_point_id,
                "client_ip": peer_ip,
            }
        )
        return False

    active_websocket = None
    active_charge_point_id = None
    with state_lock:
        start_was_pending = charger_state.get("remote_start_status") in {
            "Requested",
            "Waiting for response",
            "Waiting for charging",
        }
        stop_was_pending = charger_state.get("remote_stop_status") in {
            "Requested",
            "Accepted - waiting for stop",
        }
        limit_was_pending = charger_state.get("charging_limit_status") in {
            "Requested",
            "Clear requested",
        }
    pending_remote_starts.clear()
    pending_remote_stops.clear()
    pending_smart_charging_calls.clear()
    pending_read_only_calls.clear()
    cancel_confirmation_task(remote_start_confirmation_task)
    cancel_confirmation_task(remote_stop_confirmation_task)
    remote_start_confirmation_task = None
    remote_stop_confirmation_task = None
    disconnect_updates: dict[str, Any] = {
        "connected": False,
        "charging": False,
        "charging_limit_w": None,
        "pending_charging_limit_w": None,
        "last_seen": utc_now(),
    }
    if start_was_pending:
        disconnect_updates.update(
            remote_start_status="Failed",
            remote_start_error="Charger disconnected before confirmation",
        )
    if stop_was_pending:
        disconnect_updates.update(
            remote_stop_status="Failed",
            remote_stop_error="Charger disconnected before confirmation",
        )
    if limit_was_pending:
        disconnect_updates.update(
            charging_limit_status="Failed",
            charging_limit_error="Charger disconnected before response",
        )
    update_charger_state(**disconnect_updates)
    await persist(
        {
            "timestamp": utc_now(),
            "event": "disconnected",
            "charge_point_id": charge_point_id,
            "client_ip": peer_ip,
        }
    )
    return True


async def handler(websocket: websockets.WebSocketServerProtocol) -> None:
    global active_charge_point_id, active_websocket
    global remote_start_confirmation_task, remote_stop_confirmation_task

    peer = websocket.remote_address
    peer_ip = peer[0] if peer else "unknown"
    charge_point_id = websocket.path.strip("/") or "unknown"
    configuration_queried = False
    configuration_query_id: str | None = None
    meter_values_trigger_id: str | None = None
    if websocket.subprotocol != "ocpp1.6":
        await websocket.close(code=1002, reason="OCPP 1.6 required")
        return
    if peer_ip != ALLOWED_CLIENT_IP:
        LOG.warning("Rejected client ip=%s path=%s", peer_ip, websocket.path)
        await websocket.close(code=1008, reason="Client IP is not allowed")
        return

    existing_websocket = active_websocket
    if (
        existing_websocket is not None
        and existing_websocket is not websocket
        and websocket_is_open(existing_websocket)
    ):
        LOG.warning(
            "Rejected duplicate OCPP session charge_point=%s ip=%s active_charge_point=%s",
            charge_point_id,
            peer_ip,
            active_charge_point_id,
        )
        await persist(
            {
                "timestamp": utc_now(),
                "event": "duplicate_connection_rejected",
                "charge_point_id": charge_point_id,
                "client_ip": peer_ip,
                "active_charge_point_id": active_charge_point_id,
            }
        )
        await websocket.close(
            code=1008,
            reason="Another OCPP session is already active",
        )
        return

    LOG.info(
        "Connected charge_point=%s ip=%s subprotocol=%s",
        charge_point_id,
        peer_ip,
        websocket.subprotocol,
    )
    active_websocket = websocket
    active_charge_point_id = charge_point_id
    update_charger_state(
        connected=True,
        charge_point_id=charge_point_id,
        last_seen=utc_now(),
    )
    await persist(
        {
            "timestamp": utc_now(),
            "event": "connected",
            "charge_point_id": charge_point_id,
            "client_ip": peer_ip,
            "subprotocol": websocket.subprotocol,
        }
    )

    try:
        async for raw in websocket:
            timestamp = utc_now()
            try:
                message = json.loads(raw)
            except json.JSONDecodeError, TypeError:
                LOG.warning("Invalid JSON charge_point=%s raw=%r", charge_point_id, raw)
                continue

            event = {
                "timestamp": timestamp,
                "event": "ocpp_message",
                "charge_point_id": charge_point_id,
                "client_ip": peer_ip,
                "message": message,
            }

            if not isinstance(message, list) or len(message) < 3:
                LOG.warning("Invalid OCPP frame charge_point=%s frame=%r", charge_point_id, message)
                await persist(event)
                continue

            message_type = message[0]
            if message_type != 2 or len(message) != 4:
                LOG.info("RX charge_point=%s type=%s", charge_point_id, message_type)
                await persist(event)

                if message_type == 3 and len(message) == 3 and message[1] == configuration_query_id:
                    configuration = message[2].get("configurationKey", [])
                    supported_profiles = next(
                        (
                            item.get("value", "")
                            for item in configuration
                            if item.get("key") == "SupportedFeatureProfiles"
                        ),
                        "",
                    )
                    sampled_data = next(
                        (
                            item.get("value", "")
                            for item in configuration
                            if item.get("key") == "MeterValuesSampledData"
                        ),
                        "",
                    )
                    sampled_data_set = {item.strip() for item in sampled_data.split(",") if item.strip()}
                    requested_sampled_data_set = set(METER_VALUES_SAMPLED_DATA.split(","))
                    if sampled_data_set != requested_sampled_data_set:
                        change_id = f"observer-meter-values-{int(datetime.now(UTC).timestamp())}"
                        change = [
                            2,
                            change_id,
                            "ChangeConfiguration",
                            {
                                "key": "MeterValuesSampledData",
                                "value": METER_VALUES_SAMPLED_DATA,
                            },
                        ]
                        LOG.info(
                            "TX charge_point=%s action=ChangeConfiguration "
                            "key=MeterValuesSampledData value=%s",
                            charge_point_id,
                            METER_VALUES_SAMPLED_DATA,
                        )
                        await persist(
                            {
                                "timestamp": utc_now(),
                                "event": "ocpp_telemetry_configuration_change",
                                "charge_point_id": charge_point_id,
                                "previous_value": sampled_data,
                                "message": change,
                            }
                        )
                        await websocket.send(compact_json(change))
                    if "Remote Trigger" in supported_profiles:
                        meter_values_trigger_id = (
                            f"observer-meter-trigger-{int(datetime.now(UTC).timestamp())}"
                        )
                        trigger = [
                            2,
                            meter_values_trigger_id,
                            "TriggerMessage",
                            {"requestedMessage": "MeterValues", "connectorId": 1},
                        ]
                        LOG.info(
                            "TX charge_point=%s action=TriggerMessage "
                            "requested_message=MeterValues connector_id=1",
                            charge_point_id,
                        )
                        await persist(
                            {
                                "timestamp": utc_now(),
                                "event": "ocpp_read_only_trigger",
                                "charge_point_id": charge_point_id,
                                "message": trigger,
                            }
                        )
                        await websocket.send(compact_json(trigger))
                    else:
                        await send_read_only_query(
                            websocket,
                            charge_point_id,
                            "GetConfigurationAuthorization",
                            "GetConfiguration",
                            {"key": READ_ONLY_DIAGNOSTIC_CONFIGURATION_KEYS},
                        )
                elif message_type == 3 and len(message) == 3 and message[1] == meter_values_trigger_id:
                    LOG.info(
                        "RX charge_point=%s action=TriggerMessage result=%s",
                        charge_point_id,
                        compact_json(message[2]),
                    )
                    await send_read_only_query(
                        websocket,
                        charge_point_id,
                        "GetConfigurationAuthorization",
                        "GetConfiguration",
                        {"key": READ_ONLY_DIAGNOSTIC_CONFIGURATION_KEYS},
                    )
                elif message_type == 3 and len(message) == 3 and message[1] in pending_remote_starts:
                    pending_remote_starts.discard(message[1])
                    result = message[2].get("status", "Unknown")
                    LOG.info(
                        "RX charge_point=%s action=RemoteStartTransaction result=%s",
                        charge_point_id,
                        result,
                    )
                    if result == "Accepted":
                        with state_lock:
                            already_confirmed = (
                                charger_state.get("remote_start_status") == "Charging confirmed"
                            )
                        if not already_confirmed:
                            update_charger_state(
                                remote_start_status="Waiting for charging",
                                remote_start_error=None,
                            )
                            with state_lock:
                                request_timestamp = str(charger_state.get("last_remote_start") or "")
                            if (
                                remote_start_confirmation_task is None
                                or remote_start_confirmation_task.done()
                            ):
                                remote_start_confirmation_task = asyncio.create_task(
                                    remote_start_confirmation_timeout(request_timestamp)
                                )
                    else:
                        cancel_confirmation_task(remote_start_confirmation_task)
                        remote_start_confirmation_task = None
                        update_charger_state(
                            remote_start_status="Failed",
                            remote_start_error=f"Remote start result: {result}",
                        )
                elif message_type == 4 and len(message) >= 4 and message[1] in pending_remote_starts:
                    pending_remote_starts.discard(message[1])
                    error_code = message[2]
                    LOG.error(
                        "RX charge_point=%s action=RemoteStartTransaction call_error=%s",
                        charge_point_id,
                        error_code,
                    )
                    update_charger_state(
                        remote_start_status="Failed",
                        remote_start_error=f"CallError: {error_code}",
                    )
                    cancel_confirmation_task(remote_start_confirmation_task)
                    remote_start_confirmation_task = None
                elif message_type == 3 and len(message) == 3 and message[1] in pending_remote_stops:
                    transaction_id_to_stop = pending_remote_stops[message[1]]
                    result = message[2].get("status", "Unknown")
                    LOG.info(
                        "RX charge_point=%s action=RemoteStopTransaction transaction_id=%s result=%s",
                        charge_point_id,
                        transaction_id_to_stop,
                        result,
                    )
                    with state_lock:
                        already_stopped = charger_state.get("remote_stop_status") == "Stopped"
                    if result == "Accepted" and not already_stopped:
                        update_charger_state(
                            remote_stop_status="Accepted - waiting for stop",
                            remote_stop_error=None,
                        )
                        if remote_stop_confirmation_task is None or remote_stop_confirmation_task.done():
                            remote_stop_confirmation_task = asyncio.create_task(
                                remote_stop_confirmation_timeout(transaction_id_to_stop)
                            )
                    elif result != "Accepted":
                        pending_remote_stops.pop(message[1], None)
                        cancel_confirmation_task(remote_stop_confirmation_task)
                        remote_stop_confirmation_task = None
                        update_charger_state(
                            remote_stop_status="Failed",
                            remote_stop_error=f"Remote stop result: {result}",
                        )
                elif message_type == 4 and len(message) >= 4 and message[1] in pending_remote_stops:
                    pending_remote_stops.pop(message[1], None)
                    cancel_confirmation_task(remote_stop_confirmation_task)
                    remote_stop_confirmation_task = None
                    error_code = message[2]
                    LOG.error(
                        "RX charge_point=%s action=RemoteStopTransaction call_error=%s",
                        charge_point_id,
                        error_code,
                    )
                    update_charger_state(
                        remote_stop_status="Failed",
                        remote_stop_error=f"CallError: {error_code}",
                    )
                elif message_type == 3 and len(message) == 3 and message[1] in pending_smart_charging_calls:
                    operation, requested_limit_w, requested_transaction_id = pending_smart_charging_calls.pop(
                        message[1]
                    )
                    result = message[2].get("status", "Unknown")
                    action_name = "SetChargingProfile" if operation == "set" else "ClearChargingProfile"
                    LOG.info(
                        "RX charge_point=%s action=%s result=%s transaction_id=%s limit_w=%s",
                        charge_point_id,
                        action_name,
                        result,
                        requested_transaction_id,
                        requested_limit_w,
                    )
                    with state_lock:
                        current_transaction_active = bool(charger_state.get("transaction_active"))
                        current_transaction_id = charger_state.get("active_transaction_id")
                    same_transaction = (
                        current_transaction_active and current_transaction_id == requested_transaction_id
                    )
                    if result == "Accepted" and same_transaction:
                        if operation == "set":
                            update_charger_state(
                                charging_limit_w=requested_limit_w,
                                pending_charging_limit_w=None,
                                charging_limit_status="Accepted",
                                charging_limit_error=None,
                            )
                            controller_store.increment_session("ocpp_limit_changes")
                        else:
                            update_charger_state(
                                charging_limit_w=None,
                                pending_charging_limit_w=None,
                                charging_limit_status="Cleared",
                                charging_limit_error=None,
                            )
                    elif result == "Accepted":
                        LOG.info(
                            "Ignoring late smart charging response for ended/changed "
                            "transaction_id=%s current_transaction_id=%s",
                            requested_transaction_id,
                            current_transaction_id,
                        )
                        update_charger_state(pending_charging_limit_w=None)
                    else:
                        update_charger_state(
                            pending_charging_limit_w=None,
                            charging_limit_status="Failed",
                            charging_limit_error=f"{action_name} result: {result}",
                        )
                elif message_type == 4 and len(message) >= 4 and message[1] in pending_smart_charging_calls:
                    operation, _requested_limit_w, _requested_transaction_id = (
                        pending_smart_charging_calls.pop(message[1])
                    )
                    action_name = "SetChargingProfile" if operation == "set" else "ClearChargingProfile"
                    error_code = message[2]
                    LOG.error(
                        "RX charge_point=%s action=%s call_error=%s",
                        charge_point_id,
                        action_name,
                        error_code,
                    )
                    update_charger_state(
                        pending_charging_limit_w=None,
                        charging_limit_status="Failed",
                        charging_limit_error=(f"{action_name} CallError: {error_code}"),
                    )
                elif message_type == 3 and len(message) == 3 and message[1] in pending_read_only_calls:
                    label = pending_read_only_calls.pop(message[1])
                    LOG.info(
                        "RX charge_point=%s query=%s result=%s",
                        charge_point_id,
                        label,
                        compact_json(message[2]),
                    )
                    if label == "GetConfigurationAuthorization":
                        await send_read_only_query(
                            websocket,
                            charge_point_id,
                            "GetCompositeSchedule",
                            "GetCompositeSchedule",
                            {
                                "connectorId": 1,
                                "duration": 86400,
                                "chargingRateUnit": "W",
                            },
                        )
                elif message_type == 4 and len(message) >= 4 and message[1] in pending_read_only_calls:
                    label = pending_read_only_calls.pop(message[1])
                    LOG.warning(
                        "RX charge_point=%s query=%s call_error=%s description=%s",
                        charge_point_id,
                        label,
                        message[2],
                        message[3],
                    )
                    if label == "GetConfigurationAuthorization":
                        await send_read_only_query(
                            websocket,
                            charge_point_id,
                            "GetCompositeSchedule",
                            "GetCompositeSchedule",
                            {
                                "connectorId": 1,
                                "duration": 86400,
                                "chargingRateUnit": "W",
                            },
                        )
                continue

            unique_id, action, payload = message[1], message[2], message[3]
            if not isinstance(action, str) or not isinstance(payload, dict):
                await websocket.close(code=1002, reason="Invalid OCPP call")
                return
            latest.update(timestamp=timestamp, last_action=safe_action(action))
            LOG.info("Received OCPP call")
            if action in ("Authorize", "StartTransaction") and not ACCESS.accepts(payload.get("idTag")):
                # Reject before changing state or recording a replayable start.
                denied = {"idTagInfo": {"status": "Invalid"}}
                if action == "StartTransaction":
                    denied["transactionId"] = 0  # never an assigned session ID
                await persist(
                    {
                        "event": "authorization_denied",
                        "timestamp": timestamp,
                        "action": action,
                    }
                )
                await websocket.send(json.dumps([3, unique_id, denied]))
                continue
            await persist(event)
            process_ocpp_state(action, payload, timestamp, charge_point_id)

            try:
                response_payload = call_result(action, payload)
                response = [3, unique_id, response_payload]
            except KeyError:
                response = [
                    4,
                    unique_id,
                    "NotSupported",
                    "Unsupported OCPP action",
                    {},
                ]
            await persist(
                {
                    "timestamp": utc_now(),
                    "event": "ocpp_response",
                    "charge_point_id": charge_point_id,
                    "action": action,
                    "message": response,
                }
            )
            await websocket.send(compact_json(response))

            if not configuration_queried and action in {
                "BootNotification",
                "Heartbeat",
                "StatusNotification",
            }:
                configuration_queried = True
                configuration_query_id = f"observer-config-{int(datetime.now(UTC).timestamp())}"
                query = [
                    2,
                    configuration_query_id,
                    "GetConfiguration",
                    {"key": READ_ONLY_CONFIGURATION_KEYS},
                ]
                LOG.info(
                    "TX charge_point=%s action=GetConfiguration keys=%s",
                    charge_point_id,
                    ",".join(READ_ONLY_CONFIGURATION_KEYS),
                )
                await persist(
                    {
                        "timestamp": utc_now(),
                        "event": "ocpp_read_only_query",
                        "charge_point_id": charge_point_id,
                        "message": query,
                    }
                )
                await websocket.send(compact_json(query))

    except ConnectionClosed as exc:
        LOG.info(
            "Disconnected charge_point=%s ip=%s code=%s reason=%s",
            charge_point_id,
            peer_ip,
            exc.code,
            exc.reason,
        )
    finally:
        await finalize_websocket_session(websocket, charge_point_id, peer_ip)


def controller_charger_snapshot() -> ChargerSnapshot:
    with state_lock:
        state = dict(charger_state)
    phase_power: list[float] = []
    for phase in ("l1", "l2", "l3"):
        current = numeric_value(state.get(f"current_{phase}_a")) or 0.0
        voltage = numeric_value(state.get(f"voltage_{phase}_v")) or 0.0
        phase_power.append(max(0.0, current * voltage))
    measured_power_w = max(0.0, (numeric_value(state.get("charging_power_kw")) or 0.0) * 1000)
    if sum(phase_power) <= 0 and measured_power_w > 0:
        phase_power = [measured_power_w / 3] * 3
    transaction_id_value = state.get("active_transaction_id")
    meter_timestamp = parse_timestamp(state.get("last_meter_value"))
    if meter_timestamp is not None and meter_timestamp.tzinfo is None:
        # Match the local-time interpretation used when saving checkpoints.
        meter_timestamp = meter_timestamp.astimezone(UTC)
    return ChargerSnapshot(
        connected=bool(state.get("connected")),
        status=str(state.get("status") or "Unknown"),
        error_code=str(state.get("error_code") or "NoError"),
        transaction_active=bool(state.get("transaction_active")),
        active_transaction_id=(transaction_id_value if valid_transaction_id(transaction_id_value) else None),
        charging_power_w=measured_power_w,
        phase_power_w=tuple(phase_power),
        charging_limit_w=(
            int(state["charging_limit_w"])
            if isinstance(state.get("charging_limit_w"), (int, float))
            else None
        ),
        phase_voltage_v=tuple(
            numeric_value(state.get(f"voltage_{phase}_v")) or 0.0 for phase in ("l1", "l2", "l3")
        ),
        active_phase_count=int(state.get("phase_count") or 0),
        remote_start_status=state.get("remote_start_status"),
        remote_stop_status=state.get("remote_stop_status"),
        charging_limit_status=state.get("charging_limit_status"),
        charging_limit_error=state.get("charging_limit_error"),
        last_stop_reason=state.get("last_stop_reason"),
        meter_timestamp=meter_timestamp,
        total_energy_kwh=numeric_value(state.get("total_energy_kwh")),
    )


def update_controller_accounting(now: datetime, snapshot: ChargerSnapshot) -> None:
    global accounting_previous_transaction_active
    global accounting_previous_meter_timestamp
    global accounting_previous_total_energy_kwh

    physically_confirmed = bool(
        snapshot.transaction_active
        and snapshot.active_transaction_id is not None
        and (
            snapshot.status == "Charging" or snapshot.charging_power_w >= REMOTE_START_CONFIRM_POWER_KW * 1000
        )
    )
    accounting_session_active = accounting_previous_transaction_active

    if physically_confirmed and not accounting_session_active:
        with state_lock:
            session_start = parse_timestamp(charger_state.get("session_start"))
        ownership = (
            charging_controller.transaction_ownership.value
            if charging_controller.transaction_ownership is not None
            else "external"
        )
        session_opened = controller_store.open_session(
            snapshot.active_transaction_id,
            session_start or now,
            charging_controller.mode.value,
            ownership,
        )
        if session_opened and ownership == "solar":
            controller_store.increment("solar_windows_used_total")
            starts_today = len(
                [item for item in charging_controller.start_history if item.date() == now.date()]
            )
            if starts_today > 1:
                controller_store.increment("controller_restarts_total")
        controller_store.save_accounting_checkpoint(snapshot.meter_timestamp, snapshot.total_energy_kwh)
        accounting_previous_meter_timestamp = snapshot.meter_timestamp
        accounting_previous_total_energy_kwh = snapshot.total_energy_kwh
        accounting_session_active = True
    elif (
        snapshot.transaction_active
        and accounting_session_active
        and snapshot.active_transaction_id is not None
    ):
        controller_store.update_open_session_transaction(snapshot.active_transaction_id)
    elif not snapshot.transaction_active and accounting_session_active:
        session_completed = controller_store.close_session(now, snapshot.last_stop_reason or "Unknown")
        if session_completed:
            completed_session = controller_store.last_completed_session()
            if completed_session is not None:
                mqtt_publisher.publish_session_event(completed_session)
        accounting_previous_meter_timestamp = None
        accounting_previous_total_energy_kwh = None
        controller_store.clear_accounting_checkpoint()
        accounting_session_active = False

    if (
        accounting_session_active
        and snapshot.transaction_active
        and snapshot.meter_timestamp is not None
        and snapshot.total_energy_kwh is not None
        and (
            accounting_previous_meter_timestamp is None
            or snapshot.meter_timestamp > accounting_previous_meter_timestamp
        )
    ):
        previous_total = accounting_previous_total_energy_kwh
        previous_time = accounting_previous_meter_timestamp
        checkpoint = (snapshot.meter_timestamp, snapshot.total_energy_kwh)
        attribution = None
        charging_s = 0
        if previous_total is not None:
            delta_wh = round((snapshot.total_energy_kwh - previous_total) * 1000)
            if 0 <= delta_wh <= 20_000:
                if previous_time is not None and snapshot.charging_power_w >= 100:
                    charging_s = min(
                        300,
                        max(
                            0,
                            round((snapshot.meter_timestamp - previous_time).total_seconds()),
                        ),
                    )
                actual_grid = charging_controller.actual_grid_to_ev_w
                actual_pv = charging_controller.actual_pv_to_ev_w
                phase_grid = charging_controller.actual_grid_phase_w
                if (
                    actual_grid is None
                    or actual_pv is None
                    or phase_grid is None
                    or actual_grid + actual_pv <= 0
                ):
                    attribution = EnergyAttribution(delta_wh, 0, 0, delta_wh, (0, 0, 0))
                else:
                    total_power = actual_grid + actual_pv
                    grid_wh = round(delta_wh * actual_grid / total_power)
                    pv_wh = delta_wh - grid_wh
                    if actual_grid > 0:
                        l1_wh = round(grid_wh * phase_grid[0] / actual_grid)
                        l2_wh = round(grid_wh * phase_grid[1] / actual_grid)
                        phase_wh = (
                            l1_wh,
                            l2_wh,
                            grid_wh - l1_wh - l2_wh,
                        )
                    else:
                        phase_wh = (0, 0, 0)
                    attribution = EnergyAttribution(delta_wh, pv_wh, grid_wh, 0, phase_wh)
        if attribution is None:
            controller_store.save_accounting_checkpoint(*checkpoint)
        else:
            controller_store.add_energy(attribution, charging_s, checkpoint=checkpoint)
        # Only advance memory after SQLite has successfully committed.
        accounting_previous_meter_timestamp, accounting_previous_total_energy_kwh = checkpoint

    accounting_previous_transaction_active = accounting_session_active


async def dispatch_controller_actions(actions: list[ControllerAction], now: datetime) -> None:
    async with controller_action_lock:
        await _dispatch_controller_actions_unlocked(actions, now)


async def _dispatch_controller_actions_unlocked(actions: list[ControllerAction], now: datetime) -> None:
    for action in actions:
        event = {
            "timestamp": utc_now(),
            "event": ("power_target_changed" if action.kind == ActionKind.SET_LIMIT else "controller_action"),
            "action": action.kind.value,
            "reason": action.reason,
            "limit_w": action.limit_w,
            "controller": charging_controller.snapshot(now),
        }
        mqtt_publisher.publish_controller_event(event)
        await persist(event)
        websocket = active_websocket
        charge_point_id = active_charge_point_id
        if websocket is None or charge_point_id is None:
            continue
        if action.kind == ActionKind.START:
            await send_remote_start(
                websocket,
                charge_point_id,
                action.reason,
                action.limit_w,
            )
        elif action.kind == ActionKind.STOP:
            controller_store.increment("controller_stops_total")
            await send_remote_stop(websocket, charge_point_id, action.reason)
        elif action.kind == ActionKind.SET_LIMIT and action.limit_w is not None:
            await send_set_charging_limit(
                websocket,
                charge_point_id,
                action.limit_w,
                action.reason,
            )


async def publish_charge_now_events(events: list[dict[str, Any]]) -> None:
    for event in events:
        mqtt_publisher.publish_controller_event(event)
        await persist(event)


def schedule_controller_evaluation() -> None:
    now = datetime.now(UTC)
    snapshot = controller_charger_snapshot()
    actions = charging_controller.evaluate(now, snapshot)
    lifecycle_events = charging_controller.drain_charge_now_events()
    controller_store.save_runtime(charging_controller.export_runtime())
    mqtt_publisher.publish_controller_state()
    if lifecycle_events:
        asyncio.create_task(publish_charge_now_events(lifecycle_events))
    if actions:
        asyncio.create_task(dispatch_controller_actions(actions, now))


async def controller_loop() -> None:
    global last_controller_state, last_controller_reason_code, last_emma_limiting
    global last_controller_transaction_active
    global last_solar_opportunity_active
    global last_forecast_stale
    while True:
        try:
            now = datetime.now(UTC)
            snapshot = controller_charger_snapshot()
            actions = charging_controller.evaluate(now, snapshot)
            await publish_charge_now_events(charging_controller.drain_charge_now_events())
            update_controller_accounting(now, snapshot)
            controller_store.save_runtime(charging_controller.export_runtime())
            public_state = controller_public_state(now)
            current_state = str(public_state["state"])
            current_reason_code = str(public_state.get("reason_code") or "")
            current_mode = charging_controller.mode
            current_forecast_stale = bool(public_state.get("forecast_stale"))
            if current_forecast_stale and not last_forecast_stale:
                forecast_event = {
                    "timestamp": utc_now(),
                    "event": "forecast_stale",
                    "provider": public_state.get("forecast_provider"),
                    "age_s": public_state.get("forecast_age_s"),
                }
                mqtt_publisher.publish_controller_event(forecast_event)
                await persist(forecast_event)
            last_forecast_stale = current_forecast_stale
            opportunity_active = (
                current_mode == ControllerMode.SOLAR and charging_controller.opportunity_since is not None
            )
            if opportunity_active and not last_solar_opportunity_active:
                opportunity_event = {
                    "timestamp": utc_now(),
                    "event": "solar_window_detected",
                    "start_confidence": public_state.get("start_confidence"),
                    "pv_to_ev_w": public_state.get("estimated_pv_capture_w"),
                    "grid_to_ev_w": public_state.get("estimated_grid_assist_w"),
                }
                mqtt_publisher.publish_controller_event(opportunity_event)
                await persist(opportunity_event)
            last_solar_opportunity_active = opportunity_active
            if snapshot.transaction_active != last_controller_transaction_active:
                transaction_event = {
                    "timestamp": utc_now(),
                    "event": (
                        "transaction_started" if snapshot.transaction_active else "transaction_stopped"
                    ),
                    "transaction_id": snapshot.active_transaction_id,
                    "ownership": public_state.get("transaction_ownership"),
                    "stop_reason": (None if snapshot.transaction_active else snapshot.last_stop_reason),
                }
                mqtt_publisher.publish_controller_event(transaction_event)
                await persist(transaction_event)
                last_controller_transaction_active = snapshot.transaction_active
            reason_changed = current_reason_code != last_controller_reason_code
            if current_reason_code == "TRANSACTION_BUDGET" and reason_changed:
                controller_store.increment("solar_windows_rejected_total")
            if current_reason_code == "UNEXPECTED_PHASE_MODE" and reason_changed:
                phase_event = {
                    "timestamp": utc_now(),
                    "event": "unexpected_phase_mode",
                    "active_phases": public_state.get("active_phases"),
                }
                mqtt_publisher.publish_controller_event(phase_event)
                await persist(phase_event)
            last_controller_reason_code = current_reason_code
            if current_state != last_controller_state:
                transition_event = {
                    "timestamp": utc_now(),
                    "event": {
                        "START_PENDING": "start_pending",
                        "CHARGING": (
                            "grace_cancelled" if last_controller_state == "LOW_PV_GRACE" else "state_changed"
                        ),
                        "LOW_PV_GRACE": "low_pv_grace_started",
                        "STOP_PENDING": "stop_pending",
                        "COOLDOWN": "cooldown_started",
                        "TELEMETRY_HOLD": "telemetry_stale",
                    }.get(current_state, "state_changed"),
                    "previous_state": last_controller_state,
                    "state": current_state,
                    "intent": public_state.get("intent"),
                    "reason_code": public_state.get("reason_code"),
                    "reason": public_state.get("reason"),
                    "grace_s": public_state.get("dynamic_grace_s"),
                    "pv_stability_pct": public_state.get("pv_stability_pct"),
                    "cloud_volatility": public_state.get("cloud_volatility"),
                }
                mqtt_publisher.publish_controller_event(transition_event)
                await persist(transition_event)
                last_controller_state = current_state
            current_emma = bool(public_state.get("emma_limiting"))
            if current_emma != last_emma_limiting:
                emma_event = {
                    "timestamp": utc_now(),
                    "event": ("emma_limit_detected" if current_emma else "emma_limit_cleared"),
                    "actual_ev_power_w": public_state.get("actual_ev_power_w"),
                    "requested_power_w": public_state.get("requested_power_w"),
                }
                mqtt_publisher.publish_controller_event(emma_event)
                await persist(emma_event)
                if current_emma:
                    controller_store.increment("emma_interventions_total")
                    controller_store.increment_session("emma_interventions")
                last_emma_limiting = current_emma
            await dispatch_controller_actions(actions, now)
            mqtt_publisher.publish_controller_state()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("Charging controller evaluation failed")
        await asyncio.sleep(charging_controller.config.evaluation_interval_s)


def _configure() -> None:
    global LISTEN_HOST, LISTEN_PORT, ACCESS
    global ALLOWED_CLIENT_IP, DATA_DIR, EVENTS_FILE
    global LATEST_FILE, STATE_FILE, CONTROLLER_DB_FILE
    global MQTT_HOST, MQTT_USERNAME, MQTT_PASSWORD
    global MQTT_TOPIC_PREFIX, MQTT_CONTROLLER_TOPIC_PREFIX, MQTT_DEVICE_ID
    global REMOTE_START_CONFIRM_TIMEOUT_S, REMOTE_START_CONFIRM_POWER_KW, REMOTE_STOP_CONFIRM_TIMEOUT_S
    global SMART_CHARGING_PROFILE_ID, SMART_CHARGING_STACK_LEVEL, SMART_CHARGING_MIN_W
    global SMART_CHARGING_MAX_W, SMART_CHARGING_STEP_W, REMOTE_START_ID_TAG
    global OCPP_SSL, MQTT_SSL, MQTT_PORT

    LISTEN_HOST = os.getenv("OCPP_LISTEN_HOST", "127.0.0.1")
    LISTEN_PORT = int(os.getenv("OCPP_LISTEN_PORT", "9000"))
    ACCESS = AccessPolicy.configure(
        LISTEN_HOST,
        os.getenv("OCPP_ALLOWED_CLIENT_IP", "").strip(),
        os.getenv("OCPP_AUTH_MODE", "allowlist"),
        os.getenv("OCPP_ALLOWED_ID_TAGS", ""),
    )
    ALLOWED_CLIENT_IP = ACCESS.client
    DATA_DIR = Path(os.getenv("OCPP_DATA_DIR", "/data"))
    EVENTS_FILE = DATA_DIR / "events.jsonl"
    LATEST_FILE = DATA_DIR / "latest.json"
    STATE_FILE = DATA_DIR / "state.json"
    CONTROLLER_DB_FILE = DATA_DIR / "controller.sqlite3"

    MQTT_HOST = os.getenv("MQTT_HOST", "").strip()
    MQTT_USERNAME = os.getenv("MQTT_USERNAME", "").strip()
    MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
    MQTT_TOPIC_PREFIX = os.getenv("MQTT_TOPIC_PREFIX", "ocpp_observer/scharger").strip("/")
    MQTT_CONTROLLER_TOPIC_PREFIX = os.getenv("MQTT_CONTROLLER_TOPIC_PREFIX", "scharger/controller").strip("/")
    MQTT_DEVICE_ID = os.getenv("MQTT_DEVICE_ID", "huawei_scharger_ocpp").strip()
    REMOTE_START_CONFIRM_TIMEOUT_S = int(os.getenv("OCPP_REMOTE_START_CONFIRM_TIMEOUT_S", "300"))
    REMOTE_START_CONFIRM_POWER_KW = float(os.getenv("OCPP_REMOTE_START_CONFIRM_POWER_KW", "0.1"))
    REMOTE_STOP_CONFIRM_TIMEOUT_S = int(os.getenv("OCPP_REMOTE_STOP_CONFIRM_TIMEOUT_S", "120"))
    SMART_CHARGING_PROFILE_ID = int(os.getenv("OCPP_SMART_CHARGING_PROFILE_ID", "1000"))
    SMART_CHARGING_STACK_LEVEL = int(os.getenv("OCPP_SMART_CHARGING_STACK_LEVEL", "10"))
    SMART_CHARGING_MIN_W = int(os.getenv("OCPP_SMART_CHARGING_MIN_W", "4500"))
    SMART_CHARGING_MAX_W = int(os.getenv("OCPP_SMART_CHARGING_MAX_W", "11000"))
    SMART_CHARGING_STEP_W = int(os.getenv("OCPP_SMART_CHARGING_STEP_W", "100"))
    REMOTE_START_ID_TAG = os.getenv("OCPP_REMOTE_START_ID_TAG", "HA_AUTO_CHARGE").strip()

    OCPP_SSL = charger_context(os.environ, LISTEN_HOST, ACCESS, REMOTE_START_ID_TAG)
    MQTT_SSL = broker_context(os.environ, MQTT_HOST)
    MQTT_PORT = int(os.getenv("MQTT_PORT", "8883" if MQTT_SSL else "1883"))


def initialize() -> None:
    """Load configuration and restore one controller before starting the event loop."""
    global journal, charger_state, transaction_id, recovered_transaction_active, recovered_transaction_id
    global charging_controller, controller_store, mqtt_publisher
    global accounting_previous_transaction_active, accounting_previous_meter_timestamp
    global accounting_previous_total_energy_kwh, last_controller_transaction_active

    _configure()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    LOG.addFilter(PrivateLog())
    logging.getLogger("websockets.server").addFilter(PrivateLog())

    if os.getenv("OCPP_REQUIRE_RESTORE") == "1":
        for required in (CONTROLLER_DB_FILE, EVENTS_FILE, STATE_FILE):
            if not required.is_file() or required.stat().st_size == 0:
                raise RuntimeError(f"Migration requires a restored {required.name}")

    journal = Journal(EVENTS_FILE, int(os.getenv("OCPP_EVENT_LOG_BYTES", "8388608")))
    recovered_transaction_active, recovered_transaction_id, transaction_id = journal.state
    charger_state = initial_state()

    charging_controller = ChargingController(controller_config())
    controller_store = ControllerStore(CONTROLLER_DB_FILE)
    stored_policy_overrides = controller_store.load_policy_overrides()
    migrated_policy_overrides = migrate_runtime_policy_overrides(stored_policy_overrides)
    try:
        charging_controller.apply_runtime_policy(set_values=migrated_policy_overrides)
        if migrated_policy_overrides != stored_policy_overrides:
            controller_store.save_policy_overrides(migrated_policy_overrides)
    except ValueError as exc:
        charging_controller.reject_runtime_policy(f"Stored runtime policy rejected: {exc}")
        LOG.error("Stored runtime policy rejected; using deploy baseline: %s", exc)
    charging_controller.restore_runtime(controller_store.load_runtime())
    charging_controller.restore_solar_samples(controller_store.recent_solar_samples())
    solar_envelope, solar_envelope_days = controller_store.solar_envelope()
    charging_controller.set_solar_envelope(solar_envelope, solar_envelope_days)
    seasonal_curve, seasonal_curve_days = controller_store.seasonal_operating_curve(
        charging_controller.config.seasonal_operating_window_days,
        charging_controller.config.seasonal_operating_percentile_pct,
        charging_controller.config.seasonal_operating_min_days,
    )
    charging_controller.set_seasonal_operating_curve(seasonal_curve, seasonal_curve_days)
    if not charger_state.get("transaction_active"):
        controller_store.close_session(datetime.now(UTC), "DaemonRestartRecovery")
        controller_store.clear_accounting_checkpoint()
        charging_controller.transaction_ownership = None
        charging_controller.last_transaction_id = None
    accounting_checkpoint = controller_store.load_accounting_checkpoint()
    accounting_previous_transaction_active = bool(
        charger_state.get("transaction_active") and accounting_checkpoint
    )
    accounting_checkpoint_timestamp = accounting_checkpoint.get("meter_timestamp")
    try:
        accounting_previous_meter_timestamp = (
            datetime.fromisoformat(accounting_checkpoint_timestamp).astimezone(UTC)
            if isinstance(accounting_checkpoint_timestamp, str)
            else None
        )
    except ValueError:
        accounting_previous_meter_timestamp = None
    accounting_checkpoint_energy = accounting_checkpoint.get("total_energy_kwh")
    accounting_previous_total_energy_kwh = (
        float(accounting_checkpoint_energy)
        if isinstance(accounting_checkpoint_energy, (int, float))
        and not isinstance(accounting_checkpoint_energy, bool)
        else None
    )

    last_controller_transaction_active = bool(charger_state.get("transaction_active"))
    mqtt_publisher = MqttPublisher()


async def main() -> None:
    global main_event_loop

    main_event_loop = asyncio.get_running_loop()
    stop = asyncio.get_running_loop().create_future()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, lambda: stop.done() or stop.set_result(None))

    for service in ("OCPP", "MQTT"):
        if os.getenv(f"{service}_TRANSPORT") == "legacy-plaintext":
            LOG.warning("Legacy plaintext transport enabled for a private network")
    if not ACCESS.accepts(REMOTE_START_ID_TAG):
        LOG.warning("Remote starts disabled until the configured tag is allowed")
    controller_task = asyncio.create_task(controller_loop())
    mqtt_publisher.start()
    try:
        async with websockets.serve(
            handler,
            LISTEN_HOST,
            LISTEN_PORT,
            ssl=OCPP_SSL,
            origins=[None],
            subprotocols=["ocpp1.6"],
            ping_interval=30,
            ping_timeout=20,
            close_timeout=10,
            max_size=2 * 1024 * 1024,
        ):
            LOG.info(
                "Listening host=%s port=%s allowed_client_ip=%s",
                LISTEN_HOST,
                LISTEN_PORT,
                ALLOWED_CLIENT_IP,
            )
            await stop
    finally:
        controller_task.cancel()
        with suppress(asyncio.CancelledError):
            await controller_task
        mqtt_publisher.stop()
        controller_store.close()
