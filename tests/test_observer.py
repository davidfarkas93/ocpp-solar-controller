import asyncio
import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from ocpp_solar_controller import observer
from ocpp_solar_controller.controller_store import ControllerStore


@pytest.fixture(scope="module", autouse=True)
def controller_runtime():
    observer.initialize()
    yield
    observer.controller_store.close()


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: list[list[object]] = []

    async def send(self, raw: str) -> None:
        self.messages.append(json.loads(raw))


class FakeSessionWebSocket:
    def __init__(self, *, closed: bool = False) -> None:
        self.closed = closed
        self.remote_address = (observer.ALLOWED_CLIENT_IP, 12345)
        self.path = "/demo-charger"
        self.subprotocol = "ocpp1.6"
        self.close_calls: list[tuple[int, str]] = []

    def __aiter__(self) -> FakeSessionWebSocket:
        return self

    async def __anext__(self) -> str:
        raise StopAsyncIteration

    async def close(self, *, code: int, reason: str) -> None:
        self.close_calls.append((code, reason))
        self.closed = True


class FakeMqttClient:
    def __init__(self) -> None:
        self.published: dict[str, object] = {}

    def publish(self, topic: str, payload: object, **_kwargs: object) -> None:
        self.published[topic] = payload


class FakeMqttMessage:
    def __init__(self, topic: str, payload: bytes, retain: bool = False) -> None:
        self.topic = topic
        self.payload = payload
        self.retain = retain


class ConfigurationTests(unittest.TestCase):
    def test_environment_types_and_special_names(self):
        env = {
            "CONTROLLER_FORECAST_ENABLED": " off ",
            "CONTROLLER_EVALUATION_INTERVAL_S": "12",
            "CONTROLLER_MINIMUM_EXPECTED_CAPTURE_KWH": "0.75",
            "CONTROLLER_CANDIDATE_STEP_W": "888",
            "CONTROLLER_TIMEZONE_NAME": "UTC",
        }
        with patch.dict("os.environ", env, clear=True):
            config = observer.controller_config()
        self.assertIs(config.forecast_enabled, False)
        self.assertEqual(config.evaluation_interval_s, 12)
        self.assertEqual(config.minimum_expected_capture_kwh, 0.75)
        self.assertEqual(config.candidate_step_w, observer.SMART_CHARGING_STEP_W)
        self.assertEqual(config.timezone_name, "Europe/Budapest")


class ObserverControlTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.original_persist = observer.persist
        observer.DATA_DIR.mkdir(parents=True, exist_ok=True)

        async def no_persist(_event: dict[str, object]) -> None:
            return None

        observer.persist = no_persist
        observer.pending_remote_starts.clear()
        observer.pending_remote_stops.clear()
        observer.pending_smart_charging_calls.clear()
        observer.update_charger_state(
            connected=True,
            charging=False,
            transaction_active=False,
            active_transaction_id=None,
            status="Preparing",
            charging_power_kw=0.0,
            remote_start_status=None,
            remote_start_error=None,
            remote_stop_status=None,
            remote_stop_error=None,
            charging_limit_w=None,
            pending_charging_limit_w=None,
            charging_limit_status=None,
            charging_limit_error=None,
        )

    async def asyncTearDown(self) -> None:
        observer.persist = self.original_persist
        observer.pending_remote_starts.clear()
        observer.pending_remote_stops.clear()
        observer.pending_smart_charging_calls.clear()
        observer.cancel_confirmation_task(observer.remote_start_confirmation_task)
        observer.cancel_confirmation_task(observer.remote_stop_confirmation_task)
        await asyncio.sleep(0)

    async def test_late_stop_does_not_clear_new_session(self):
        observer.update_charger_state(
            transaction_active=True,
            active_transaction_id=42,
            charging_limit_w=4600,
            remote_stop_status="Requested",
        )
        observer.pending_remote_stops["pending"] = 42
        before = dict(observer.charger_state)
        for action in ("MeterValues", "StopTransaction"):
            for payload in (
                {"transactionId": 41},
                {"transactionId": True},
                {"transactionId": None},
                {"transactionId": "42"},
            ):
                observer.process_ocpp_state(action, payload, observer.utc_now(), "demo")
        observer.process_ocpp_state("StopTransaction", {}, observer.utc_now(), "demo")
        self.assertEqual(observer.charger_state, before)
        self.assertEqual(observer.pending_remote_stops, {"pending": 42})
        observer.process_ocpp_state("StopTransaction", {"transactionId": 42}, observer.utc_now(), "demo")
        self.assertFalse(observer.charger_state["transaction_active"])

    async def test_remote_stop_requires_active_transaction_id(self) -> None:
        websocket = FakeWebSocket()

        await observer.send_remote_stop(websocket, "charger", "test")

        self.assertEqual(websocket.messages, [])
        self.assertEqual(
            observer.charger_state["remote_stop_status"],
            "No active transaction",
        )

    async def test_remote_start_requires_allowed_tag(self) -> None:
        websocket = FakeWebSocket()
        policy = observer.AccessPolicy("127.0.0.1", "allowlist", frozenset())
        with patch.object(observer, "ACCESS", policy):
            await observer.send_remote_start(websocket, "charger", "test", limit_w=4500)
        self.assertEqual(websocket.messages, [])
        self.assertFalse(observer.pending_remote_starts)
        self.assertEqual(observer.charger_state["remote_start_status"], "Failed")

    @patch.object(observer, "ACCESS", observer.AccessPolicy("127.0.0.1", "trusted-client", frozenset()))
    async def test_remote_start_includes_initial_watt_profile(self) -> None:
        websocket = FakeWebSocket()

        await observer.send_remote_start(websocket, "charger", "test", limit_w=4500)

        self.assertEqual(len(websocket.messages), 1)
        request = websocket.messages[0]
        self.assertEqual(request[2], "RemoteStartTransaction")
        profile = request[3]["chargingProfile"]
        self.assertNotIn("transactionId", profile)
        self.assertEqual(profile["chargingProfilePurpose"], "TxProfile")
        self.assertEqual(profile["chargingProfileKind"], "Relative")
        self.assertEqual(profile["chargingSchedule"]["chargingRateUnit"], "W")
        self.assertEqual(
            profile["chargingSchedule"]["chargingSchedulePeriod"],
            [{"startPeriod": 0, "limit": 4500}],
        )

    async def test_remote_stop_is_idempotent_while_pending(self) -> None:
        websocket = FakeWebSocket()
        observer.update_charger_state(
            transaction_active=True,
            active_transaction_id=42,
        )

        await observer.send_remote_stop(websocket, "charger", "test")
        await observer.send_remote_stop(websocket, "charger", "test")

        self.assertEqual(len(websocket.messages), 1)
        self.assertEqual(websocket.messages[0][2], "RemoteStopTransaction")
        self.assertEqual(websocket.messages[0][3], {"transactionId": 42})

    async def test_smart_charging_profile_uses_watts(self) -> None:
        websocket = FakeWebSocket()
        observer.update_charger_state(
            transaction_active=True,
            active_transaction_id=42,
            charging_limit_w=4700,
        )

        await observer.send_set_charging_limit(websocket, "charger", 5500, "test")

        self.assertEqual(len(websocket.messages), 1)
        request = websocket.messages[0]
        self.assertEqual(request[2], "SetChargingProfile")
        self.assertEqual(request[3]["connectorId"], 1)
        profile = request[3]["csChargingProfiles"]
        self.assertEqual(profile["transactionId"], 42)
        self.assertEqual(profile["chargingProfilePurpose"], "TxProfile")
        self.assertEqual(profile["chargingProfileKind"], "Relative")
        self.assertEqual(profile["chargingSchedule"]["chargingRateUnit"], "W")
        self.assertEqual(
            profile["chargingSchedule"]["chargingSchedulePeriod"],
            [{"startPeriod": 0, "limit": 5500}],
        )
        self.assertEqual(observer.charger_state["charging_limit_w"], 4700)
        self.assertEqual(observer.charger_state["pending_charging_limit_w"], 5500)

        public = observer.controller_public_state(datetime.now(UTC))
        self.assertEqual(public["requested_power_w"], 4700)
        self.assertEqual(public["active_ocpp_limit_w"], 4700)
        self.assertEqual(public["pending_ocpp_limit_w"], 5500)

    async def test_clear_only_targets_bridge_profile(self) -> None:
        websocket = FakeWebSocket()
        observer.update_charger_state(
            transaction_active=True,
            active_transaction_id=42,
        )

        await observer.send_clear_charging_limit(websocket, "charger", "test")

        self.assertEqual(len(websocket.messages), 1)
        self.assertEqual(websocket.messages[0][2], "ClearChargingProfile")
        self.assertEqual(
            websocket.messages[0][3],
            {
                "id": observer.SMART_CHARGING_PROFILE_ID,
                "connectorId": 1,
                "chargingProfilePurpose": "TxProfile",
            },
        )

    async def test_limit_timeout_preserves_previous_active_limit(self) -> None:
        observer.update_charger_state(
            transaction_active=True,
            active_transaction_id=42,
            charging_limit_w=4700,
            pending_charging_limit_w=4500,
            charging_limit_status="Requested",
        )
        observer.pending_smart_charging_calls["limit-test"] = (
            "set",
            4500,
            42,
        )

        with patch.object(observer.asyncio, "sleep", new=AsyncMock()):
            await observer.smart_charging_call_timeout("limit-test", "SetChargingProfile")

        self.assertEqual(observer.charger_state["charging_limit_w"], 4700)
        self.assertIsNone(observer.charger_state["pending_charging_limit_w"])
        self.assertEqual(observer.charger_state["charging_limit_status"], "Failed")

    async def test_smart_charging_requires_active_transaction(self) -> None:
        websocket = FakeWebSocket()

        await observer.send_set_charging_limit(websocket, "charger", 5500, "test")

        self.assertEqual(websocket.messages, [])
        self.assertEqual(
            observer.charger_state["charging_limit_status"],
            "No active transaction",
        )

    async def test_start_is_confirmed_by_charging_not_acceptance_alone(self) -> None:
        observer.update_charger_state(
            remote_start_status="Waiting for charging",
            remote_start_error=None,
        )

        observer.process_ocpp_state(
            "StatusNotification",
            {"connectorId": 1, "status": "Charging", "errorCode": "NoError"},
            "2026-09-20T19:30:29Z",
            "charger",
        )

        self.assertEqual(
            observer.charger_state["remote_start_status"],
            "Charging confirmed",
        )

    async def test_available_triggers_immediate_controller_evaluation(self) -> None:
        with patch.object(observer, "schedule_controller_evaluation") as schedule:
            observer.process_ocpp_state(
                "StatusNotification",
                {
                    "connectorId": 1,
                    "status": "Available",
                    "errorCode": "NoError",
                },
                "2026-09-20T19:31:00Z",
                "charger",
            )

        schedule.assert_called_once_with()
        self.assertFalse(observer.charger_state["transaction_active"])
        self.assertIsNone(observer.charger_state["active_transaction_id"])


class WebSocketSessionOwnershipTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.original_persist = observer.persist
        self.original_active_websocket = observer.active_websocket
        self.original_active_charge_point_id = observer.active_charge_point_id
        self.events: list[dict[str, object]] = []

        async def record_persist(event: dict[str, object]) -> None:
            self.events.append(event)

        observer.persist = record_persist
        observer.pending_remote_starts.clear()
        observer.pending_remote_stops.clear()
        observer.pending_smart_charging_calls.clear()
        observer.pending_read_only_calls.clear()
        observer.update_charger_state(
            connected=True,
            charging=False,
            remote_start_status=None,
            remote_stop_status=None,
            charging_limit_status=None,
        )

    async def asyncTearDown(self) -> None:
        observer.persist = self.original_persist
        observer.active_websocket = self.original_active_websocket
        observer.active_charge_point_id = self.original_active_charge_point_id
        observer.pending_remote_starts.clear()
        observer.pending_remote_stops.clear()
        observer.pending_smart_charging_calls.clear()
        observer.pending_read_only_calls.clear()
        observer.cancel_confirmation_task(observer.remote_start_confirmation_task)
        observer.cancel_confirmation_task(observer.remote_stop_confirmation_task)
        observer.remote_start_confirmation_task = None
        observer.remote_stop_confirmation_task = None
        await asyncio.sleep(0)

    async def test_duplicate_session_does_not_replace_live_connection(self) -> None:
        active = FakeSessionWebSocket()
        duplicate = FakeSessionWebSocket()
        observer.active_websocket = active  # type: ignore[assignment]
        observer.active_charge_point_id = "demo-charger"
        observer.pending_remote_starts.add("start-1")

        await observer.handler(duplicate)  # type: ignore[arg-type]

        self.assertIs(observer.active_websocket, active)
        self.assertTrue(observer.charger_state["connected"])
        self.assertEqual(observer.pending_remote_starts, {"start-1"})
        self.assertEqual(
            duplicate.close_calls,
            [(1008, "Another OCPP session is already active")],
        )
        self.assertEqual(self.events[-1]["event"], "duplicate_connection_rejected")

    async def test_non_active_session_close_preserves_shared_state(self) -> None:
        active = FakeSessionWebSocket()
        stale = FakeSessionWebSocket()
        observer.active_websocket = active  # type: ignore[assignment]
        observer.active_charge_point_id = "demo-charger"
        observer.pending_remote_starts.add("start-1")

        disconnected = await observer.finalize_websocket_session(
            stale,
            "demo-charger",
            "192.0.2.10",  # type: ignore[arg-type]
        )

        self.assertFalse(disconnected)
        self.assertIs(observer.active_websocket, active)
        self.assertTrue(observer.charger_state["connected"])
        self.assertEqual(observer.pending_remote_starts, {"start-1"})
        self.assertEqual(self.events[-1]["event"], "non_active_connection_closed")

    async def test_closed_previous_socket_does_not_block_reconnection(self) -> None:
        closed = FakeSessionWebSocket(closed=True)
        replacement = FakeSessionWebSocket()
        observer.active_websocket = closed  # type: ignore[assignment]
        observer.active_charge_point_id = "demo-charger"

        await observer.handler(replacement)  # type: ignore[arg-type]

        self.assertEqual(replacement.close_calls, [])
        self.assertEqual(
            [event["event"] for event in self.events],
            ["connected", "disconnected"],
        )

    async def test_active_session_close_clears_connection_state(self) -> None:
        active = FakeSessionWebSocket()
        observer.active_websocket = active  # type: ignore[assignment]
        observer.active_charge_point_id = "demo-charger"
        observer.pending_remote_starts.add("start-1")
        observer.update_charger_state(remote_start_status="Waiting for response")

        disconnected = await observer.finalize_websocket_session(
            active,
            "demo-charger",
            "192.0.2.10",  # type: ignore[arg-type]
        )

        self.assertTrue(disconnected)
        self.assertIsNone(observer.active_websocket)
        self.assertIsNone(observer.active_charge_point_id)
        self.assertFalse(observer.charger_state["connected"])
        self.assertEqual(observer.pending_remote_starts, set())
        self.assertEqual(observer.charger_state["remote_start_status"], "Failed")
        self.assertEqual(self.events[-1]["event"], "disconnected")


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_wrong_address_rejected_before_registration(self):
        websocket = FakeSessionWebSocket()
        websocket.remote_address = ("192.0.2.99", 12345)
        with patch.object(observer, "ALLOWED_CLIENT_IP", "192.0.2.10"):
            await observer.handler(websocket)
        self.assertEqual(websocket.close_calls[0][0], 1008)
        self.assertIsNot(observer.active_websocket, websocket)


class TransactionRecoveryTests(unittest.TestCase):
    def test_recovers_active_id_and_next_id(self) -> None:
        original_events_file = observer.EVENTS_FILE
        try:
            with tempfile.TemporaryDirectory() as temporary_directory:
                events_file = Path(temporary_directory) / "events.jsonl"
                events = [
                    {
                        "event": "ocpp_message",
                        "message": [2, "start", "StartTransaction", {}],
                    },
                    {
                        "event": "ocpp_response",
                        "action": "StartTransaction",
                        "message": [
                            3,
                            "start",
                            {"transactionId": 12, "idTagInfo": {"status": "Accepted"}},
                        ],
                    },
                ]
                events_file.write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                observer.EVENTS_FILE = events_file

                active, active_id, next_id = observer.transaction_state_from_events()

                self.assertTrue(active)
                self.assertEqual(active_id, 12)
                self.assertEqual(next_id, 13)
        finally:
            observer.EVENTS_FILE = original_events_file


class ControllerAccountingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.original_store = observer.controller_store
        self.original_active = observer.accounting_previous_transaction_active
        self.original_meter_timestamp = observer.accounting_previous_meter_timestamp
        self.original_total_energy = observer.accounting_previous_total_energy_kwh
        observer.controller_store = ControllerStore(
            Path(self.temporary_directory.name) / "controller.sqlite3"
        )
        observer.accounting_previous_transaction_active = False
        observer.accounting_previous_meter_timestamp = None
        observer.accounting_previous_total_energy_kwh = None
        observer.update_charger_state(session_start="2026-09-24T08:00:00Z")

    def tearDown(self) -> None:
        observer.controller_store.close()
        observer.controller_store = self.original_store
        observer.accounting_previous_transaction_active = self.original_active
        observer.accounting_previous_meter_timestamp = self.original_meter_timestamp
        observer.accounting_previous_total_energy_kwh = self.original_total_energy
        self.temporary_directory.cleanup()

    @staticmethod
    def snapshot(
        *,
        active: bool,
        status: str,
        transaction_id: int | None,
        power_w: float = 0,
        stop_reason: str | None = None,
    ) -> observer.ChargerSnapshot:
        return observer.ChargerSnapshot(
            connected=True,
            status=status,
            error_code="NoError",
            transaction_active=active,
            active_transaction_id=transaction_id,
            charging_power_w=power_w,
            phase_power_w=(0, 0, 0),
            charging_limit_w=None,
            last_stop_reason=stop_reason,
        )

    def test_energy_and_checkpoint_rollback_and_retry(self):
        import sqlite3
        from dataclasses import replace
        from datetime import timedelta

        store = observer.controller_store
        start = datetime(2026, 9, 24, 8, 0, tzinfo=UTC)
        first = replace(
            self.snapshot(active=True, status="Charging", transaction_id=42, power_w=3600),
            meter_timestamp=start,
            total_energy_kwh=10,
        )
        second = replace(first, meter_timestamp=start + timedelta(seconds=100), total_energy_kwh=10.1)
        observer.update_controller_accounting(start, first)
        store.connection.execute("""
            CREATE TEMP TRIGGER fail_checkpoint BEFORE UPDATE ON runtime
            WHEN NEW.key = 'accounting' BEGIN SELECT RAISE(ABORT, 'interrupted'); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            observer.update_controller_accounting(second.meter_timestamp, second)
        self.assertEqual(store.counters()["ev_energy_total_wh"], 0)
        self.assertEqual(store.session_snapshot()["session_energy_kwh"], 0)
        self.assertEqual(store.load_accounting_checkpoint()["total_energy_kwh"], 10)
        self.assertEqual(observer.accounting_previous_meter_timestamp, start)
        store.connection.execute("DROP TRIGGER fail_checkpoint")
        for sample in (second, second, first, second):
            observer.update_controller_accounting(sample.meter_timestamp, sample)
        self.assertEqual(store.counters()["ev_energy_total_wh"], 100)
        self.assertEqual(store.session_snapshot()["session_energy_kwh"], 0.1)
        self.assertEqual(store.load_accounting_checkpoint()["total_energy_kwh"], 10.1)

    def test_unconfirmed_transaction_does_not_create_session(self) -> None:
        observer.update_controller_accounting(
            datetime(2026, 9, 24, 8, 0, tzinfo=UTC),
            self.snapshot(
                active=True,
                status="Preparing",
                transaction_id=42,
            ),
        )

        self.assertFalse(observer.accounting_previous_transaction_active)
        self.assertEqual(observer.controller_store.recent_sessions(), [])

    def test_physically_confirmed_zero_energy_session_is_discarded(self) -> None:
        observer.update_controller_accounting(
            datetime(2026, 9, 24, 8, 0, tzinfo=UTC),
            self.snapshot(
                active=True,
                status="Charging",
                transaction_id=42,
                power_w=4500,
            ),
        )
        observer.update_controller_accounting(
            datetime(2026, 9, 24, 8, 1, tzinfo=UTC),
            self.snapshot(
                active=False,
                status="Finishing",
                transaction_id=None,
                stop_reason="Local",
            ),
        )

        self.assertFalse(observer.accounting_previous_transaction_active)
        self.assertEqual(observer.controller_store.recent_sessions(), [])
        self.assertEqual(observer.controller_store.counters()["manual_sessions_total"], 0)


class MqttDiscoveryTests(unittest.TestCase):
    def test_controller_contract_and_legacy_start_removal(self) -> None:
        publisher = observer.MqttPublisher()
        client = FakeMqttClient()
        publisher.enabled = True
        publisher.connected = True
        publisher.client = client  # type: ignore[assignment]

        publisher.publish_discovery()

        mode_topic = "homeassistant/select/huawei_scharger_ocpp/ev_charge_mode/config"
        mode = json.loads(str(client.published[mode_topic]))
        self.assertEqual(mode["default_entity_id"], "select.ev_charge_mode")
        self.assertEqual(mode["options"], ["Off", "Solar", "Always"])
        stability_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_pv_stability/config"
        stability = json.loads(str(client.published[stability_topic]))
        self.assertEqual(stability["default_entity_id"], "sensor.ev_pv_stability")
        cloud_topic = "homeassistant/binary_sensor/huawei_scharger_ocpp/ev_cloud_drop/config"
        cloud = json.loads(str(client.published[cloud_topic]))
        self.assertEqual(cloud["default_entity_id"], "binary_sensor.ev_cloud_drop")
        forecast_topic = "homeassistant/binary_sensor/huawei_scharger_ocpp/ev_forecast_active/config"
        forecast = json.loads(str(client.published[forecast_topic]))
        self.assertEqual(
            forecast["default_entity_id"],
            "binary_sensor.ev_forecast_active",
        )
        adjustment_topic = (
            "homeassistant/sensor/huawei_scharger_ocpp/ev_forecast_confidence_adjustment/config"
        )
        adjustment = json.loads(str(client.published[adjustment_topic]))
        self.assertEqual(
            adjustment["default_entity_id"],
            "sensor.ev_forecast_confidence_adjustment",
        )
        active_limit_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_active_ocpp_limit/config"
        active_limit = json.loads(str(client.published[active_limit_topic]))
        self.assertEqual(
            active_limit["default_entity_id"],
            "sensor.ev_active_ocpp_limit",
        )
        target_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_target_power/config"
        target = json.loads(str(client.published[target_topic]))
        self.assertEqual(target["default_entity_id"], "sensor.ev_target_power")
        readiness_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_solar_readiness/config"
        readiness = json.loads(str(client.published[readiness_topic]))
        self.assertEqual(readiness["default_entity_id"], "sensor.ev_solar_readiness")
        solar_window_topic = "homeassistant/binary_sensor/huawei_scharger_ocpp/ev_solar_window_active/config"
        solar_window = json.loads(str(client.published[solar_window_topic]))
        self.assertEqual(
            solar_window["default_entity_id"],
            "binary_sensor.ev_solar_window_active",
        )
        capacity_window_topic = (
            "homeassistant/binary_sensor/huawei_scharger_ocpp/ev_capacity_solar_window_active/config"
        )
        self.assertIn(capacity_window_topic, client.published)
        readiness_threshold_topic = (
            "homeassistant/sensor/huawei_scharger_ocpp/ev_solar_readiness_threshold/config"
        )
        self.assertIn(readiness_threshold_topic, client.published)
        policy_number_topic = "homeassistant/number/huawei_scharger_ocpp/ev_policy_low_pv_grace_s/config"
        policy_number = json.loads(str(client.published[policy_number_topic]))
        self.assertEqual(
            policy_number["default_entity_id"],
            "number.ev_policy_low_pv_grace_s",
        )
        self.assertEqual(
            policy_number["command_topic"],
            "scharger/controller/command/policy/low_pv_grace_s",
        )
        self.assertEqual(policy_number["entity_category"], "config")
        start_assist_topic = "homeassistant/number/huawei_scharger_ocpp/ev_policy_start_grid_assist_w/config"
        start_assist = json.loads(str(client.published[start_assist_topic]))
        self.assertEqual(
            start_assist["command_topic"],
            "scharger/controller/command/policy/start_grid_assist_w",
        )
        effective_start_topic = (
            "homeassistant/sensor/huawei_scharger_ocpp/ev_effective_start_grid_assist/config"
        )
        effective_start = json.loads(str(client.published[effective_start_topic]))
        self.assertEqual(
            effective_start["default_entity_id"],
            "sensor.ev_effective_start_grid_assist",
        )
        retired_preferred_topic = (
            "homeassistant/number/huawei_scharger_ocpp/ev_policy_preferred_grid_assist_w/config"
        )
        self.assertEqual(client.published[retired_preferred_topic], "")
        for object_id in (
            "ev_policy_seasonal_low_envelope_w",
            "ev_policy_seasonal_high_envelope_w",
        ):
            retired_topic = f"homeassistant/number/huawei_scharger_ocpp/{object_id}/config"
            self.assertEqual(client.published[retired_topic], "")
        operating_window_topic = (
            "homeassistant/sensor/huawei_scharger_ocpp/ev_seasonal_operating_window/config"
        )
        operating_window = json.loads(str(client.published[operating_window_topic]))
        self.assertEqual(
            operating_window["default_entity_id"],
            "sensor.ev_seasonal_operating_window",
        )
        operating_days_config_topic = (
            "homeassistant/number/huawei_scharger_ocpp/ev_policy_seasonal_operating_window_days/config"
        )
        self.assertIn(operating_days_config_topic, client.published)
        seasonal_switch_topic = (
            "homeassistant/switch/huawei_scharger_ocpp/ev_policy_seasonal_adaptive_enabled/config"
        )
        seasonal_switch = json.loads(str(client.published[seasonal_switch_topic]))
        self.assertEqual(
            seasonal_switch["default_entity_id"],
            "switch.ev_policy_seasonal_adaptive_enabled",
        )
        self.assertEqual(seasonal_switch["payload_on"], "ON")
        self.assertEqual(
            seasonal_switch["value_template"],
            "{{ 'ON' if value_json.policy_effective.seasonal_adaptive_enabled else 'OFF' }}",
        )
        policy_status_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_policy_overrides/config"
        policy_status = json.loads(str(client.published[policy_status_topic]))
        self.assertIn("policy_sources", policy_status["json_attributes_template"])
        policy_reset_topic = "homeassistant/button/huawei_scharger_ocpp/ev_policy_reset_all/config"
        policy_reset = json.loads(str(client.published[policy_reset_topic]))
        self.assertEqual(
            policy_reset["command_topic"],
            "scharger/controller/command/policy/reset_all",
        )
        charge_power_topic = "homeassistant/number/huawei_scharger_ocpp/ev_charge_now_power/config"
        charge_power = json.loads(str(client.published[charge_power_topic]))
        self.assertEqual(charge_power["min"], 4200)
        self.assertEqual(charge_power["max"], 11000)
        charge_start_topic = "homeassistant/button/huawei_scharger_ocpp/ev_charge_now_start/config"
        charge_start = json.loads(str(client.published[charge_start_topic]))
        self.assertEqual(
            charge_start["command_topic"],
            "scharger/controller/command/charge_now_start",
        )
        return_topic = "homeassistant/button/huawei_scharger_ocpp/ev_return_to_automatic/config"
        return_button = json.loads(str(client.published[return_topic]))
        self.assertEqual(
            return_button["command_topic"],
            "scharger/controller/command/return_to_automatic",
        )
        retired_return_topic = "homeassistant/button/huawei_scharger_ocpp/ev_return_to_solar/config"
        self.assertEqual(client.published[retired_return_topic], "")
        for component, object_id in (
            ("number", "ev_solar_boost_power"),
            ("button", "ev_solar_boost_start"),
            ("button", "ev_solar_boost_cancel"),
            ("binary_sensor", "ev_solar_boost_active"),
            ("sensor", "ev_solar_boost_power_state"),
            ("sensor", "ev_solar_boost_transaction"),
            ("sensor", "ev_solar_boost_started"),
            ("sensor", "ev_solar_boost_error"),
        ):
            retired_topic = f"homeassistant/{component}/huawei_scharger_ocpp/{object_id}/config"
            self.assertEqual(client.published[retired_topic], "")
        history_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_session_history/config"
        history = json.loads(str(client.published[history_topic]))
        self.assertEqual(history["default_entity_id"], "sensor.ev_session_history")
        session_event_topic = "homeassistant/event/huawei_scharger_ocpp/ev_charging_session/config"
        session_event = json.loads(str(client.published[session_event_topic]))
        self.assertEqual(session_event["default_entity_id"], "event.ev_charging_session")
        self.assertEqual(session_event["event_types"], ["completed"])
        day_pv_topic = "homeassistant/sensor/huawei_scharger_ocpp/ev_day_pv_energy/config"
        self.assertIn(day_pv_topic, client.published)
        legacy_topic = "homeassistant/button/huawei_scharger_ocpp/remote_start/config"
        self.assertEqual(client.published[legacy_topic], "")
        legacy_stop_topic = "homeassistant/button/huawei_scharger_ocpp/remote_stop/config"
        self.assertEqual(client.published[legacy_stop_topic], "")

    def test_completed_session_event_is_compact(self) -> None:
        publisher = observer.MqttPublisher()
        client = FakeMqttClient()
        publisher.enabled = True
        publisher.connected = True
        publisher.client = client  # type: ignore[assignment]

        publisher.publish_session_event(
            {
                "session_id": "session-12",
                "transaction_id": 12,
                "energy_kwh": 4.2,
                "pv_share_pct": 75.0,
                "energy_wh": 4200,
            }
        )

        topic = "scharger/controller/session_event"
        payload = json.loads(str(client.published[topic]))
        self.assertEqual(payload["event_type"], "completed")
        self.assertEqual(payload["session_id"], "session-12")
        self.assertNotIn("energy_wh", payload)


class MqttTelemetryInputTests(unittest.TestCase):
    def test_charge_now_lifecycle_commands_are_forwarded(self) -> None:
        publisher = observer.MqttPublisher()

        with patch.object(observer, "queue_charge_now_start") as start:
            publisher._on_message(
                None,
                None,
                FakeMqttMessage("scharger/controller/command/charge_now_start", b"PRESS"),
            )  # type: ignore[arg-type]
        start.assert_called_once_with()

        with patch.object(observer, "queue_return_to_automatic") as handoff:
            publisher._on_message(
                None,
                None,
                FakeMqttMessage("scharger/controller/command/return_to_automatic", b"PRESS"),
            )  # type: ignore[arg-type]
        handoff.assert_called_once_with()

    def test_atomic_runtime_policy_command_is_forwarded(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/command/policy",
            json.dumps(
                {
                    "set": {"low_pv_grace_s": 480},
                    "reset": ["cooldown_s"],
                    "reset_all": False,
                }
            ).encode(),
        )

        with patch.object(observer, "queue_runtime_policy") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue.assert_called_once_with({"low_pv_grace_s": 480}, ["cooldown_s"], False)

    def test_runtime_policy_number_command_is_forwarded(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/command/policy/low_pv_grace_s",
            b"480",
        )

        with patch.object(observer, "queue_runtime_policy") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue.assert_called_once_with({"low_pv_grace_s": 480.0}, [], False)

    def test_runtime_policy_switch_command_is_forwarded(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/command/policy/seasonal_adaptive_enabled",
            b"OFF",
        )

        with patch.object(observer, "queue_runtime_policy") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue.assert_called_once_with({"seasonal_adaptive_enabled": False}, [], False)

    def test_retained_runtime_policy_command_is_ignored(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/command/policy/low_pv_grace_s",
            b"480",
            retain=True,
        )

        with patch.object(observer, "queue_runtime_policy") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue.assert_not_called()

    def test_runtime_policy_reset_button_is_forwarded(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/command/policy/reset_all",
            b"PRESS",
        )

        with patch.object(observer, "queue_runtime_policy") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue.assert_called_once_with({}, [], True)

    def test_site_telemetry_payload_is_forwarded_to_controller(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/input/site",
            json.dumps(
                {
                    "timestamp": "2026-09-22T09:40:56+00:00",
                    "grid_l1_w": -1382,
                    "grid_l2_w": -1423,
                    "grid_l3_w": -1522,
                    "pv_power_w": 4676,
                }
            ).encode(),
            retain=True,
        )

        with patch.object(observer, "queue_controller_telemetry") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        telemetry = queue.call_args.args[0]
        self.assertEqual(telemetry.grid_l1_w, -1382)
        self.assertEqual(telemetry.grid_l2_w, -1423)
        self.assertEqual(telemetry.grid_l3_w, -1522)
        self.assertEqual(telemetry.pv_power_w, 4676)

    def test_forecast_payload_is_forwarded_to_optional_layer(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/input/forecast",
            json.dumps(
                {
                    "timestamp": "2026-09-22T09:40:56+00:00",
                    "provider": "open-meteo",
                    "cloud_cover_now_pct": 20,
                    "cloud_cover_next_30m_pct": 35,
                    "cloud_cover_next_60m_pct": 50,
                    "solar_irradiance_next_30m_w_m2": 450,
                }
            ).encode(),
            retain=True,
        )

        with patch.object(observer, "queue_controller_forecast") as queue:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        forecast = queue.call_args.args[0]
        self.assertEqual(forecast.provider, "open-meteo")
        self.assertEqual(forecast.cloud_cover_next_30m_pct, 35)
        self.assertEqual(forecast.solar_irradiance_next_30m_w_m2, 450)

    def test_invalid_forecast_disables_previous_forecast(self) -> None:
        publisher = observer.MqttPublisher()
        message = FakeMqttMessage(
            "scharger/controller/input/forecast",
            b'{"timestamp":"bad","cloud_cover_now_pct":20}',
            retain=True,
        )

        with patch.object(observer, "queue_forecast_error") as queue_error:
            publisher._on_message(None, None, message)  # type: ignore[arg-type]

        queue_error.assert_called_once()
