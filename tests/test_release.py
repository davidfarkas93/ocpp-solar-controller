"""Offline release checks with synthetic identifiers only."""

import json
import logging
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ocpp_solar_controller.access_policy import AccessPolicy, PrivateLog
from ocpp_solar_controller.event_journal import MAX_TRANSACTION_ID, Journal, Recovery, recover


class AccessTests(unittest.TestCase):
    def test_local_default_denies_start(self):
        policy = AccessPolicy.configure("127.0.0.1", "", "allowlist", "")
        self.assertEqual(policy.client, "127.0.0.1")
        for value in (None, "", "test", {}, []):
            self.assertFalse(policy.accepts(value))

    def test_network_listener_requires_one_ip(self):
        for value in ("", "0.0.0.0", "224.0.0.1", "*", "192.0.2.0/24"):
            with self.assertRaises(ValueError):
                AccessPolicy.configure("0.0.0.0", value, "trusted-client", "")

    def test_explicit_tag_and_trust_modes(self):
        allow = AccessPolicy.configure("0.0.0.0", "192.0.2.10", "allowlist", "A, B")
        self.assertTrue(allow.accepts("B"))
        self.assertFalse(allow.accepts("b"))
        trusted = AccessPolicy.configure("0.0.0.0", "192.0.2.10", "trusted-client", "")
        self.assertTrue(trusted.accepts("unknown"))
        for mode, tags in (("allow", ""), ("trusted-client", "A"), ("allowlist", "a" * 21)):
            with self.assertRaises(ValueError):
                AccessPolicy.configure("127.0.0.1", "", mode, tags)

    def test_console_privacy(self):
        record = logging.LogRecord(
            "demo", 20, "", 1, "peer=%s raw=%r", ("demo-private", b"private-tag"), None
        )
        PrivateLog().filter(record)
        self.assertEqual(record.getMessage(), "peer=[redacted] raw=[redacted]")


def call(action, **payload):
    return {"event": "ocpp_message", "message": [2, "demo", action, payload]}


def assigned(number):
    return {
        "event": "ocpp_response",
        "action": "StartTransaction",
        "message": [3, "demo", {"transactionId": number}],
    }


class JournalTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "events.jsonl"

    def test_stream_legacy_history_then_checkpoint(self):
        rows = [
            None,
            [],
            call("StartTransaction"),
            assigned(12),
            call("StartTransaction"),
            call("MeterValues", transactionId=27),
        ]
        self.path.write_text("bad\n" + "".join(json.dumps(r) + "\n" for r in rows))
        with patch.object(Path, "read_text", side_effect=AssertionError):
            journal = Journal(self.path, 1024)
        self.assertEqual(journal.state, Recovery(True, 27, 13))
        journal.append(call("Heartbeat"))
        with patch("ocpp_solar_controller.event_journal.json.loads", wraps=json.loads) as loads:
            self.assertEqual(recover(self.path), journal.state)
            self.assertEqual(loads.call_count, 1)

    def test_rotated_recovery_privacy_and_stop(self):
        journal = Journal(self.path, 1024)
        journal.append(call("StartTransaction", idTag="secret-tag"))
        journal.append(assigned(42))
        for _ in range(25):
            journal.append(call("MeterValues", transactionId=42, customData="secret-tag"))
        self.assertEqual(recover(self.path), Recovery(True, 42, 43))
        self.assertEqual(len(list(self.path.parent.iterdir())), 2)
        for file in self.path.parent.iterdir():
            self.assertLessEqual(file.stat().st_size, 1024)
            self.assertNotIn("secret-tag", file.read_text())
        journal.append(call("StatusNotification", connectorId=0, status="Available"))
        self.assertTrue(recover(self.path).active)
        journal.append(call("StopTransaction", transactionId=42))
        self.assertEqual(recover(self.path), Recovery(False, None, 43))

    def test_replay_never_closes_a_new_session_with_an_old_stop(self):
        journal = Journal(self.path, 1024)
        journal.append(assigned(42))
        for value in (41, 0, None, True, "42"):
            journal.append(call("MeterValues", transactionId=value))
            journal.append(call("StopTransaction", transactionId=value))
        journal.append(call("StopTransaction"))
        self.assertEqual(recover(self.path), Recovery(True, 42, 43))
        journal.append(call("StopTransaction", transactionId=42))
        self.assertEqual(recover(self.path), Recovery(False, None, 43))

    def test_partial_tail_repair(self):
        Journal(self.path, 1024).append(assigned(7))
        with self.path.open("ab") as stream:
            stream.write(b'{"journal":')
        journal = Journal(self.path, 1024)
        self.assertEqual(journal.state, Recovery(True, 7, 8))
        journal.append(call("StatusNotification", status="Available"))
        self.assertEqual(recover(self.path), Recovery(False, None, 8))

    def test_interrupted_rotation_preserves_old_file(self):
        journal = Journal(self.path, 1024)
        journal.append(assigned(3))
        with patch.object(Path, "replace", side_effect=OSError), self.assertRaises(OSError):
            for _ in range(20):
                journal.append(call("Heartbeat"))
        self.assertEqual(recover(self.path), Recovery(True, 3, 4))
        Journal(self.path, 1024).append(call("StopTransaction", transactionId=3))
        self.assertEqual(recover(self.path), Recovery(False, None, 4))

    def test_wrap_and_ignore_invalid_ids(self):
        state = Recovery().apply(assigned(MAX_TRANSACTION_ID))
        self.assertEqual(state.next_id, 1)
        for value in (True, 0, MAX_TRANSACTION_ID + 1):
            self.assertEqual(state.apply(assigned(value)), state)

    def test_invalid_checkpoint_never_resets_counter(self):
        self.path.write_text('{"journal":1,"next_id":0}\n')
        with self.assertRaises(ValueError):
            recover(self.path)


class TransportTests(unittest.TestCase):
    def test_explicit_migration_only(self):
        from ocpp_solar_controller.transport import broker_context, charger_context

        host = "0.0.0.0"
        legacy = {"OCPP_TRANSPORT": "legacy-plaintext", "MQTT_TRANSPORT": "legacy-plaintext"}
        trusted = AccessPolicy.configure(host, "192.0.2.10", "trusted-client", "")
        restricted = AccessPolicy.configure(host, "192.0.2.10", "allowlist", "other")
        with self.assertRaisesRegex(ValueError, "remote tag"):
            charger_context(legacy, host, restricted, "demo")
        with self.assertRaisesRegex(ValueError, "OCPP_TLS_CERT"):
            charger_context({}, host, trusted, "demo")
        self.assertIsNone(charger_context(legacy, host, trusted, "demo"))
        with self.assertRaisesRegex(ValueError, "credentials"):
            broker_context(legacy, "broker.invalid")
        legacy.update(MQTT_USERNAME="demo", MQTT_PASSWORD="synthetic")
        self.assertIsNone(broker_context(legacy, "broker.invalid"))
        with self.assertRaisesRegex(ValueError, "conflicts"):
            broker_context(dict(legacy, MQTT_TLS_CA="ca.pem"), "broker.invalid")

    def test_mqtt_verifies_broker(self):
        import ssl

        from ocpp_solar_controller.transport import broker_context

        ctx = broker_context(dict(MQTT_USERNAME="demo", MQTT_PASSWORD="synthetic"), "broker.invalid")
        self.assertTrue(ctx.check_hostname)
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        for settings in (dict(MQTT_TRANSPORT="loopback"), dict(MQTT_TLS_KEY="key")):
            with self.assertRaises(ValueError):
                broker_context(settings, "broker.invalid")


class RestartTests(unittest.TestCase):
    def test_interrupted_and_committed_samples_replay_exactly_once(self):
        import os
        import subprocess
        import sys

        setup = """
import os
from datetime import datetime, timedelta, UTC
from ocpp_solar_controller import observer as o
o.initialize()
t = datetime(2026, 1, 1, tzinfo=UTC)
def update(seconds, total):
    now = t + timedelta(seconds=seconds)
    o.update_charger_state(transaction_active=True, active_transaction_id=42,
                           status="Charging", charging_power_kw=3.6,
                           last_meter_value=now.isoformat(), total_energy_kwh=total)
    o.update_controller_accounting(now, o.controller_charger_snapshot())
"""
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, OCPP_DATA_DIR=tmp, MQTT_HOST="")

            def run(script):
                return subprocess.run(
                    [sys.executable, "-B", "-c", setup + script], env=env, check=False
                ).returncode

            # Abort after updating the session and counters, before checkpoint commit.
            self.assertEqual(
                run("""
update(0, 10)
o.controller_store._write_checkpoint = lambda *args: os._exit(73)
update(100, 10.1)
"""),
                73,
            )
            self.assertEqual(
                run("""
assert o.controller_store.counters()["ev_energy_total_wh"] == 0
assert o.accounting_previous_total_energy_kwh == 10
update(100, 10.1)
os._exit(0)
"""),
                0,
            )
            self.assertEqual(
                run("""
assert o.accounting_previous_total_energy_kwh == 10.1
update(100, 10.1)
assert o.controller_store.counters()["ev_energy_total_wh"] == 100
assert o.controller_store.session_snapshot()["session_energy_kwh"] == 0.1
o.controller_store.close()
"""),
                0,
            )

    def test_missing_restore_refuses_to_initialize(self):
        import os
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, OCPP_DATA_DIR=tmp, OCPP_REQUIRE_RESTORE="1", MQTT_HOST="")
            result = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-c",
                    "from ocpp_solar_controller import observer; observer.initialize()",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Migration requires a restored", result.stderr)
            self.assertEqual(list(Path(tmp).iterdir()), [])
