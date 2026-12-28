import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ocpp_solar_controller.controller_store import ControllerStore, EnergyAttribution
from ocpp_solar_controller.solar_intelligence import CloudEvent, SolarSample


class ControllerStoreTests(unittest.TestCase):
    def test_runtime_policy_overrides_survive_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "controller.sqlite3"
            store = ControllerStore(path)
            store.save_policy_overrides(
                {
                    "low_pv_grace_s": 480,
                    "minimum_expected_capture_kwh": 0.8,
                    "seasonal_adaptive_enabled": False,
                }
            )
            store.close()

            reopened = ControllerStore(path)
            self.assertEqual(
                reopened.load_policy_overrides(),
                {
                    "low_pv_grace_s": 480,
                    "minimum_expected_capture_kwh": 0.8,
                    "seasonal_adaptive_enabled": False,
                },
            )
            reopened.close()

    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.store = ControllerStore(Path(self.temporary_directory.name) / "controller.sqlite3")

    def tearDown(self) -> None:
        self.store.close()
        self.temporary_directory.cleanup()

    def test_runtime_survives_reopen(self) -> None:
        expected = {"mode": "Solar", "start_history": ["2026-09-22T10:00:00Z"]}
        self.store.save_runtime(expected)
        path = Path(self.temporary_directory.name) / "controller.sqlite3"
        self.store.close()

        self.store = ControllerStore(path)

        self.assertEqual(self.store.load_runtime(), expected)

    def test_accounting_checkpoint_survives_reopen_and_can_be_cleared(self) -> None:
        timestamp = datetime(2026, 9, 22, 10, 1, tzinfo=UTC)
        self.store.save_accounting_checkpoint(timestamp, 12.345)
        path = Path(self.temporary_directory.name) / "controller.sqlite3"
        self.store.close()

        self.store = ControllerStore(path)

        self.assertEqual(
            self.store.load_accounting_checkpoint(),
            {
                "meter_timestamp": "2026-09-22T10:01:00+00:00",
                "total_energy_kwh": 12.345,
            },
        )
        self.store.clear_accounting_checkpoint()
        self.assertEqual(self.store.load_accounting_checkpoint(), {})

    def test_energy_is_attributed_and_session_is_durable(self) -> None:
        now = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)
        self.store.open_session(12, now, "Solar", "solar")

        self.store.add_energy(
            EnergyAttribution(100, 70, 30, 0, (10, 10, 10)),
            charging_s=60,
        )

        counters = self.store.counters()
        session = self.store.session_snapshot()
        self.assertEqual(counters["ev_energy_total_wh"], 100)
        self.assertEqual(counters["pv_to_ev_total_wh"], 70)
        self.assertEqual(counters["grid_to_ev_total_wh"], 30)
        self.assertEqual(session["session_energy_kwh"], 0.1)
        self.assertEqual(session["session_pv_share_pct"], 70.0)

    def test_missing_site_telemetry_is_unclassified(self) -> None:
        now = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)
        self.store.open_session(12, now, "Solar", "solar")

        self.store.add_energy(
            EnergyAttribution(50, 0, 0, 50, (0, 0, 0)),
            charging_s=60,
        )

        counters = self.store.counters()
        self.assertEqual(counters["unclassified_energy_total_wh"], 50)
        self.assertEqual(
            counters["ev_energy_total_wh"],
            counters["pv_to_ev_total_wh"]
            + counters["grid_to_ev_total_wh"]
            + counters["unclassified_energy_total_wh"],
        )

    def test_completed_session_history_contains_derived_fields(self) -> None:
        started = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)
        self.store.open_session(12, started, "Solar", "solar")
        self.store.add_energy(
            EnergyAttribution(100, 70, 30, 0, (10, 10, 10)),
            charging_s=60,
        )
        self.store.close_session(datetime(2026, 9, 22, 10, 5, tzinfo=UTC), "SolarWindowEnded")

        session = self.store.recent_sessions()[0]

        self.assertEqual(session["session_id"], f"{started.isoformat()}-12")
        self.assertEqual(session["duration_s"], 300)
        self.assertEqual(session["pv_share_pct"], 70.0)
        self.assertEqual(session["grid_energy_l1_wh"], 10)
        self.assertEqual(session["energy_kwh"], 0.1)
        self.assertEqual(session["pv_energy_kwh"], 0.07)

    def test_zero_energy_transaction_is_discarded_on_close(self) -> None:
        started = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)
        self.store.open_session(14, started, "Off", "external")

        completed = self.store.close_session(datetime(2026, 9, 22, 10, 1, tzinfo=UTC), "Local")

        self.assertFalse(completed)
        self.assertEqual(self.store.recent_sessions(), [])
        self.assertEqual(self.store.counters()["manual_sessions_total"], 0)

    def test_legacy_completed_zero_energy_session_is_removed_on_reopen(self) -> None:
        database = Path(self.temporary_directory.name) / "controller.sqlite3"
        self.store.connection.execute(
            """
            INSERT INTO sessions(
                transaction_id, started_at, ended_at, mode, ownership,
                automatic_start
            ) VALUES(?, ?, ?, ?, ?, ?)
            """,
            (
                15,
                "2026-09-22T10:00:00+00:00",
                "2026-09-22T10:01:00+00:00",
                "Off",
                "external",
                0,
            ),
        )
        self.store.increment("manual_sessions_total")
        self.store.close()

        self.store = ControllerStore(database)

        self.assertEqual(self.store.recent_sessions(), [])
        self.assertEqual(self.store.counters()["manual_sessions_total"], 0)

    def test_last_completed_session_ignores_open_session(self) -> None:
        started = datetime(2026, 9, 21, 10, 0, tzinfo=UTC)
        self.store.open_session(11, started, "Solar", "solar")
        self.store.add_energy(EnergyAttribution(1000, 750, 250, 0, (80, 80, 90)), 300)
        self.store.close_session(datetime(2026, 9, 21, 10, 30, tzinfo=UTC), "Complete")
        self.store.open_session(12, datetime(2026, 9, 22, 10, 0, tzinfo=UTC), "Solar", "solar")

        session = self.store.last_completed_session()

        self.assertIsNotNone(session)
        self.assertEqual(session["transaction_id"], 11)
        self.assertEqual(session["pv_share_pct"], 75.0)

    def test_period_aggregates_report_day_month_and_year_mix(self) -> None:
        self.store.open_session(12, datetime(2026, 9, 22, 8, 0, tzinfo=UTC), "Solar", "solar")
        self.store.add_energy(EnergyAttribution(2000, 1500, 500, 0, (160, 170, 170)), 600)
        self.store.close_session(datetime(2026, 9, 22, 9, 0, tzinfo=UTC), "Complete")
        self.store.open_session(13, datetime(2026, 9, 1, 8, 0, tzinfo=UTC), "Solar", "solar")
        self.store.add_energy(EnergyAttribution(1000, 500, 500, 0, (160, 170, 170)), 300)
        self.store.close_session(datetime(2026, 9, 1, 9, 0, tzinfo=UTC), "Complete")

        aggregates = self.store.period_aggregates(datetime(2026, 9, 22, 12, 0, tzinfo=UTC))

        self.assertEqual(aggregates["day_energy_kwh"], 2.0)
        self.assertEqual(aggregates["day_pv_share_pct"], 75.0)
        self.assertEqual(aggregates["day_session_count"], 1)
        self.assertEqual(aggregates["month_energy_kwh"], 3.0)
        self.assertEqual(aggregates["month_pv_energy_kwh"], 2.0)
        self.assertEqual(aggregates["year_grid_energy_kwh"], 1.0)

    def test_solar_samples_build_persistent_ninetieth_percentile_envelope(self) -> None:
        for day, power in enumerate((1000, 2000, 3000), start=20):
            self.store.record_solar_sample(
                SolarSample(
                    datetime(2026, 9, day, 10, 0, tzinfo=UTC),
                    power,
                )
            )

        envelope, days = self.store.solar_envelope()
        samples = self.store.recent_solar_samples()

        self.assertEqual(days, 3)
        self.assertEqual(envelope[40], 3000)
        self.assertEqual(samples[-1].pv_power_w, 3000)

    def test_seasonal_operating_curve_uses_recent_bucket_percentile(self) -> None:
        start = datetime(2026, 9, 23, 10, 0, tzinfo=UTC)
        for offset in range(30):
            power = 9000 if offset < 9 else 3200 if offset < 25 else 5000
            self.store.record_solar_sample(SolarSample(start + timedelta(days=offset), power))

        curve, days = self.store.seasonal_operating_curve(21, 75, 7)

        self.assertEqual(days, 21)
        self.assertEqual(curve[40], 3200)

    def test_solar_curve_normalizes_local_buckets_across_dst(self) -> None:
        for observed_at in (
            datetime(2026, 10, 23, 7, 30, tzinfo=UTC),
            datetime(2026, 10, 24, 7, 30, tzinfo=UTC),
            datetime(2026, 10, 26, 7, 30, tzinfo=UTC),
        ):
            self.store.record_solar_sample(SolarSample(observed_at, 3500))

        envelope, days = self.store.solar_envelope()
        stored_buckets = {
            int(row[0])
            for row in self.store.connection.execute("SELECT bucket FROM solar_envelope").fetchall()
        }

        self.assertEqual(days, 3)
        self.assertEqual(stored_buckets, {34, 38})
        self.assertEqual(envelope[30], 3500)

    def test_cloud_event_is_written_to_history(self) -> None:
        self.store.record_cloud_event(
            CloudEvent(
                "cloud_recovered",
                datetime(2026, 9, 22, 10, 2, tzinfo=UTC),
                datetime(2026, 9, 22, 10, 0, tzinfo=UTC),
                4000,
                1000,
                120,
                True,
            )
        )

        row = self.store.connection.execute("SELECT * FROM cloud_events").fetchone()
        self.assertEqual(row["event_type"], "cloud_recovered")
        self.assertEqual(row["duration_s"], 120)
        self.assertEqual(row["recovered"], 1)
