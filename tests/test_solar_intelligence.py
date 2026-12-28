import unittest
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from ocpp_solar_controller.solar_intelligence import SolarIntelligence, SolarSample

NOW = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)


class SolarIntelligenceTests(unittest.TestCase):
    def test_stable_pv_has_high_stability_and_low_volatility(self) -> None:
        intelligence = SolarIntelligence()
        for offset in range(0, 301, 30):
            intelligence.observe(NOW + timedelta(seconds=offset), 4000)

        result = intelligence.snapshot(NOW + timedelta(seconds=300), 1500)

        self.assertEqual(result["pv_avg_5m_w"], 4000)
        self.assertEqual(result["pv_stddev_5m_w"], 0)
        self.assertEqual(result["pv_stability_pct"], 100)
        self.assertEqual(result["cloud_volatility"], "low")

    def test_cloud_drop_and_confirmed_recovery_are_detected(self) -> None:
        intelligence = SolarIntelligence()
        for offset in range(0, 121, 30):
            intelligence.observe(NOW + timedelta(seconds=offset), 4000)
        intelligence.observe(NOW + timedelta(seconds=150), 1000)
        drop = intelligence.drain_events()
        intelligence.observe(NOW + timedelta(seconds=180), 3600)
        intelligence.observe(NOW + timedelta(seconds=210), 3700)
        recovered = intelligence.drain_events()

        self.assertEqual([event.kind for event in drop], ["cloud_drop_detected"])
        self.assertEqual([event.kind for event in recovered], ["cloud_recovered"])
        result = intelligence.snapshot(NOW + timedelta(seconds=210), 1500)
        self.assertEqual(result["pv_drop_count_30m"], 1)
        self.assertEqual(result["pv_recovery_count_30m"], 1)
        self.assertEqual(result["median_drop_duration_s"], 60)
        self.assertEqual(result["median_recovery_s"], 60)

    def test_repeated_fast_recoveries_extend_dynamic_grace(self) -> None:
        intelligence = SolarIntelligence()
        timestamp = NOW
        intelligence.observe(timestamp, 4000)
        for _ in range(2):
            timestamp += timedelta(seconds=30)
            intelligence.observe(timestamp, 1000)
            timestamp += timedelta(seconds=30)
            intelligence.observe(timestamp, 3600)
            timestamp += timedelta(seconds=30)
            intelligence.observe(timestamp, 3700)
            timestamp += timedelta(seconds=30)
            intelligence.observe(timestamp, 4000)

        result = intelligence.snapshot(timestamp, 1500)

        self.assertGreaterEqual(result["dynamic_grace_s"], 600)

    def test_learned_envelope_predicts_remaining_window(self) -> None:
        intelligence = SolarIntelligence()
        current_bucket = intelligence.bucket_for(NOW)
        intelligence.set_envelope(
            {
                current_bucket: 4000,
                (current_bucket + 1) % 96: 3500,
                (current_bucket + 2) % 96: 2000,
                (current_bucket + 3) % 96: 1000,
            },
            days=10,
        )
        intelligence.observe(NOW, 3000)

        result = intelligence.snapshot(NOW, 1500)

        self.assertEqual(result["expected_solar_window_min"], 45)
        self.assertEqual(result["solar_envelope_w"], 4000)
        self.assertEqual(result["solar_envelope_ratio_pct"], 75.0)

    def test_learned_window_bounds_returns_next_interval_today(self) -> None:
        intelligence = SolarIntelligence()
        current_bucket = intelligence.bucket_for(NOW)
        intelligence.set_envelope(
            {
                current_bucket: 1000,
                current_bucket + 1: 3500,
                current_bucket + 2: 3600,
                current_bucket + 3: 1000,
            },
            days=10,
        )

        start, end = intelligence.learned_window_bounds(NOW, 3000)

        self.assertIsNotNone(start)
        self.assertIsNotNone(end)
        self.assertEqual(start.strftime("%H:%M"), "12:15")
        self.assertEqual(end.strftime("%H:%M"), "12:45")

    def test_learned_window_bounds_remains_available_after_it_ends(self) -> None:
        intelligence = SolarIntelligence()
        current_bucket = intelligence.bucket_for(NOW)
        intelligence.set_envelope(
            {
                current_bucket - 3: 3500,
                current_bucket - 2: 3600,
                current_bucket - 1: 1000,
            },
            days=10,
        )

        start, end = intelligence.learned_window_bounds(NOW, 3000)

        self.assertIsNotNone(start)
        self.assertIsNotNone(end)
        self.assertEqual(start.strftime("%H:%M"), "11:15")
        self.assertEqual(end.strftime("%H:%M"), "11:45")

    def test_learned_window_bounds_selects_stable_primary_interval(self) -> None:
        intelligence = SolarIntelligence()
        current_bucket = intelligence.bucket_for(NOW)
        intelligence.set_envelope(
            {
                current_bucket - 4: 4000,
                current_bucket - 3: 1000,
                current_bucket + 1: 3500,
                current_bucket + 2: 3600,
                current_bucket + 3: 1000,
            },
            days=10,
        )

        start, end = intelligence.learned_window_bounds(NOW, 3000)

        self.assertIsNotNone(start)
        self.assertIsNotNone(end)
        self.assertEqual(start.strftime("%H:%M"), "12:15")
        self.assertEqual(end.strftime("%H:%M"), "12:45")

    def test_learned_window_follows_solar_time_across_dst_fallback(self) -> None:
        intelligence = SolarIntelligence()
        budapest = ZoneInfo("Europe/Budapest")
        intelligence.set_envelope({28: 3500, 29: 3500}, days=10)

        summer_start, _ = intelligence.learned_window_bounds(
            datetime(2026, 10, 24, 8, 0, tzinfo=budapest), 3000
        )
        winter_start, _ = intelligence.learned_window_bounds(
            datetime(2026, 10, 26, 7, 0, tzinfo=budapest), 3000
        )

        self.assertIsNotNone(summer_start)
        self.assertIsNotNone(winter_start)
        self.assertEqual(summer_start.strftime("%H:%M %z"), "09:00 +0200")
        self.assertEqual(winter_start.strftime("%H:%M %z"), "08:00 +0100")

    def test_learned_window_follows_solar_time_across_dst_spring(self) -> None:
        intelligence = SolarIntelligence()
        budapest = ZoneInfo("Europe/Budapest")
        intelligence.set_envelope({28: 3500, 29: 3500}, days=10)

        winter_start, _ = intelligence.learned_window_bounds(
            datetime(2026, 3, 28, 7, 0, tzinfo=budapest), 3000
        )
        summer_start, _ = intelligence.learned_window_bounds(
            datetime(2026, 3, 30, 8, 0, tzinfo=budapest), 3000
        )

        self.assertIsNotNone(winter_start)
        self.assertIsNotNone(summer_start)
        self.assertEqual(winter_start.strftime("%H:%M %z"), "08:00 +0100")
        self.assertEqual(summer_start.strftime("%H:%M %z"), "09:00 +0200")

    def test_restore_rebuilds_recent_metrics_without_pending_events(self) -> None:
        intelligence = SolarIntelligence()
        intelligence.restore_samples(
            [
                SolarSample(NOW, 4000),
                SolarSample(NOW + timedelta(seconds=30), 1000),
            ]
        )

        self.assertEqual(intelligence.drain_events(), [])
        self.assertTrue(intelligence.snapshot(NOW + timedelta(seconds=30), 1500)["cloud_drop_active"])
