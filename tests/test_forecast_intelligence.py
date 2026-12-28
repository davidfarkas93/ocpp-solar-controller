import unittest
from datetime import UTC, datetime, timedelta

from ocpp_solar_controller.forecast_intelligence import (
    ForecastIntelligence,
    ForecastIntelligenceConfig,
    ForecastTelemetry,
)

NOW = datetime(2026, 9, 22, 10, 0, tzinfo=UTC)


def forecast(**updates: object) -> ForecastTelemetry:
    values = {
        "observed_at": NOW,
        "provider": "test",
        "cloud_cover_now_pct": 20,
        "cloud_cover_next_30m_pct": 90,
        "cloud_cover_next_60m_pct": 95,
        "solar_irradiance_now_w_m2": 700,
        "solar_irradiance_next_30m_w_m2": 100,
        "solar_irradiance_next_60m_w_m2": 50,
    }
    values.update(updates)
    return ForecastTelemetry(**values)  # type: ignore[arg-type]


class ForecastTelemetryTests(unittest.TestCase):
    def test_payload_requires_timestamp_timezone_and_signal(self) -> None:
        with self.assertRaises(ValueError):
            ForecastTelemetry.from_payload({"timestamp": "2026-09-22T10:00:00", "cloud_cover_now_pct": 20})
        with self.assertRaises(ValueError):
            ForecastTelemetry.from_payload({"timestamp": "2026-09-22T10:00:00Z"})

    def test_payload_rejects_out_of_range_values(self) -> None:
        with self.assertRaises(ValueError):
            ForecastTelemetry.from_payload(
                {
                    "timestamp": "2026-09-22T10:00:00Z",
                    "cloud_cover_next_30m_pct": 101,
                }
            )


class ForecastIntelligenceTests(unittest.TestCase):
    def test_worsening_forecast_is_bounded_secondary_input(self) -> None:
        intelligence = ForecastIntelligence()
        intelligence.update(forecast())

        result = intelligence.snapshot(NOW, 90, 420, 240, 900)

        self.assertTrue(result["forecast_active"])
        self.assertEqual(result["forecast_condition"], "worsening")
        self.assertLess(result["forecast_confidence_adjustment"], 0)
        self.assertGreaterEqual(result["forecast_confidence_adjustment"], -15)
        self.assertLess(result["effective_dynamic_grace_s"], 420)
        self.assertGreaterEqual(result["effective_dynamic_grace_s"], 240)
        self.assertEqual(result["effective_expected_window_min"], 15)

    def test_improving_forecast_extends_grace_without_exceeding_cap(self) -> None:
        intelligence = ForecastIntelligence()
        intelligence.update(
            forecast(
                cloud_cover_now_pct=95,
                cloud_cover_next_30m_pct=30,
                cloud_cover_next_60m_pct=10,
                solar_irradiance_now_w_m2=50,
                solar_irradiance_next_30m_w_m2=500,
                solar_irradiance_next_60m_w_m2=700,
            )
        )

        result = intelligence.snapshot(NOW, 45, 800, 240, 900)

        self.assertEqual(result["forecast_condition"], "improving")
        self.assertGreater(result["forecast_confidence_adjustment"], 0)
        self.assertEqual(result["effective_dynamic_grace_s"], 900)
        self.assertEqual(result["effective_expected_window_min"], 45)

    def test_missing_stale_or_disabled_forecast_has_zero_effect(self) -> None:
        missing = ForecastIntelligence().snapshot(NOW, 45, 420, 240, 900)
        self.assertFalse(missing["forecast_active"])
        self.assertEqual(missing["forecast_confidence_adjustment"], 0)
        self.assertEqual(missing["effective_dynamic_grace_s"], 420)

        stale_intelligence = ForecastIntelligence()
        stale_intelligence.update(forecast(observed_at=NOW - timedelta(hours=2)))
        stale = stale_intelligence.snapshot(NOW, 45, 420, 240, 900)
        self.assertTrue(stale["forecast_stale"])
        self.assertFalse(stale["forecast_active"])
        self.assertEqual(stale["forecast_confidence_adjustment"], 0)

        disabled_intelligence = ForecastIntelligence(ForecastIntelligenceConfig(enabled=False))
        disabled_intelligence.update(forecast())
        disabled = disabled_intelligence.snapshot(NOW, 45, 420, 240, 900)
        self.assertFalse(disabled["forecast_active"])
        self.assertEqual(disabled["effective_dynamic_grace_s"], 420)

    def test_older_forecast_cannot_replace_newer_data(self) -> None:
        intelligence = ForecastIntelligence()
        self.assertTrue(intelligence.update(forecast()))
        self.assertFalse(intelligence.update(forecast(observed_at=NOW - timedelta(minutes=1))))
