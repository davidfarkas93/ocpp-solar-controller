import unittest
from datetime import UTC, datetime, timedelta

from ocpp_solar_controller.charging_controller import (
    ActionKind,
    ChargerSnapshot,
    ChargingController,
    ControllerConfig,
    ControllerMode,
    ControllerState,
    SiteTelemetry,
    TransactionOwnership,
    migrate_runtime_policy_overrides,
)
from ocpp_solar_controller.forecast_intelligence import ForecastTelemetry
from ocpp_solar_controller.solar_intelligence import SolarSample

NOW = datetime(2026, 9, 21, 10, 0, tzinfo=UTC)


def charger(**updates: object) -> ChargerSnapshot:
    values = {
        "connected": True,
        "status": "Preparing",
        "error_code": "NoError",
        "transaction_active": False,
        "active_transaction_id": None,
        "charging_power_w": 0.0,
        "phase_power_w": (0.0, 0.0, 0.0),
        "charging_limit_w": None,
    }
    values.update(updates)
    return ChargerSnapshot(**values)  # type: ignore[arg-type]


def telemetry(at: datetime, grid_w: float = -1000) -> SiteTelemetry:
    return SiteTelemetry(at, grid_w, grid_w, grid_w, 5000)


class ChargingControllerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = ControllerConfig(
            start_stability_s=300,
            minimum_runtime_s=900,
            low_pv_grace_s=420,
        )
        self.controller = ChargingController(self.config)

    def test_defaults_to_off_and_never_starts(self) -> None:
        self.controller.update_telemetry(telemetry(NOW))

        actions = self.controller.evaluate(NOW, charger())

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.IDLE)

    def test_solar_without_telemetry_holds(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)

        actions = self.controller.evaluate(NOW, charger())

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.TELEMETRY_HOLD)

    def test_solar_requires_stable_opportunity_before_start(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.assertEqual(self.controller.evaluate(NOW, charger()), [])
        later = NOW + timedelta(seconds=300)
        self.controller.update_telemetry(telemetry(later))

        actions = self.controller.evaluate(later, charger())

        self.assertEqual([item.kind for item in actions], [ActionKind.START])
        self.assertEqual(actions[0].limit_w, 4500)
        self.assertEqual(self.controller.state, ControllerState.START_PENDING)
        self.assertEqual(self.controller.start_history, [])

    def test_solar_uses_expected_actual_power_for_grid_assist(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.ocpp_actual_ratio = 0.9534
        self.controller.update_telemetry(telemetry(NOW, grid_w=-953))
        self.assertEqual(self.controller.evaluate(NOW, charger()), [])

        later = NOW + timedelta(seconds=300)
        self.controller.update_telemetry(telemetry(later, grid_w=-953))
        actions = self.controller.evaluate(later, charger())

        self.assertEqual([item.kind for item in actions], [ActionKind.START])
        self.assertEqual(actions[0].limit_w, 4500)
        self.assertEqual(self.controller.target_power_w, 4290)
        self.assertEqual(self.controller.estimated_grid_assist_w, 1431)
        self.assertEqual(
            self.controller.snapshot(later)["minimum_useful_pv_w"],
            2790,
        )

    def test_stable_local_pv_reduces_start_stability_to_three_minutes(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.restore_solar_samples(
            [SolarSample(NOW - timedelta(seconds=300 - offset), 5000) for offset in range(0, 301, 30)]
        )
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.evaluate(NOW, charger())
        later = NOW + timedelta(seconds=180)
        self.controller.update_telemetry(telemetry(later))

        actions = self.controller.evaluate(later, charger())

        self.assertEqual([item.kind for item in actions], [ActionKind.START])
        self.assertGreaterEqual(self.controller.start_confidence, 55)

    def test_short_learned_solar_window_blocks_start(self) -> None:
        self.controller = ChargingController(ControllerConfig(minimum_expected_window_min=30))
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.restore_solar_samples(
            [SolarSample(NOW - timedelta(seconds=300 - offset), 5000) for offset in range(0, 301, 30)]
        )
        current_bucket = self.controller.solar_intelligence.bucket_for(NOW)
        self.controller.set_solar_envelope(
            {
                current_bucket: 5000,
                (current_bucket + 1) % 96: 1000,
            },
            days=10,
        )
        self.controller.update_telemetry(telemetry(NOW, grid_w=-1000))

        actions = self.controller.evaluate(NOW, charger())

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.reason_code, "SOLAR_WINDOW_TOO_SHORT")

    def test_seasonal_policy_waits_for_mature_operating_curve(self) -> None:
        self.controller.set_solar_envelope({0: 5000}, days=30)
        self.controller.set_seasonal_operating_curve({bucket: 4000 for bucket in range(20)}, days=6)

        state = self.controller.snapshot(NOW)

        self.assertEqual(state["seasonal_policy_state"], "learning")
        self.assertEqual(state["seasonal_policy_factor_pct"], 0)
        self.assertEqual(state["effective_start_grid_assist_w"], 1500)
        self.assertEqual(state["minimum_useful_pv_w"], 3000)

    def test_seasonal_policy_interpolates_bounded_grid_assist(self) -> None:
        self.controller.set_solar_envelope({0: 4000}, days=3)
        self.controller.set_seasonal_operating_curve({bucket: 3600 for bucket in range(20)}, days=7)

        state = self.controller.snapshot(NOW)

        self.assertEqual(state["seasonal_policy_state"], "adaptive_hybrid")
        self.assertEqual(state["seasonal_policy_factor_pct"], 50)
        self.assertEqual(state["seasonal_envelope_peak_w"], 4000)
        self.assertEqual(state["effective_start_grid_assist_w"], 2000)
        self.assertEqual(state["minimum_useful_pv_w"], 2500)
        self.assertEqual(state["seasonal_operating_window_min"], 300)
        self.assertEqual(state["seasonal_operating_capture_kwh"], 18.0)

    def test_weak_mature_envelope_enables_winter_hybrid_ceiling(self) -> None:
        self.controller.set_solar_envelope({0: 3400}, days=3)
        self.controller.set_seasonal_operating_curve({bucket: 3000 for bucket in range(12)}, days=7)

        state = self.controller.snapshot(NOW)

        self.assertEqual(state["seasonal_policy_state"], "winter_hybrid")
        self.assertEqual(state["seasonal_policy_factor_pct"], 100)
        self.assertEqual(state["effective_start_grid_assist_w"], 2500)
        self.assertEqual(state["minimum_useful_pv_w"], 2000)

    def test_winter_hybrid_keeps_owned_session_above_baseline_normal(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.set_solar_envelope({0: 3400}, days=3)
        self.controller.set_seasonal_operating_curve({bucket: 3000 for bucket in range(12)}, days=7)
        self.controller.update_telemetry(SiteTelemetry(NOW, 833, 833, 833, 3500))
        self.controller.start_requested_at = NOW - timedelta(seconds=10)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            charging_limit_w=4500,
        )

        self.controller.evaluate(NOW, active)

        self.assertEqual(self.controller.state, ControllerState.CHARGING)
        self.assertEqual(self.controller.estimated_grid_assist_w, 2499)
        self.assertEqual(
            self.controller.snapshot(NOW)["effective_start_grid_assist_w"],
            2500,
        )

    def test_october_operating_curve_raises_start_assist_to_1800_w(self) -> None:
        self.controller.ocpp_actual_ratio = 0.9534
        self.controller.set_solar_envelope({0: 4800}, days=30)
        self.controller.set_seasonal_operating_curve({bucket: 3520 for bucket in range(23)}, days=21)

        state = self.controller.snapshot(NOW)

        self.assertEqual(state["seasonal_policy_state"], "adaptive_hybrid")
        self.assertEqual(state["seasonal_policy_factor_pct"], 31)
        self.assertEqual(state["effective_start_grid_assist_w"], 1800)
        self.assertEqual(state["seasonal_operating_window_min"], 345)
        self.assertEqual(state["seasonal_operating_capture_kwh"], 20.24)

    def test_start_policy_rejects_grid_assist_above_start_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        controller.update_telemetry(SiteTelemetry(NOW, -667, -667, -667, 3500))

        actions = controller.evaluate(NOW, charger())

        self.assertEqual(actions, [])
        self.assertEqual(controller.state, ControllerState.WAITING_FOR_PV)
        self.assertEqual(controller.reason_code, "GRID_ASSIST_HIGH")

    def test_learned_confidence_cannot_override_start_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        controller.restore_solar_samples(
            [SolarSample(NOW - timedelta(seconds=300 - offset), 5000) for offset in range(0, 301, 30)]
        )
        bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope(
            {(bucket + offset) % 96: 5000 for offset in range(24)},
            days=30,
        )
        controller.update_telemetry(SiteTelemetry(NOW, -667, -667, -667, 5000))

        actions = controller.evaluate(NOW, charger())

        self.assertEqual(actions, [])
        self.assertEqual(controller.reason_code, "GRID_ASSIST_HIGH")
        self.assertEqual(controller.start_confidence, 0)

    def test_immature_envelope_uses_conservative_running_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        controller.update_telemetry(SiteTelemetry(NOW, 833, 833, 833, 3500))
        controller.start_requested_at = NOW - timedelta(seconds=10)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            charging_limit_w=4500,
        )

        controller.evaluate(NOW, active)

        self.assertEqual(controller.state, ControllerState.LOW_PV_GRACE)
        self.assertEqual(controller.reason_code, "GRID_ASSIST_HIGH")

    def test_learned_window_enables_transient_running_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope({current_bucket: 3500, current_bucket + 1: 1000}, days=10)
        controller.update_telemetry(SiteTelemetry(NOW, 833, 833, 833, 1000))
        controller.start_requested_at = NOW - timedelta(seconds=10)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            charging_limit_w=4500,
        )

        controller.evaluate(NOW, active)

        self.assertEqual(controller.state, ControllerState.CHARGING)
        state = controller.snapshot(NOW)
        self.assertTrue(state["capacity_solar_window_active"])
        self.assertFalse(state["learned_solar_window_active"])
        self.assertEqual(state["effective_running_grid_assist_w"], 3000)

    def test_window_end_restores_effective_start_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope({current_bucket: 3500, current_bucket + 1: 1000}, days=10)
        controller.update_telemetry(SiteTelemetry(NOW, 833, 833, 833, 1000))
        controller.start_requested_at = NOW - timedelta(seconds=10)
        controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            charging_limit_w=4500,
        )

        controller.evaluate(NOW, active)
        after_window = NOW + timedelta(minutes=15)
        controller.update_telemetry(SiteTelemetry(after_window, 833, 833, 833, 1000))
        controller.evaluate(after_window, active)

        self.assertEqual(controller.state, ControllerState.LOW_PV_GRACE)
        state = controller.snapshot(after_window)
        self.assertFalse(state["capacity_solar_window_active"])
        self.assertEqual(state["effective_running_grid_assist_w"], 1500)

    def test_solar_readiness_reports_live_ready_now(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope({current_bucket: 4000, current_bucket + 1: 1000}, days=10)
        controller.set_seasonal_operating_curve({current_bucket: 4000, current_bucket + 1: 1000}, days=7)
        controller.update_telemetry(telemetry(NOW))

        controller.evaluate(NOW, charger(status="Available"))
        state = controller.snapshot(NOW)

        self.assertEqual(state["solar_readiness"], "ready_now")
        self.assertIsNone(state["target_power_w"])
        self.assertIsNotNone(state["next_solar_window_start_at"])
        self.assertIsNotNone(state["solar_window_end_at"])

    def test_solar_readiness_reports_future_window(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope(
            {
                current_bucket: 1000,
                current_bucket + 1: 4000,
                current_bucket + 2: 1000,
            },
            days=10,
        )
        controller.set_seasonal_operating_curve(
            {
                current_bucket: 1000,
                current_bucket + 1: 4000,
                current_bucket + 2: 1000,
            },
            days=7,
        )
        controller.update_telemetry(SiteTelemetry(NOW, 1000, 1000, 1000, 0))

        controller.evaluate(NOW, charger(status="Available"))
        state = controller.snapshot(NOW)

        self.assertEqual(state["solar_readiness"], "connect_and_wait")
        self.assertIn("12:15", state["solar_readiness_reason"])

    def test_solar_readiness_keeps_todays_window_after_it_ends(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_seasonal_operating_curve(
            {
                current_bucket - 2: 4000,
                current_bucket - 1: 1000,
            },
            days=7,
        )
        controller.update_telemetry(SiteTelemetry(NOW, 1000, 1000, 1000, 0))

        state = controller.snapshot(NOW)

        self.assertEqual(state["solar_readiness"], "too_late_today")
        self.assertEqual(state["solar_window_remaining_min"], 0)
        self.assertFalse(state["learned_solar_window_active"])
        self.assertIsNotNone(state["next_solar_window_start_at"])
        self.assertIsNotNone(state["solar_window_end_at"])

    def test_solar_readiness_reports_learning_without_viable_live_pv(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_solar_envelope({}, days=2)
        controller.update_telemetry(SiteTelemetry(NOW, 1000, 1000, 1000, 0))

        controller.evaluate(NOW, charger(status="Available"))
        state = controller.snapshot(NOW)

        self.assertEqual(state["solar_readiness"], "learning")
        self.assertIn("0/7 days", state["solar_readiness_reason"])

    def test_solar_readiness_uses_recent_operating_curve(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_solar_envelope(
            {current_bucket + offset: 5000 for offset in range(1, 20)},
            days=30,
        )
        controller.set_seasonal_operating_curve(
            {
                current_bucket: 1000,
                current_bucket + 2: 3500,
                current_bucket + 3: 3500,
            },
            days=7,
        )
        controller.update_telemetry(SiteTelemetry(NOW, 1000, 1000, 1000, 0))

        controller.evaluate(NOW, charger(status="Available"))
        state = controller.snapshot(NOW)

        self.assertEqual(state["solar_readiness"], "connect_and_wait")
        self.assertIn("12:30", state["solar_readiness_reason"])

    def test_solar_readiness_threshold_ignores_small_calibration_noise(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        current_bucket = controller.solar_intelligence.bucket_for(NOW)
        controller.set_seasonal_operating_curve({current_bucket + 1: 3000, current_bucket + 2: 1000}, days=7)

        controller.ocpp_actual_ratio = 0.998
        first = controller.snapshot(NOW)
        controller.ocpp_actual_ratio = 1.002
        second = controller.snapshot(NOW)

        self.assertEqual(first["solar_readiness_threshold_w"], 3000)
        self.assertEqual(second["solar_readiness_threshold_w"], 3000)
        self.assertEqual(
            first["next_solar_window_start_at"],
            second["next_solar_window_start_at"],
        )

    def test_running_policy_enters_grace_above_running_limit(self) -> None:
        controller = ChargingController(ControllerConfig(seasonal_adaptive_enabled=False))
        controller.set_mode(ControllerMode.SOLAR, NOW)
        controller.update_telemetry(SiteTelemetry(NOW, 1100, 1100, 1100, 3000))
        controller.start_requested_at = NOW - timedelta(seconds=10)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            charging_limit_w=4500,
        )

        controller.evaluate(NOW, active)

        self.assertEqual(controller.state, ControllerState.LOW_PV_GRACE)
        self.assertEqual(controller.reason_code, "GRID_ASSIST_HIGH")

    def test_disabled_seasonal_policy_keeps_pv_first_thresholds(self) -> None:
        self.controller.apply_runtime_policy(set_values={"seasonal_adaptive_enabled": False}, now=NOW)
        self.controller.set_solar_envelope({0: 3000}, days=30)

        state = self.controller.snapshot(NOW)

        self.assertEqual(state["seasonal_policy_state"], "disabled")
        self.assertEqual(state["effective_start_grid_assist_w"], 1500)

    def test_accepted_transaction_is_not_physical_start(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.opportunity_since = NOW - timedelta(seconds=300)
        self.controller.evaluate(NOW, charger())
        pending = charger(transaction_active=True, active_transaction_id=7)

        actions = self.controller.evaluate(NOW + timedelta(seconds=10), pending)

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.START_PENDING)
        self.assertEqual(self.controller.start_history, [NOW + timedelta(seconds=10)])

    def test_charging_confirmation_applies_watt_limit(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.start_requested_at = NOW - timedelta(seconds=10)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertEqual(actions[0].limit_w, 4900)
        self.assertEqual(self.controller.state, ControllerState.CHARGING)

    def test_low_profile_is_never_used_as_pause(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW, grid_w=2000))
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.low_pv_since = NOW - timedelta(seconds=430)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual([item.kind for item in actions], [ActionKind.STOP])
        self.assertEqual(self.controller.state, ControllerState.STOP_PENDING)

    def test_low_pv_grace_keeps_stable_minimum_ceiling(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW, grid_w=2000))
        self.controller.transaction_seen_at = NOW - timedelta(seconds=100)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertEqual(actions[0].limit_w, 4500)
        self.assertEqual(self.controller.state, ControllerState.LOW_PV_GRACE)

    def test_fast_cloud_recoveries_extend_controller_grace(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.restore_solar_samples(
            [
                SolarSample(NOW - timedelta(seconds=300), 4000),
                SolarSample(NOW - timedelta(seconds=270), 1000),
                SolarSample(NOW - timedelta(seconds=240), 3600),
                SolarSample(NOW - timedelta(seconds=210), 3700),
                SolarSample(NOW - timedelta(seconds=180), 4000),
                SolarSample(NOW - timedelta(seconds=150), 1000),
                SolarSample(NOW - timedelta(seconds=120), 3600),
                SolarSample(NOW - timedelta(seconds=90), 3700),
                SolarSample(NOW - timedelta(seconds=60), 4000),
            ]
        )
        self.controller.update_telemetry(SiteTelemetry(NOW, 2000, 2000, 2000, 1000))
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.low_pv_since = NOW - timedelta(seconds=430)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual(self.controller.state, ControllerState.LOW_PV_GRACE)
        self.assertGreaterEqual(self.controller.dynamic_grace_s, 600)
        self.assertNotIn(ActionKind.STOP, [item.kind for item in actions])

    def test_forecast_adjusts_confidence_but_cannot_create_candidate(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.restore_solar_samples(
            [SolarSample(NOW - timedelta(seconds=300 - offset), 5000) for offset in range(0, 301, 30)]
        )
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.evaluate(NOW, charger())
        local_confidence = self.controller.start_confidence
        self.controller.update_forecast(
            ForecastTelemetry(
                observed_at=NOW,
                cloud_cover_now_pct=10,
                cloud_cover_next_30m_pct=95,
                cloud_cover_next_60m_pct=100,
                solar_irradiance_now_w_m2=800,
                solar_irradiance_next_30m_w_m2=50,
                solar_irradiance_next_60m_w_m2=0,
            )
        )

        self.controller.evaluate(NOW, charger())

        self.assertTrue(self.controller.forecast_metrics["forecast_active"])
        self.assertLess(self.controller.start_confidence, local_confidence)
        self.assertLessEqual(local_confidence - self.controller.start_confidence, 15)
        self.controller.update_telemetry(SiteTelemetry(NOW + timedelta(seconds=10), 3000, 3000, 3000, 500))
        actions = self.controller.evaluate(NOW + timedelta(seconds=10), charger())
        self.assertEqual(actions, [])
        self.assertIsNone(self.controller.target_power_w)

    def test_stale_forecast_falls_back_to_local_phase_two(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_forecast(
            ForecastTelemetry(
                observed_at=NOW - timedelta(hours=2),
                cloud_cover_next_30m_pct=100,
                cloud_cover_next_60m_pct=100,
            )
        )
        self.controller.update_telemetry(telemetry(NOW))

        self.controller.evaluate(NOW, charger())

        state = self.controller.snapshot(NOW)
        self.assertTrue(state["forecast_stale"])
        self.assertFalse(state["forecast_active"])
        self.assertEqual(state["forecast_confidence_adjustment"], 0)
        self.assertEqual(state["dynamic_grace_s"], state["local_dynamic_grace_s"])

    def test_forecast_short_window_is_not_an_independent_hard_veto(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.restore_solar_samples(
            [SolarSample(NOW - timedelta(seconds=300 - offset), 5000) for offset in range(0, 301, 30)]
        )
        bucket = self.controller.solar_intelligence.bucket_for(NOW)
        self.controller.set_solar_envelope(
            {
                **{(bucket + offset) % 96: 5000 for offset in range(4)},
                (bucket + 4) % 96: 1000,
            },
            days=10,
        )
        self.controller.update_forecast(
            ForecastTelemetry(
                observed_at=NOW,
                cloud_cover_now_pct=10,
                cloud_cover_next_30m_pct=100,
                cloud_cover_next_60m_pct=100,
            )
        )
        self.controller.update_telemetry(telemetry(NOW, grid_w=-500))
        self.controller.opportunity_since = NOW - timedelta(seconds=300)

        self.controller.evaluate(NOW, charger())

        self.assertEqual(
            self.controller.forecast_metrics["effective_expected_window_min"],
            15,
        )
        self.assertNotEqual(self.controller.reason_code, "SOLAR_WINDOW_TOO_SHORT")

    def test_stop_decision_is_idempotent_until_transaction_ends(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW, grid_w=2000))
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.low_pv_since = NOW - timedelta(seconds=430)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=7,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
        )

        first = self.controller.evaluate(NOW, active)
        second = self.controller.evaluate(NOW + timedelta(seconds=10), active)

        self.assertEqual([item.kind for item in first], [ActionKind.STOP])
        self.assertEqual(second, [])
        self.assertEqual(self.controller.state, ControllerState.STOP_PENDING)

    def test_charge_now_waits_for_physical_confirmation(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.assertEqual(
            [item.kind for item in self.controller.evaluate(NOW, charger())],
            [ActionKind.START],
        )
        active_without_power = charger(
            transaction_active=True,
            active_transaction_id=7,
        )

        actions = self.controller.evaluate(NOW + timedelta(seconds=10), active_without_power)

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.START_PENDING)

    def test_limit_waits_for_valid_transaction_id(self) -> None:
        self.controller.arm_charge_now(NOW)
        active_without_id = charger(
            status="Charging",
            transaction_active=True,
            charging_power_w=4500,
        )

        actions = self.controller.evaluate(NOW, active_without_id)

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.START_PENDING)

    def test_unconfirmed_start_times_out_without_retry_loop(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.evaluate(NOW, charger())

        first = self.controller.evaluate(NOW + timedelta(seconds=self.config.start_confirmation_s), charger())
        second = self.controller.evaluate(
            NOW + timedelta(seconds=self.config.start_confirmation_s + 10), charger()
        )

        self.assertEqual(first, [])
        self.assertEqual(second, [])
        self.assertEqual(self.controller.state, ControllerState.FAULT)

    def test_failed_confirmation_cleans_up_existing_transaction(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.evaluate(NOW, charger())
        active_without_power = charger(
            transaction_active=True,
            active_transaction_id=30,
            remote_start_status="Failed",
        )

        actions = self.controller.evaluate(
            NOW + timedelta(seconds=self.config.start_confirmation_s),
            active_without_power,
        )

        self.assertEqual([item.kind for item in actions], [ActionKind.STOP])
        self.assertEqual(actions[0].reason, "controller_start_confirmation_timeout")
        self.assertEqual(self.controller.state, ControllerState.STOP_PENDING)
        self.assertEqual(self.controller.reason_code, "START_CONFIRMATION_TIMEOUT")

    def test_connector_lock_fault_does_not_block_start_cleanup(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.evaluate(NOW, charger())
        lock_failure = charger(
            status="Faulted",
            error_code="ConnectorLockFailure",
            transaction_active=True,
            active_transaction_id=30,
            remote_start_status="Failed",
        )
        timeout = NOW + timedelta(seconds=self.config.start_confirmation_s)

        first = self.controller.evaluate(timeout, lock_failure)
        second = self.controller.evaluate(timeout + timedelta(seconds=10), lock_failure)

        self.assertEqual([item.kind for item in first], [ActionKind.STOP])
        self.assertEqual(second, [])
        self.assertEqual(self.controller.state, ControllerState.STOP_PENDING)

    def test_connector_lock_failure_inhibits_retry_until_unplug(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.opportunity_since = NOW - timedelta(seconds=self.config.start_stability_s)
        self.controller.evaluate(NOW, charger())

        actions = self.controller.evaluate(
            NOW + timedelta(seconds=10),
            charger(status="Faulted", error_code="ConnectorLockFailure"),
        )

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.FAULT)
        self.assertEqual(self.controller.reason_code, "CONNECTOR_LOCK_FAILURE")
        self.assertEqual(self.controller.mode, ControllerMode.OFF)
        self.assertEqual(self.controller.resume_mode_after_unplug, ControllerMode.SOLAR)

        retry = self.controller.evaluate(NOW + timedelta(seconds=30), charger(status="Preparing"))
        self.assertEqual(retry, [])
        self.assertEqual(self.controller.reason_code, "WAITING_FOR_UNPLUG")

        self.controller.evaluate(NOW + timedelta(seconds=40), charger(status="Available"))
        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)
        self.assertIsNone(self.controller.resume_mode_after_unplug)

    def test_solar_does_not_adopt_external_transaction(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        external = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=55,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, external)

        self.assertEqual(actions, [])
        self.assertEqual(
            self.controller.transaction_ownership,
            TransactionOwnership.EXTERNAL,
        )
        self.assertEqual(self.controller.reason_code, "EXTERNAL_TRANSACTION")

    def test_manual_stop_disables_automatic_restart(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.arm_charge_now(NOW)

        self.controller.note_manual_stop(NOW + timedelta(seconds=10))
        actions = self.controller.evaluate(NOW + timedelta(seconds=20), charger(status="Preparing"))

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.mode, ControllerMode.OFF)
        self.assertEqual(self.controller.resume_mode_after_unplug, ControllerMode.SOLAR)

        self.controller.evaluate(NOW + timedelta(seconds=30), charger(status="Available"))

        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)
        self.assertIsNone(self.controller.resume_mode_after_unplug)

    def test_external_stop_waits_for_unplug_before_restoring_solar(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.previous_transaction_active = True
        self.controller.transaction_ownership = TransactionOwnership.SOLAR

        actions = self.controller.evaluate(
            NOW + timedelta(seconds=10),
            charger(status="Preparing", last_stop_reason="Local"),
        )

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.mode, ControllerMode.OFF)
        self.assertEqual(self.controller.reason_code, "WAITING_FOR_UNPLUG")
        self.assertEqual(self.controller.resume_mode_after_unplug, ControllerMode.SOLAR)

        after_cooldown = self.controller.evaluate(
            NOW + timedelta(seconds=self.config.cooldown_s + 20),
            charger(status="Preparing"),
        )
        self.assertEqual(after_cooldown, [])
        self.assertEqual(self.controller.mode, ControllerMode.OFF)

        self.controller.evaluate(
            NOW + timedelta(seconds=self.config.cooldown_s + 30),
            charger(status="Available"),
        )
        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)

    def test_solar_low_pv_stop_can_restart_without_unplug(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.previous_transaction_active = True
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.stop_requested = True
        self.controller.pending_stop_reason = "controller_low_pv"

        self.controller.evaluate(
            NOW + timedelta(seconds=10),
            charger(status="Preparing", last_stop_reason="Remote"),
        )

        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)
        self.assertIsNone(self.controller.resume_mode_after_unplug)
        self.assertIsNotNone(self.controller.cooldown_until)
        self.assertNotEqual(self.controller.reason_code, "WAITING_FOR_UNPLUG")

    def test_unplug_during_transaction_preserves_always_mode(self) -> None:
        self.controller.set_mode(ControllerMode.ALWAYS, NOW)
        self.controller.previous_transaction_active = True
        self.controller.transaction_ownership = TransactionOwnership.ALWAYS

        self.controller.evaluate(
            NOW + timedelta(seconds=10),
            charger(status="Available", last_stop_reason="EVDisconnected"),
        )

        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)
        self.assertIsNone(self.controller.resume_mode_after_unplug)

    def test_explicit_mode_selection_cancels_unplug_latch(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.note_manual_stop(NOW + timedelta(seconds=10))

        self.controller.set_mode(ControllerMode.ALWAYS, NOW + timedelta(seconds=20))

        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)
        self.assertIsNone(self.controller.resume_mode_after_unplug)

    def test_charge_now_does_not_consume_solar_start_budget(self) -> None:
        self.controller.arm_charge_now(NOW)

        actions = self.controller.evaluate(NOW, charger(status="Preparing"))

        self.assertEqual([item.kind for item in actions], [ActionKind.START])
        self.assertEqual(self.controller.start_history, [])

    def test_charge_now_reports_emma_limiting(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.previous_transaction_active = True
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=1000,
            phase_power_w=(334, 333, 333),
            charging_limit_w=5000,
            charging_limit_status="Accepted",
            active_phase_count=3,
        )

        self.controller.evaluate(NOW, active)
        self.controller.evaluate(NOW + timedelta(seconds=10), active)
        self.controller.evaluate(NOW + timedelta(seconds=20), active)

        self.assertTrue(self.controller.emma_limiting)

    def test_solar_never_stops_external_transaction_on_stale_telemetry(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.transaction_ownership = TransactionOwnership.EXTERNAL
        self.controller.previous_transaction_active = True
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.telemetry_hold_since = NOW - timedelta(seconds=1000)
        external = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, external)

        self.assertEqual(actions, [])
        self.assertEqual(
            self.controller.transaction_ownership,
            TransactionOwnership.EXTERNAL,
        )

    def test_solar_start_timeout_applies_while_telemetry_is_stale(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        self.controller.start_requested_at = NOW - timedelta(seconds=301)
        pending = charger(
            status="Preparing",
            transaction_active=True,
            active_transaction_id=9,
        )

        actions = self.controller.evaluate(NOW, pending)

        self.assertEqual([item.kind for item in actions], [ActionKind.STOP])
        self.assertEqual(self.controller.state, ControllerState.STOP_PENDING)

    def test_charge_now_expiry_returns_active_session_to_solar(self) -> None:
        self.controller.set_charge_now_duration(60)
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.arm_charge_now(NOW)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        self.controller.evaluate(NOW, active)
        self.controller.update_telemetry(telemetry(NOW + timedelta(seconds=60)))

        actions = self.controller.evaluate(NOW + timedelta(seconds=60), active)

        self.assertNotIn(ActionKind.STOP, [item.kind for item in actions])
        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)
        self.assertEqual(
            self.controller.transaction_ownership,
            TransactionOwnership.SOLAR,
        )
        self.assertIsNone(self.controller.charge_now_started_at)
        self.assertIsNone(self.controller.charge_now_expires_at)
        self.assertEqual(
            [event["event"] for event in self.controller.drain_charge_now_events()],
            [
                "charge_now_started",
                "charge_now_expired",
                "charge_now_returned_to_automatic",
            ],
        )

    def test_charge_now_armed_without_vehicle_does_not_consume_duration(self) -> None:
        self.controller.set_charge_now_duration(60)
        self.controller.arm_charge_now(NOW)

        actions = self.controller.evaluate(NOW + timedelta(hours=2), charger(status="Available"))

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.state, ControllerState.CHARGE_NOW_ARMED)
        self.assertIsNone(self.controller.charge_now_started_at)
        self.assertIsNone(self.controller.charge_now_expires_at)

    def test_charge_now_timer_starts_only_after_physical_confirmation(self) -> None:
        self.controller.set_charge_now_duration(60)
        self.controller.arm_charge_now(NOW)
        self.controller.evaluate(NOW, charger(status="Preparing"))
        pending = charger(transaction_active=True, active_transaction_id=9)

        self.controller.evaluate(NOW + timedelta(seconds=10), pending)

        self.assertIsNone(self.controller.charge_now_started_at)
        confirmed = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        self.controller.evaluate(NOW + timedelta(seconds=20), confirmed)
        self.assertEqual(
            self.controller.charge_now_started_at,
            NOW + timedelta(seconds=20),
        )
        self.assertEqual(
            self.controller.charge_now_expires_at,
            NOW + timedelta(seconds=80),
        )
        self.assertEqual(
            self.controller.drain_charge_now_events()[0]["event"],
            "charge_now_started",
        )

    def test_charge_now_adopts_solar_transaction_without_remote_start(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        self.controller.last_transaction_id = 9
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.set_charge_now_power(9000)
        self.controller.set_charge_now_duration(60)
        self.assertTrue(self.controller.arm_charge_now(NOW))
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            charging_limit_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertEqual(actions[0].limit_w, 9000)
        self.assertNotIn(ActionKind.START, [item.kind for item in actions])
        self.assertEqual(
            self.controller.transaction_ownership,
            TransactionOwnership.CHARGE_NOW,
        )
        self.assertEqual(self.controller.last_transaction_id, 9)
        self.assertEqual(self.controller.charge_now_started_at, NOW)

    def test_manual_handoff_restores_solar_control_without_stop(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.arm_charge_now(NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.transaction_ownership = TransactionOwnership.CHARGE_NOW
        self.controller.previous_transaction_active = True
        self.controller.last_transaction_id = 9
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.charge_now_started_at = NOW - timedelta(seconds=60)
        self.controller.return_to_automatic(NOW)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            charging_limit_w=11000,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertLess(actions[0].limit_w or 0, 11000)
        self.assertNotIn(ActionKind.STOP, [item.kind for item in actions])
        self.assertEqual(self.controller.mode, ControllerMode.SOLAR)

    def test_manual_power_controls_are_capped_at_eleven_kw(self) -> None:
        with self.assertRaisesRegex(ValueError, "configured range"):
            self.controller.set_charge_now_power(22000)

        self.controller.restore_runtime({"charge_now_power_w": 22000, "solar_boost_power_w": 22000})

        self.assertEqual(self.controller.charge_now_power_w, 11000)
        self.assertNotIn("solar_boost_power_w", self.controller.export_runtime())

    def test_charge_now_accepts_4200_actual_target_at_safe_ocpp_floor(self) -> None:
        self.controller.ocpp_actual_ratio = 0.9534
        self.controller.set_charge_now_power(4200)
        self.assertTrue(self.controller.arm_charge_now(NOW))

        actions = self.controller.evaluate(NOW, charger())

        self.assertEqual([item.kind for item in actions], [ActionKind.START])
        self.assertEqual(actions[0].limit_w, 4500)
        with self.assertRaisesRegex(ValueError, "configured range"):
            self.controller.set_charge_now_power(4100)

    def test_active_charge_now_power_bypasses_automatic_limit_deadband(self) -> None:
        self.controller.ocpp_actual_ratio = 0.9534
        self.controller.arm_charge_now(NOW)
        self.controller.charge_now_started_at = NOW
        self.controller.transaction_ownership = TransactionOwnership.CHARGE_NOW
        self.controller.previous_transaction_active = True
        self.controller.last_transaction_id = 31
        self.controller.last_requested_limit_w = 4700
        self.controller.last_limit_sent_at = NOW
        self.controller.set_charge_now_power(4200)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=31,
            charging_power_w=4500,
            charging_limit_w=4700,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW + timedelta(seconds=1), active)

        self.assertEqual([item.kind for item in actions], [ActionKind.SET_LIMIT])
        self.assertEqual(actions[0].limit_w, 4500)
        self.assertEqual(self.controller.charge_now_started_at, NOW)

    def test_solar_limit_changes_still_use_deadband(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        self.controller.last_transaction_id = 31
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.last_requested_limit_w = 4700
        self.controller.last_limit_sent_at = NOW - timedelta(seconds=60)
        self.controller.ocpp_actual_ratio = 0.9534
        self.controller.update_telemetry(SiteTelemetry(NOW, 500, 500, 500, 3000))
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=31,
            charging_power_w=4500,
            charging_limit_w=4700,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = self.controller.evaluate(NOW, active)

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.last_requested_limit_w, 4700)

    def test_repeated_charge_now_start_is_idempotent(self) -> None:
        self.assertTrue(self.controller.arm_charge_now(NOW))
        armed_at = self.controller.charge_now_armed_at

        self.assertFalse(self.controller.arm_charge_now(NOW + timedelta(seconds=30)))
        self.assertEqual(self.controller.charge_now_armed_at, armed_at)

    def test_charge_now_start_preserves_selected_power(self) -> None:
        self.controller.set_charge_now_power(7000)

        self.controller.arm_charge_now(NOW)

        self.assertEqual(self.controller.charge_now_power_w, 7000)

    def test_active_duration_change_uses_original_start(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.charge_now_started_at = NOW

        expired = self.controller.set_charge_now_duration(30, NOW + timedelta(seconds=40))

        self.assertTrue(expired)
        self.assertEqual(self.controller.mode, ControllerMode.OFF)

    def test_until_stopped_clears_active_expiry(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.charge_now_started_at = NOW
        self.controller.set_charge_now_duration(60, NOW)

        self.controller.set_charge_now_duration(None, NOW)

        self.assertIsNone(self.controller.charge_now_expires_at)

    def test_always_starts_on_each_new_connection_and_remains_base_mode(self) -> None:
        self.controller.set_mode(ControllerMode.ALWAYS, NOW)

        first = self.controller.evaluate(NOW, charger(status="Preparing"))

        self.assertEqual([item.kind for item in first], [ActionKind.START])
        self.assertEqual(
            self.controller.pending_ownership,
            TransactionOwnership.ALWAYS,
        )
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=31,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        self.controller.evaluate(NOW + timedelta(seconds=10), active)
        self.controller.evaluate(NOW + timedelta(seconds=20), charger(status="Available"))
        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)

        before_cooldown = self.controller.evaluate(NOW + timedelta(seconds=30), charger(status="Preparing"))
        after_cooldown = self.controller.evaluate(
            NOW + timedelta(seconds=20 + self.config.cooldown_s),
            charger(status="Preparing"),
        )

        self.assertEqual(before_cooldown, [])
        self.assertEqual([item.kind for item in after_cooldown], [ActionKind.START])
        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)

    def test_charge_now_expiry_returns_active_session_to_always(self) -> None:
        self.controller.set_mode(ControllerMode.ALWAYS, NOW)
        self.controller.set_charge_now_duration(60)
        self.controller.arm_charge_now(NOW)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=32,
            charging_power_w=4500,
            charging_limit_w=7000,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        self.controller.evaluate(NOW, active)

        actions = self.controller.evaluate(NOW + timedelta(seconds=60), active)

        self.assertNotIn(ActionKind.STOP, [item.kind for item in actions])
        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)
        self.assertEqual(
            self.controller.transaction_ownership,
            TransactionOwnership.ALWAYS,
        )

    def test_charge_now_expiry_returns_to_off_and_stops_owned_session(self) -> None:
        self.controller.set_charge_now_duration(60)
        self.controller.arm_charge_now(NOW)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=33,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        self.controller.evaluate(NOW, active)

        actions = self.controller.evaluate(NOW + timedelta(seconds=60), active)

        self.assertEqual([item.kind for item in actions], [ActionKind.STOP])
        self.assertEqual(self.controller.mode, ControllerMode.OFF)

    def test_return_to_off_stops_a_late_charge_now_transaction(self) -> None:
        self.controller.arm_charge_now(NOW)
        self.controller.evaluate(NOW, charger(status="Preparing"))

        self.controller.return_to_automatic(NOW + timedelta(seconds=5))
        waiting = self.controller.evaluate(NOW + timedelta(seconds=10), charger(status="Preparing"))
        late_transaction = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=35,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )
        stopping = self.controller.evaluate(NOW + timedelta(seconds=20), late_transaction)

        self.assertEqual(waiting, [])
        self.assertEqual([item.kind for item in stopping], [ActionKind.STOP])

    def test_until_stopped_returns_to_always_when_transaction_ends(self) -> None:
        self.controller.set_mode(ControllerMode.ALWAYS, NOW)
        self.controller.set_charge_now_duration(None)
        self.controller.arm_charge_now(NOW)
        self.controller.previous_transaction_active = True
        self.controller.transaction_ownership = TransactionOwnership.CHARGE_NOW
        self.controller.last_transaction_id = 34
        self.controller.charge_now_started_at = NOW

        actions = self.controller.evaluate(NOW + timedelta(seconds=10), charger(status="Available"))

        self.assertEqual(actions, [])
        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)
        self.assertFalse(self.controller.charge_now_override_active)

    def test_base_mode_change_during_override_updates_return_target(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.arm_charge_now(NOW)

        self.controller.set_mode(ControllerMode.ALWAYS, NOW + timedelta(seconds=5))
        returned = self.controller.return_to_automatic(NOW + timedelta(seconds=10))

        self.assertEqual(returned, ControllerMode.ALWAYS)
        self.assertEqual(self.controller.mode, ControllerMode.ALWAYS)

    def test_handoff_enters_low_pv_grace_then_stops_after_grace(self) -> None:
        self.controller.set_charge_now_duration(60)
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.arm_charge_now(NOW)
        self.controller.charge_now_started_at = NOW - timedelta(seconds=60)
        self.controller.charge_now_expires_at = NOW
        self.controller.transaction_ownership = TransactionOwnership.CHARGE_NOW
        self.controller.previous_transaction_active = True
        self.controller.last_transaction_id = 9
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        self.controller.update_telemetry(SiteTelemetry(NOW, 3000, 3000, 3000, 0))
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        first = self.controller.evaluate(NOW, active)

        self.assertEqual(self.controller.state, ControllerState.LOW_PV_GRACE)
        self.assertNotIn(ActionKind.STOP, [item.kind for item in first])
        later = NOW + timedelta(seconds=self.controller.dynamic_grace_s)
        self.controller.update_telemetry(SiteTelemetry(later, 3000, 3000, 3000, 0))
        second = self.controller.evaluate(later, active)
        self.assertEqual([item.kind for item in second], [ActionKind.STOP])

    def test_restart_restores_armed_request_without_starting_timer(self) -> None:
        runtime = {
            "mode": "Charge now",
            "charge_now_power_w": 7000,
            "charge_now_duration_s": 1800,
            "charge_now_armed_at": NOW.isoformat(),
            "charge_now_started_at": None,
            "charge_now_expires_at": None,
        }
        restored = ChargingController(self.config)

        restored.restore_runtime(runtime)
        actions = restored.evaluate(NOW + timedelta(hours=3), charger(status="Available"))

        self.assertEqual(actions, [])
        self.assertEqual(restored.state, ControllerState.CHARGE_NOW_ARMED)
        self.assertIsNone(restored.charge_now_expires_at)

    def test_restart_with_active_transaction_does_not_remote_start(self) -> None:
        started = datetime.now(UTC) - timedelta(minutes=5)
        runtime = {
            "mode": "Charge now",
            "charge_now_duration_s": 1800,
            "charge_now_armed_at": (started - timedelta(minutes=1)).isoformat(),
            "charge_now_started_at": started.isoformat(),
            "charge_now_expires_at": (started + timedelta(minutes=30)).isoformat(),
            "transaction_ownership": TransactionOwnership.CHARGE_NOW.value,
            "last_transaction_id": 9,
        }
        restored = ChargingController(self.config)
        restored.restore_runtime(runtime)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(1500, 1500, 1500),
            active_phase_count=3,
        )

        actions = restored.evaluate(datetime.now(UTC), active)

        self.assertNotIn(ActionKind.START, [item.kind for item in actions])
        self.assertEqual(restored.charge_now_started_at, started)

    def test_restart_restores_always_base_mode_and_override_return_target(self) -> None:
        restored = ChargingController(self.config)
        restored.restore_runtime(
            {
                "base_mode": ControllerMode.ALWAYS.value,
                "mode": ControllerMode.ALWAYS.value,
                "charge_now_armed_at": NOW.isoformat(),
                "charge_now_return_mode": ControllerMode.ALWAYS.value,
            }
        )

        runtime = restored.export_runtime()

        self.assertEqual(restored.mode, ControllerMode.ALWAYS)
        self.assertTrue(restored.charge_now_override_active)
        self.assertEqual(restored.charge_now_return_mode, ControllerMode.ALWAYS)
        self.assertEqual(runtime["base_mode"], ControllerMode.ALWAYS.value)

    def test_restart_preserves_stop_latch_until_vehicle_is_unplugged(self) -> None:
        self.controller.set_mode(ControllerMode.ALWAYS, NOW)
        self.controller.note_manual_stop(NOW + timedelta(seconds=10))
        restored = ChargingController(self.config)

        restored.restore_runtime(self.controller.export_runtime())
        while_plugged = restored.evaluate(NOW + timedelta(hours=1), charger(status="Preparing"))

        self.assertEqual(while_plugged, [])
        self.assertEqual(restored.mode, ControllerMode.OFF)
        self.assertEqual(restored.resume_mode_after_unplug, ControllerMode.ALWAYS)
        restored.evaluate(
            NOW + timedelta(hours=1, seconds=10),
            charger(status="Available"),
        )
        self.assertEqual(restored.mode, ControllerMode.ALWAYS)
        self.assertIsNone(restored.resume_mode_after_unplug)

    def test_three_phase_guard_stops_owned_solar_session(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.update_telemetry(telemetry(NOW))
        self.controller.transaction_ownership = TransactionOwnership.SOLAR
        self.controller.previous_transaction_active = True
        self.controller.transaction_seen_at = NOW - timedelta(seconds=1000)
        active = charger(
            status="Charging",
            transaction_active=True,
            active_transaction_id=9,
            charging_power_w=4500,
            phase_power_w=(2250, 2250, 0),
            active_phase_count=2,
        )

        self.controller.evaluate(NOW, active)
        self.controller.update_telemetry(telemetry(NOW + timedelta(seconds=10)))
        self.controller.evaluate(NOW + timedelta(seconds=10), active)
        self.controller.update_telemetry(telemetry(NOW + timedelta(seconds=20)))
        actions = self.controller.evaluate(NOW + timedelta(seconds=20), active)

        self.assertEqual([item.kind for item in actions], [ActionKind.STOP])
        self.assertEqual(self.controller.reason_code, "UNEXPECTED_PHASE_MODE")

    def test_runtime_restores_mode_budget_and_calibration(self) -> None:
        self.controller.set_mode(ControllerMode.SOLAR, NOW)
        self.controller.start_history = [NOW]
        self.controller.ocpp_actual_ratio = 0.94
        saved = self.controller.export_runtime()
        restored = ChargingController(self.config)

        restored.restore_runtime(saved)

        self.assertEqual(restored.mode, ControllerMode.SOLAR)
        self.assertEqual(restored.start_history, [NOW])
        self.assertAlmostEqual(restored.ocpp_actual_ratio, 0.94)

    def test_runtime_policy_override_and_reset_use_deploy_baseline(self) -> None:
        state = self.controller.apply_runtime_policy(
            set_values={
                "low_pv_grace_s": 480,
                "start_grid_assist_w": 1200,
            },
            now=NOW,
        )

        self.assertEqual(self.controller.config.low_pv_grace_s, 480)
        self.assertEqual(self.controller.solar_intelligence.config.base_grace_s, 480)
        self.assertEqual(state["policy_sources"]["low_pv_grace_s"], "runtime")
        self.assertEqual(state["policy_override_count"], 2)

        reset = self.controller.apply_runtime_policy(reset_keys=["low_pv_grace_s"], now=NOW)

        self.assertEqual(
            self.controller.config.low_pv_grace_s,
            self.config.low_pv_grace_s,
        )
        self.assertEqual(reset["policy_sources"]["low_pv_grace_s"], "deploy")
        self.assertEqual(self.controller.config.start_grid_assist_w, 1200)

    def test_runtime_policy_accepts_boolean_seasonal_switch(self) -> None:
        state = self.controller.apply_runtime_policy(set_values={"seasonal_adaptive_enabled": False}, now=NOW)

        self.assertFalse(self.controller.config.seasonal_adaptive_enabled)
        self.assertFalse(state["policy_effective"]["seasonal_adaptive_enabled"])
        self.assertEqual(state["policy_sources"]["seasonal_adaptive_enabled"], "runtime")

    def test_runtime_policy_update_is_atomic_on_cross_field_error(self) -> None:
        self.controller.apply_runtime_policy(set_values={"start_grid_assist_w": 1200}, now=NOW)
        before = dict(self.controller.runtime_policy_overrides)

        with self.assertRaises(ValueError):
            self.controller.apply_runtime_policy(set_values={"start_grid_assist_w": 3500}, now=NOW)

        self.assertEqual(self.controller.runtime_policy_overrides, before)
        self.assertEqual(self.controller.config.start_grid_assist_w, 1200)

    def test_legacy_runtime_grid_policy_is_migrated(self) -> None:
        migrated = migrate_runtime_policy_overrides(
            {
                "preferred_grid_assist_w": 1000,
                "normal_grid_assist_w": 1600,
                "absolute_grid_assist_w": 3200,
                "minimum_pv_capture_w": 1500,
                "seasonal_preferred_grid_assist_max_w": 1500,
                "seasonal_normal_grid_assist_max_w": 2400,
                "seasonal_low_envelope_w": 3500,
                "seasonal_high_envelope_w": 4500,
                "low_pv_grace_s": 480,
            }
        )

        self.assertEqual(
            migrated,
            {
                "start_grid_assist_w": 1600,
                "running_grid_assist_w": 3200,
                "seasonal_start_grid_assist_max_w": 2400,
                "low_pv_grace_s": 480,
            },
        )

    def test_runtime_policy_reset_all_restores_deploy_values(self) -> None:
        self.controller.apply_runtime_policy(
            set_values={
                "forecast_stale_s": 7200,
                "minimum_expected_capture_kwh": 0.8,
            },
            now=NOW,
        )

        state = self.controller.apply_runtime_policy(reset_all=True, now=NOW)

        self.assertEqual(self.controller.runtime_policy_overrides, {})
        self.assertEqual(
            self.controller.config.forecast_stale_s,
            self.config.forecast_stale_s,
        )
        self.assertEqual(state["policy_override_count"], 0)

    def test_runtime_policy_rejects_unknown_or_non_integral_values(self) -> None:
        with self.assertRaises(ValueError):
            self.controller.apply_runtime_policy(set_values={"unknown": 1}, now=NOW)
        with self.assertRaises(ValueError):
            self.controller.apply_runtime_policy(set_values={"low_pv_grace_s": 480.5}, now=NOW)
        with self.assertRaises(ValueError):
            self.controller.apply_runtime_policy(set_values={"seasonal_adaptive_enabled": 2}, now=NOW)
        with self.assertRaises(ValueError):
            self.controller.apply_runtime_policy(set_values={"seasonal_low_envelope_w": 4600}, now=NOW)

    def test_site_payload_requires_timezone_and_three_phases(self) -> None:
        with self.assertRaises(ValueError):
            SiteTelemetry.from_payload(
                {
                    "timestamp": "2026-09-21T10:00:00",
                    "grid_l1_w": 0,
                    "grid_l2_w": 0,
                    "grid_l3_w": 0,
                }
            )
