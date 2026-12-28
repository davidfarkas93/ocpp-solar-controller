"""Deterministic, side-effect-free controller for assisted EV charging.

The controller decides what should happen; the OCPP/MQTT bridge owns all I/O.
Grid power uses the EMMA convention: positive is import, negative is export.
"""

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from math import isfinite
from typing import Any

from .forecast_intelligence import (
    ForecastIntelligence,
    ForecastIntelligenceConfig,
    ForecastTelemetry,
)
from .solar_intelligence import (
    CloudEvent,
    SolarIntelligence,
    SolarIntelligenceConfig,
    SolarSample,
)


class ControllerMode(StrEnum):
    OFF = "Off"
    SOLAR = "Solar"
    ALWAYS = "Always"


class ControllerState(StrEnum):
    IDLE = "IDLE"
    WAITING_FOR_PV = "WAITING_FOR_PV"
    START_PENDING = "START_PENDING"
    CHARGING = "CHARGING"
    LOW_PV_GRACE = "LOW_PV_GRACE"
    STOP_PENDING = "STOP_PENDING"
    COOLDOWN = "COOLDOWN"
    CHARGE_NOW_ARMED = "CHARGE_NOW_ARMED"
    CHARGE_NOW = "CHARGE_NOW"
    TELEMETRY_HOLD = "TELEMETRY_HOLD"
    FAULT = "FAULT"
    DISCONNECTED = "DISCONNECTED"


class ActionKind(StrEnum):
    START = "start"
    STOP = "stop"
    SET_LIMIT = "set_limit"


class TransactionOwnership(StrEnum):
    SOLAR = "solar"
    ALWAYS = "always"
    CHARGE_NOW = "charge_now"
    EXTERNAL = "external"


@dataclass(frozen=True, slots=True)
class ControllerConfig:
    evaluation_interval_s: int = 10
    telemetry_stale_s: int = 30
    telemetry_stop_s: int = 300
    start_stability_s: int = 300
    start_confirmation_s: int = 300
    low_pv_grace_s: int = 420
    minimum_runtime_s: int = 900
    cooldown_s: int = 600
    limit_update_interval_s: int = 30
    limit_update_delta_w: int = 300
    solar_min_w: int = 4500
    solar_max_w: int = 5000
    candidate_step_w: int = 100
    start_grid_assist_w: int = 1500
    running_grid_assist_w: int = 3000
    seasonal_adaptive_enabled: bool = True
    seasonal_min_envelope_days: int = 3
    seasonal_operating_window_days: int = 21
    seasonal_operating_min_days: int = 7
    seasonal_operating_percentile_pct: int = 75
    seasonal_low_window_min: int = 180
    seasonal_high_window_min: int = 420
    seasonal_low_capture_kwh: float = 12.0
    seasonal_high_capture_kwh: float = 24.0
    seasonal_start_grid_assist_max_w: int = 2500
    pv_capture_tolerance_w: int = 150
    preferred_starts_per_day: int = 4
    hard_starts_per_day: int = 8
    max_starts_per_hour: int = 2
    charge_now_min_w: int = 4200
    charge_now_limit_w: int = 11000
    dynamic_grace_min_s: int = 240
    dynamic_grace_max_s: int = 900
    adaptive_start_min_s: int = 180
    adaptive_start_max_s: int = 600
    minimum_expected_window_min: int = 15
    minimum_expected_capture_kwh: float = 0.5
    timezone_name: str = "Europe/Budapest"
    forecast_enabled: bool = True
    forecast_stale_s: int = 90 * 60
    forecast_max_confidence_adjustment: int = 15
    forecast_max_grace_extension_s: int = 180
    forecast_max_grace_reduction_s: int = 120

    def solar_config(self) -> SolarIntelligenceConfig:
        return SolarIntelligenceConfig(
            base_grace_s=self.low_pv_grace_s,
            minimum_grace_s=self.dynamic_grace_min_s,
            maximum_grace_s=self.dynamic_grace_max_s,
            timezone_name=self.timezone_name,
        )

    def forecast_config(self) -> ForecastIntelligenceConfig:
        return ForecastIntelligenceConfig(
            enabled=self.forecast_enabled,
            stale_s=self.forecast_stale_s,
            maximum_confidence_adjustment=self.forecast_max_confidence_adjustment,
            maximum_grace_extension_s=self.forecast_max_grace_extension_s,
            maximum_grace_reduction_s=self.forecast_max_grace_reduction_s,
        )

    def __post_init__(self) -> None:
        if not 0 < self.solar_min_w <= self.solar_max_w <= self.charge_now_limit_w:
            raise ValueError("invalid controller charging-power range")
        if not 0 < self.charge_now_min_w <= self.charge_now_limit_w:
            raise ValueError("invalid Charge Now power range")
        if self.candidate_step_w <= 0:
            raise ValueError("candidate step must be positive")
        if not 0 <= self.start_grid_assist_w <= self.running_grid_assist_w:
            raise ValueError("invalid grid-assist policy")
        if self.seasonal_min_envelope_days < 1:
            raise ValueError("seasonal envelope requires at least one day")
        if not (1 <= self.seasonal_operating_min_days <= self.seasonal_operating_window_days <= 60):
            raise ValueError("invalid seasonal operating-curve day range")
        if not 50 <= self.seasonal_operating_percentile_pct <= 95:
            raise ValueError("invalid seasonal operating-curve percentile")
        if not 0 <= self.seasonal_low_window_min < self.seasonal_high_window_min:
            raise ValueError("invalid seasonal operating-window range")
        if not (0 <= self.seasonal_low_capture_kwh < self.seasonal_high_capture_kwh):
            raise ValueError("invalid seasonal capture range")
        if not (
            self.start_grid_assist_w <= self.seasonal_start_grid_assist_max_w <= self.running_grid_assist_w
        ):
            raise ValueError("invalid seasonal grid-assist range")
        if not (0 < self.dynamic_grace_min_s <= self.low_pv_grace_s <= self.dynamic_grace_max_s):
            raise ValueError("invalid dynamic grace range")
        if not 0 < self.adaptive_start_min_s <= self.adaptive_start_max_s:
            raise ValueError("invalid adaptive start-stability range")
        if not (self.adaptive_start_min_s <= self.start_stability_s <= self.adaptive_start_max_s):
            raise ValueError("base start stability must be within adaptive range")
        if self.minimum_runtime_s < 0 or self.cooldown_s < 0:
            raise ValueError("runtime and cooldown cannot be negative")
        if not (
            0 < self.preferred_starts_per_day <= self.hard_starts_per_day and self.max_starts_per_hour > 0
        ):
            raise ValueError("invalid automatic-start budget")
        if self.minimum_expected_window_min < 0 or self.minimum_expected_capture_kwh < 0:
            raise ValueError("expected-window policy cannot be negative")
        if self.forecast_stale_s <= 0:
            raise ValueError("forecast stale time must be positive")
        if not 0 <= self.forecast_max_confidence_adjustment <= 25:
            raise ValueError("forecast confidence adjustment must be 0..25")
        if self.forecast_max_grace_extension_s < 0 or self.forecast_max_grace_reduction_s < 0:
            raise ValueError("forecast grace adjustments cannot be negative")


@dataclass(frozen=True, slots=True)
class RuntimePolicySpec:
    minimum: float
    maximum: float
    step: float
    value_type: type[bool] | type[int] | type[float]
    name: str
    unit: str | None = None


RUNTIME_POLICY_SPECS = frozendict(
    {
        "start_stability_s": RuntimePolicySpec(60, 1800, 30, int, "Start Stability", "s"),
        "adaptive_start_min_s": RuntimePolicySpec(60, 900, 30, int, "Adaptive Start Minimum", "s"),
        "adaptive_start_max_s": RuntimePolicySpec(60, 1800, 30, int, "Adaptive Start Maximum", "s"),
        "low_pv_grace_s": RuntimePolicySpec(60, 1800, 30, int, "Base Low-PV Grace", "s"),
        "dynamic_grace_min_s": RuntimePolicySpec(60, 900, 30, int, "Dynamic Grace Minimum", "s"),
        "dynamic_grace_max_s": RuntimePolicySpec(60, 1800, 30, int, "Dynamic Grace Maximum", "s"),
        "minimum_runtime_s": RuntimePolicySpec(0, 7200, 60, int, "Minimum Session Runtime", "s"),
        "cooldown_s": RuntimePolicySpec(0, 7200, 60, int, "Restart Cooldown", "s"),
        "start_grid_assist_w": RuntimePolicySpec(0, 5000, 100, int, "Start Grid Assist", "W"),
        "running_grid_assist_w": RuntimePolicySpec(0, 5000, 100, int, "Running Grid Assist", "W"),
        "seasonal_adaptive_enabled": RuntimePolicySpec(0, 1, 1, bool, "Seasonal Adaptive Hybrid"),
        "seasonal_min_envelope_days": RuntimePolicySpec(1, 30, 1, int, "Seasonal Minimum Envelope Days", "d"),
        "seasonal_operating_window_days": RuntimePolicySpec(7, 60, 1, int, "Seasonal Operating Window", "d"),
        "seasonal_operating_min_days": RuntimePolicySpec(
            3, 30, 1, int, "Seasonal Operating Minimum Days", "d"
        ),
        "seasonal_operating_percentile_pct": RuntimePolicySpec(
            50, 95, 1, int, "Seasonal Operating Percentile", "%"
        ),
        "seasonal_low_window_min": RuntimePolicySpec(0, 720, 15, int, "Seasonal Low Useful Window", "min"),
        "seasonal_high_window_min": RuntimePolicySpec(15, 900, 15, int, "Seasonal High Useful Window", "min"),
        "seasonal_low_capture_kwh": RuntimePolicySpec(0, 50, 0.5, float, "Seasonal Low PV Capture", "kWh"),
        "seasonal_high_capture_kwh": RuntimePolicySpec(
            0.5, 80, 0.5, float, "Seasonal High PV Capture", "kWh"
        ),
        "seasonal_start_grid_assist_max_w": RuntimePolicySpec(
            0, 5000, 100, int, "Seasonal Start Grid Assist Maximum", "W"
        ),
        "preferred_starts_per_day": RuntimePolicySpec(1, 20, 1, int, "Preferred Starts Per Day"),
        "hard_starts_per_day": RuntimePolicySpec(1, 30, 1, int, "Hard Starts Per Day"),
        "max_starts_per_hour": RuntimePolicySpec(1, 10, 1, int, "Maximum Starts Per Hour"),
        "minimum_expected_window_min": RuntimePolicySpec(0, 180, 5, int, "Minimum Expected Window", "min"),
        "minimum_expected_capture_kwh": RuntimePolicySpec(
            0, 20, 0.1, float, "Minimum Expected PV Capture", "kWh"
        ),
        "forecast_stale_s": RuntimePolicySpec(300, 21600, 300, int, "Forecast Stale Time", "s"),
        "forecast_max_confidence_adjustment": RuntimePolicySpec(
            0, 25, 1, int, "Forecast Confidence Limit", "%"
        ),
        "forecast_max_grace_extension_s": RuntimePolicySpec(0, 600, 30, int, "Forecast Grace Extension", "s"),
        "forecast_max_grace_reduction_s": RuntimePolicySpec(0, 600, 30, int, "Forecast Grace Reduction", "s"),
    }
)


LEGACY_RUNTIME_POLICY_KEYS = {
    "preferred_grid_assist_w",
    "minimum_pv_capture_w",
    "seasonal_preferred_grid_assist_max_w",
    "seasonal_low_envelope_w",
    "seasonal_high_envelope_w",
}
LEGACY_RUNTIME_POLICY_RENAMES = frozendict(
    {
        "normal_grid_assist_w": "start_grid_assist_w",
        "absolute_grid_assist_w": "running_grid_assist_w",
        "seasonal_normal_grid_assist_max_w": "seasonal_start_grid_assist_max_w",
    }
)


def migrate_runtime_policy_overrides(
    values: dict[str, Any],
) -> dict[str, Any]:
    """Translate persisted pre-v0.10 policy keys and discard removed tiers."""
    migrated = {
        key: value
        for key, value in values.items()
        if key not in LEGACY_RUNTIME_POLICY_KEYS and key not in LEGACY_RUNTIME_POLICY_RENAMES
    }
    for old_key, new_key in LEGACY_RUNTIME_POLICY_RENAMES.items():
        if new_key not in migrated and old_key in values:
            migrated[new_key] = values[old_key]
    return migrated


@dataclass(frozen=True, slots=True)
class SiteTelemetry:
    observed_at: datetime
    grid_l1_w: float
    grid_l2_w: float
    grid_l3_w: float
    pv_power_w: float | None = None

    def __post_init__(self) -> None:
        values = (self.grid_l1_w, self.grid_l2_w, self.grid_l3_w)
        if any(not isfinite(value) or abs(value) > 100_000 for value in values):
            raise ValueError("grid phase power is outside the accepted range")
        if self.pv_power_w is not None and (
            not isfinite(self.pv_power_w) or not 0 <= self.pv_power_w <= 100_000
        ):
            raise ValueError("PV power is outside the accepted range")

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> SiteTelemetry:
        timestamp = payload.get("timestamp")
        if not isinstance(timestamp, str):
            raise ValueError("timestamp is required")
        try:
            observed_at = datetime.fromisoformat(timestamp)
        except ValueError as exc:
            raise ValueError("timestamp must be ISO 8601") from exc
        if observed_at.tzinfo is None:
            raise ValueError("timestamp must include a timezone")

        def required_number(key: str) -> float:
            value = payload.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{key} must be a number")
            number = float(value)
            if not isfinite(number):
                raise ValueError(f"{key} must be finite")
            return number

        pv_value = payload.get("pv_power_w")
        if pv_value is not None and (isinstance(pv_value, bool) or not isinstance(pv_value, (int, float))):
            raise ValueError("pv_power_w must be a number or null")
        if pv_value is not None and not isfinite(float(pv_value)):
            raise ValueError("pv_power_w must be finite")
        return cls(
            observed_at=observed_at.astimezone(UTC),
            grid_l1_w=required_number("grid_l1_w"),
            grid_l2_w=required_number("grid_l2_w"),
            grid_l3_w=required_number("grid_l3_w"),
            pv_power_w=float(pv_value) if pv_value is not None else None,
        )


@dataclass(frozen=True, slots=True)
class ChargerSnapshot:
    connected: bool
    status: str
    error_code: str
    transaction_active: bool
    active_transaction_id: int | None
    charging_power_w: float
    phase_power_w: tuple[float, float, float]
    charging_limit_w: int | None
    phase_voltage_v: tuple[float, float, float] = (0.0, 0.0, 0.0)
    active_phase_count: int = 0
    remote_start_status: str | None = None
    remote_stop_status: str | None = None
    charging_limit_status: str | None = None
    charging_limit_error: str | None = None
    last_stop_reason: str | None = None
    meter_timestamp: datetime | None = None
    total_energy_kwh: float | None = None


@dataclass(frozen=True, slots=True)
class ControllerAction:
    kind: ActionKind
    reason: str
    limit_w: int | None = None


class ChargingController:
    def __init__(
        self,
        config: ControllerConfig | None = None,
        mode: ControllerMode = ControllerMode.OFF,
    ) -> None:
        self.deploy_config = config or ControllerConfig()
        self.config = self.deploy_config
        self.runtime_policy_overrides: dict[str, bool | int | float] = {}
        self.policy_revision = 0
        self.policy_last_error: str | None = None
        self.mode = mode
        self.state = ControllerState.IDLE
        self.reason = "Controller is off"
        self.telemetry: SiteTelemetry | None = None
        self.opportunity_since: datetime | None = None
        self.start_requested_at: datetime | None = None
        self.stop_requested = False
        self.pending_stop_reason: str | None = None
        self.resume_mode_after_unplug: ControllerMode | None = None
        self.transaction_seen_at: datetime | None = None
        self.low_pv_since: datetime | None = None
        self.telemetry_hold_since: datetime | None = None
        self.cooldown_until: datetime | None = None
        self.last_limit_sent_at: datetime | None = None
        self.last_requested_limit_w: int | None = None
        self.force_charge_now_limit_update = False
        self.start_history: list[datetime] = []
        self.target_power_w: int | None = None
        self.estimated_pv_capture_w: int | None = None
        self.estimated_grid_assist_w: int | None = None
        self.estimated_pv_share_pct: float | None = None
        self.candidate_rejection_reason_code = "PV_INSUFFICIENT"
        self.actual_pv_to_ev_w: int | None = None
        self.actual_grid_to_ev_w: int | None = None
        self.actual_pv_share_pct: float | None = None
        self.actual_grid_phase_w: tuple[int, int, int] | None = None
        self.start_confidence = 0
        self.intent = "WAIT"
        self.reason_code = "CONTROLLER_OFF"
        self.next_intent: str | None = None
        self.next_action_at: datetime | None = None
        self.transaction_ownership: TransactionOwnership | None = None
        self.pending_ownership: TransactionOwnership | None = None
        self.last_transaction_id: int | None = None
        self.previous_transaction_active = False
        self.phase_fault_samples = 0
        self.emma_low_samples = 0
        self.emma_recovery_samples = 0
        self.emma_limiting = False
        self.charge_now_power_w = self.config.charge_now_limit_w
        self.charge_now_duration_s: int | None = None
        self.charge_now_armed_at: datetime | None = None
        self.charge_now_started_at: datetime | None = None
        self.charge_now_expires_at: datetime | None = None
        self.charge_now_return_mode: ControllerMode | None = None
        self.charge_now_stop_on_return = False
        self.charge_now_stop_on_return_until: datetime | None = None
        self.charge_now_events: list[dict[str, Any]] = []
        self.ocpp_actual_ratio = 1.0
        self.last_calibration_meter_timestamp: datetime | None = None
        self.solar_intelligence = SolarIntelligence(self.config.solar_config())
        self.seasonal_operating_curve_w: dict[int, float] = {}
        self.seasonal_operating_days = 0
        self.solar_metrics = self.solar_intelligence.snapshot(datetime.now(UTC), self._minimum_useful_pv_w())
        self.expected_pv_capture_kwh: float | None = None
        self.dynamic_grace_s = self.config.low_pv_grace_s
        self.base_start_confidence = 0
        self.forecast_intelligence = ForecastIntelligence(self.config.forecast_config())
        self.forecast_metrics = self.forecast_intelligence.snapshot(
            datetime.now(UTC),
            None,
            self.dynamic_grace_s,
            self.config.dynamic_grace_min_s,
            self.config.dynamic_grace_max_s,
        )
        self.forecast_error: str | None = None
        self.local_expected_pv_capture_kwh: float | None = None
        self.readiness_candidate_available = False
        self.readiness_reason = "Solar readiness has not been evaluated"

    def apply_runtime_policy(
        self,
        set_values: dict[str, Any] | None = None,
        reset_keys: list[str] | None = None,
        reset_all: bool = False,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        candidate = {} if reset_all else dict(self.runtime_policy_overrides)
        for key in reset_keys or []:
            if key not in RUNTIME_POLICY_SPECS:
                raise ValueError(f"unknown runtime policy key: {key}")
            candidate.pop(key, None)
        for key, value in (set_values or {}).items():
            spec = RUNTIME_POLICY_SPECS.get(key)
            if spec is None:
                raise ValueError(f"unknown runtime policy key: {key}")
            candidate[key] = self._coerce_policy_value(key, value, spec)
        effective = replace(self.deploy_config, **candidate)
        changed = candidate != self.runtime_policy_overrides
        self.runtime_policy_overrides = candidate
        self.config = effective
        self.policy_last_error = None
        if changed:
            self.policy_revision += 1
        self._sync_runtime_policy(now or datetime.now(UTC))
        return self.policy_snapshot()

    def reject_runtime_policy(self, error: str) -> None:
        self.policy_last_error = error

    def policy_snapshot(self) -> dict[str, Any]:
        deploy = {key: getattr(self.deploy_config, key) for key in RUNTIME_POLICY_SPECS}
        effective = {key: getattr(self.config, key) for key in RUNTIME_POLICY_SPECS}
        return {
            "policy_deploy": deploy,
            "policy_effective": effective,
            "policy_overrides": dict(self.runtime_policy_overrides),
            "policy_sources": {
                key: "runtime" if key in self.runtime_policy_overrides else "deploy"
                for key in RUNTIME_POLICY_SPECS
            },
            "policy_override_count": len(self.runtime_policy_overrides),
            "policy_revision": self.policy_revision,
            "policy_last_error": self.policy_last_error,
        }

    @staticmethod
    def _coerce_policy_value(key: str, value: Any, spec: RuntimePolicySpec) -> bool | int | float:
        if spec.value_type is bool:
            if isinstance(value, bool):
                return value
            if isinstance(value, (int, float)) and value in {0, 1}:
                return bool(value)
            raise ValueError(f"{key} must be boolean")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{key} must be numeric")
        number = float(value)
        if not isfinite(number) or not spec.minimum <= number <= spec.maximum:
            raise ValueError(f"{key} must be between {spec.minimum:g} and {spec.maximum:g}")
        if spec.value_type is int:
            if not number.is_integer():
                raise ValueError(f"{key} must be an integer")
            return int(number)
        return round(number, 3)

    def _sync_runtime_policy(self, now: datetime) -> None:
        self.solar_intelligence.config = self.config.solar_config()
        self.forecast_intelligence.config = self.config.forecast_config()
        self.solar_metrics = self.solar_intelligence.snapshot(now, self._minimum_useful_pv_w())
        self._update_forecast_metrics(now)

    def set_mode(self, mode: ControllerMode, now: datetime) -> bool:
        previous_mode = self.mode
        # An explicit base-mode selection supersedes a temporary stop latch.
        self.resume_mode_after_unplug = None
        self.mode = mode
        if self.charge_now_override_active:
            self.charge_now_return_mode = mode
            self._prune_start_history(now)
            return previous_mode != mode
        if self.transaction_ownership in {
            TransactionOwnership.SOLAR,
            TransactionOwnership.ALWAYS,
        }:
            if mode == ControllerMode.SOLAR:
                self.transaction_ownership = TransactionOwnership.SOLAR
            elif mode == ControllerMode.ALWAYS:
                self.transaction_ownership = TransactionOwnership.ALWAYS
        self.opportunity_since = None
        self.low_pv_since = None
        self.start_requested_at = None
        self.next_intent = None
        self.next_action_at = None
        if mode == ControllerMode.OFF:
            self.stop_requested = False
            self.state = ControllerState.IDLE
            self.reason = "Controller is off; existing transactions are left unchanged"
            self.reason_code = "CONTROLLER_OFF"
            self.intent = "WAIT"
        elif mode == ControllerMode.SOLAR:
            self.last_requested_limit_w = None
            self.last_limit_sent_at = None
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = "Waiting for fresh site telemetry"
            self.reason_code = "TELEMETRY_STALE"
            self.intent = "WAIT"
        else:
            self.last_requested_limit_w = None
            self.last_limit_sent_at = None
            self.state = ControllerState.IDLE
            self.reason = "Always mode waiting for a vehicle"
            self.reason_code = "ALWAYS_WAITING"
            self.intent = "WAIT"
        self._prune_start_history(now)
        return previous_mode != mode

    @property
    def charge_now_override_active(self) -> bool:
        return self.charge_now_armed_at is not None or self.charge_now_started_at is not None

    def arm_charge_now(self, now: datetime) -> bool:
        """Arm Charge Now without starting its duration timer.

        Repeated start commands are deliberately ignored while an armed or
        physically confirmed Charge Now request already exists.
        """
        if self.charge_now_override_active:
            return False
        self.opportunity_since = None
        self.low_pv_since = None
        self.start_requested_at = None
        self.next_intent = None
        self.next_action_at = None
        self.charge_now_armed_at = now.astimezone(UTC)
        self.charge_now_started_at = None
        self.charge_now_expires_at = None
        self.charge_now_return_mode = self.mode
        self.charge_now_stop_on_return = False
        self.state = ControllerState.CHARGE_NOW_ARMED
        self.reason = "Charge Now armed; waiting for a vehicle"
        self.reason_code = "CHARGE_NOW_ARMED"
        self.intent = "CHARGE_NOW"
        self._prune_start_history(now)
        return True

    def return_to_automatic(self, now: datetime) -> ControllerMode:
        """End Charge Now and restore its persistent base mode."""
        return_mode = self.charge_now_return_mode or self.mode
        self.mode = return_mode
        charge_now_request_pending = (
            self.transaction_ownership == TransactionOwnership.CHARGE_NOW
            or self.pending_ownership == TransactionOwnership.CHARGE_NOW
            or self.start_requested_at is not None
        )
        if self.transaction_ownership == TransactionOwnership.CHARGE_NOW:
            if return_mode == ControllerMode.SOLAR:
                self.transaction_ownership = TransactionOwnership.SOLAR
            elif return_mode == ControllerMode.ALWAYS:
                self.transaction_ownership = TransactionOwnership.ALWAYS
            else:
                self.charge_now_stop_on_return = True
        elif return_mode == ControllerMode.OFF and charge_now_request_pending:
            self.charge_now_stop_on_return = True
        if self.charge_now_stop_on_return:
            self.charge_now_stop_on_return_until = now.astimezone(UTC) + timedelta(
                seconds=self.config.start_confirmation_s
            )
        self._clear_charge_now_lifecycle()
        self.opportunity_since = None
        self.low_pv_since = None
        if return_mode == ControllerMode.OFF:
            self.start_requested_at = None
            self.pending_ownership = None
        elif self.start_requested_at is not None:
            self.pending_ownership = (
                TransactionOwnership.SOLAR
                if return_mode == ControllerMode.SOLAR
                else TransactionOwnership.ALWAYS
            )
        else:
            self.pending_ownership = None
        self.next_intent = None
        self.next_action_at = None
        self.last_requested_limit_w = None
        self.last_limit_sent_at = None
        self.state = (
            ControllerState.WAITING_FOR_PV if return_mode == ControllerMode.SOLAR else ControllerState.IDLE
        )
        self.reason = f"Charge Now returned to {return_mode.value}"
        self.reason_code = "CHARGE_NOW_RETURNED_TO_BASE"
        self.intent = "WAIT"
        self._prune_start_history(now)
        return return_mode

    def _clear_charge_now_lifecycle(self) -> None:
        self.charge_now_armed_at = None
        self.charge_now_started_at = None
        self.charge_now_expires_at = None
        self.charge_now_return_mode = None

    def set_charge_now_power(self, power_w: int) -> None:
        if not (self.config.charge_now_min_w <= power_w <= self.config.charge_now_limit_w):
            raise ValueError("Charge Now power is outside the configured range")
        changed = power_w != self.charge_now_power_w
        self.charge_now_power_w = power_w
        if changed and self.charge_now_started_at is not None:
            self.force_charge_now_limit_update = True

    def set_charge_now_duration(self, duration_s: int | None, now: datetime | None = None) -> bool:
        if duration_s is not None and duration_s <= 0:
            raise ValueError("Charge Now duration must be positive")
        self.charge_now_duration_s = duration_s
        if self.charge_now_started_at is None:
            self.charge_now_expires_at = None
            return False
        self.charge_now_expires_at = (
            self.charge_now_started_at + timedelta(seconds=duration_s) if duration_s is not None else None
        )
        current = (now or datetime.now(UTC)).astimezone(UTC)
        if self.charge_now_expires_at is not None and current >= self.charge_now_expires_at:
            self._record_charge_now_expiry(current)
            self.return_to_automatic(current)
            self.reason_code = "CHARGE_NOW_EXPIRED"
            self.reason = "Charge Now duration was shortened past expiry"
            return True
        return False

    def drain_charge_now_events(self) -> list[dict[str, Any]]:
        events = list(self.charge_now_events)
        self.charge_now_events.clear()
        return events

    def _record_charge_now_expiry(self, now: datetime) -> None:
        transaction_id = self.last_transaction_id
        self.charge_now_events.extend(
            [
                {
                    "timestamp": now.astimezone(UTC).isoformat(),
                    "event": "charge_now_expired",
                    "transaction_id": transaction_id,
                },
                {
                    "timestamp": now.astimezone(UTC).isoformat(),
                    "event": "charge_now_returned_to_automatic",
                    "transaction_id": transaction_id,
                    "automatic": True,
                    "return_mode": (self.charge_now_return_mode or self.mode).value,
                },
            ]
        )

    def note_manual_stop(self, now: datetime) -> None:
        """Stop the current plug-in cycle without losing the persistent mode."""
        self._clear_charge_now_lifecycle()
        self.charge_now_stop_on_return = False
        self.charge_now_stop_on_return_until = None
        self._suspend_until_unplug(now)
        self.cooldown_until = now.astimezone(UTC) + timedelta(seconds=self.config.cooldown_s)

    def restore_runtime(self, value: dict[str, Any]) -> None:
        stored_mode = value.get("base_mode", value.get("mode", ControllerMode.OFF.value))
        legacy_charge_now = stored_mode == "Charge now"
        try:
            self.mode = ControllerMode.SOLAR if legacy_charge_now else ControllerMode(stored_mode)
        except ValueError:
            self.mode = ControllerMode.OFF
        resume_mode = value.get("resume_mode_after_unplug")
        try:
            self.resume_mode_after_unplug = ControllerMode(resume_mode) if resume_mode else None
        except ValueError:
            self.resume_mode_after_unplug = None
        self.charge_now_power_w = min(
            self.config.charge_now_limit_w,
            max(
                self.config.charge_now_min_w,
                int(value.get("charge_now_power_w", self.config.charge_now_limit_w)),
            ),
        )
        duration = value.get("charge_now_duration_s")
        self.charge_now_duration_s = int(duration) if duration is not None else None
        self.start_history = [
            parsed
            for item in value.get("start_history", [])
            if (parsed := self._parse_datetime(item)) is not None
        ]
        self.cooldown_until = self._parse_datetime(value.get("cooldown_until"))
        self.charge_now_expires_at = self._parse_datetime(value.get("charge_now_expires_at"))
        self.charge_now_armed_at = self._parse_datetime(value.get("charge_now_armed_at"))
        self.charge_now_started_at = self._parse_datetime(value.get("charge_now_started_at"))
        return_mode = value.get("charge_now_return_mode")
        try:
            self.charge_now_return_mode = ControllerMode(return_mode) if return_mode else None
        except ValueError:
            self.charge_now_return_mode = None
        self.charge_now_stop_on_return = bool(value.get("charge_now_stop_on_return", False))
        self.charge_now_stop_on_return_until = self._parse_datetime(
            value.get("charge_now_stop_on_return_until")
        )
        ratio = value.get("ocpp_actual_ratio")
        if isinstance(ratio, (int, float)) and 0.5 <= float(ratio) <= 1.1:
            self.ocpp_actual_ratio = float(ratio)
        ownership = value.get("transaction_ownership")
        try:
            self.transaction_ownership = TransactionOwnership(ownership) if ownership else None
        except ValueError:
            self.transaction_ownership = None
        transaction_id = value.get("last_transaction_id")
        self.last_transaction_id = int(transaction_id) if isinstance(transaction_id, int) else None
        pending_ownership = value.get("pending_ownership")
        try:
            self.pending_ownership = TransactionOwnership(pending_ownership) if pending_ownership else None
        except ValueError:
            self.pending_ownership = None
        self.start_requested_at = self._parse_datetime(value.get("start_requested_at"))
        now = datetime.now(UTC)
        if legacy_charge_now or self.charge_now_override_active:
            # Migrate the pre-lifecycle runtime format. A future legacy expiry
            # represents a running request; a request without an expiry is
            # conservatively restored as armed and consumes no duration.
            if (
                self.charge_now_started_at is None
                and self.charge_now_expires_at is not None
                and self.charge_now_duration_s is not None
            ):
                self.charge_now_started_at = self.charge_now_expires_at - timedelta(
                    seconds=self.charge_now_duration_s
                )
            if self.charge_now_armed_at is None and self.charge_now_started_at is None:
                self.charge_now_armed_at = now
            if self.charge_now_return_mode is None:
                self.charge_now_return_mode = self.mode
            if self.charge_now_expires_at is not None and now >= self.charge_now_expires_at:
                self.return_to_automatic(now)
                self.reason_code = "CHARGE_NOW_EXPIRED"
                self.reason = "Stored Charge Now duration already expired"
        # OCPP requests in flight cannot survive a process restart. Re-evaluate
        # and issue a fresh idempotent stop if it is still required.
        self.stop_requested = False
        self.pending_stop_reason = None

    def export_runtime(self) -> dict[str, Any]:
        return {
            "base_mode": self.mode.value,
            "mode": self.mode.value,
            "resume_mode_after_unplug": (
                self.resume_mode_after_unplug.value if self.resume_mode_after_unplug is not None else None
            ),
            "charge_now_power_w": self.charge_now_power_w,
            "charge_now_duration_s": self.charge_now_duration_s,
            "charge_now_armed_at": self._iso(self.charge_now_armed_at),
            "charge_now_started_at": self._iso(self.charge_now_started_at),
            "charge_now_expires_at": self._iso(self.charge_now_expires_at),
            "charge_now_return_mode": (
                self.charge_now_return_mode.value if self.charge_now_return_mode is not None else None
            ),
            "charge_now_stop_on_return": self.charge_now_stop_on_return,
            "charge_now_stop_on_return_until": self._iso(self.charge_now_stop_on_return_until),
            "cooldown_until": self._iso(self.cooldown_until),
            "start_history": [self._iso(item) for item in self.start_history],
            "ocpp_actual_ratio": round(self.ocpp_actual_ratio, 5),
            "transaction_ownership": (
                self.transaction_ownership.value if self.transaction_ownership is not None else None
            ),
            "last_transaction_id": self.last_transaction_id,
            "pending_ownership": (
                self.pending_ownership.value if self.pending_ownership is not None else None
            ),
            "start_requested_at": self._iso(self.start_requested_at),
            "stop_requested": self.stop_requested,
        }

    def update_telemetry(self, telemetry: SiteTelemetry) -> bool:
        if self.telemetry is None or telemetry.observed_at > self.telemetry.observed_at:
            self.telemetry = telemetry
            if telemetry.pv_power_w is not None:
                self.solar_intelligence.observe(telemetry.observed_at, telemetry.pv_power_w)
                self.solar_metrics = self.solar_intelligence.snapshot(
                    telemetry.observed_at, self._minimum_useful_pv_w()
                )
                self.dynamic_grace_s = int(
                    self.solar_metrics.get("dynamic_grace_s") or self.config.low_pv_grace_s
                )
            return True
        return False

    def restore_solar_samples(self, samples: list[SolarSample]) -> None:
        self.solar_intelligence.restore_samples(samples)

    def set_solar_envelope(self, envelope_w: dict[int, float], days: int) -> None:
        self.solar_intelligence.set_envelope(envelope_w, days)
        if self.telemetry is not None and self.telemetry.pv_power_w is not None:
            self.solar_metrics = self.solar_intelligence.snapshot(
                self.telemetry.observed_at, self._minimum_useful_pv_w()
            )
            self.dynamic_grace_s = int(
                self.solar_metrics.get("dynamic_grace_s") or self.config.low_pv_grace_s
            )

    def set_seasonal_operating_curve(self, curve_w: dict[int, float], days: int) -> None:
        self.seasonal_operating_curve_w = {
            int(bucket): max(0.0, float(power)) for bucket, power in curve_w.items() if 0 <= int(bucket) < 96
        }
        self.seasonal_operating_days = max(0, int(days))

    def drain_solar_events(self) -> list[CloudEvent]:
        return self.solar_intelligence.drain_events()

    def update_forecast(self, forecast: ForecastTelemetry) -> bool:
        if not self.forecast_intelligence.update(forecast):
            return False
        self.forecast_error = None
        self._update_forecast_metrics(forecast.observed_at)
        return True

    def invalidate_forecast(self, error: str, now: datetime) -> None:
        self.forecast_intelligence.clear()
        self.forecast_error = error
        self._update_forecast_metrics(now)

    def evaluate(self, now: datetime, charger: ChargerSnapshot) -> list[ControllerAction]:
        now = now.astimezone(UTC)
        self._prune_start_history(now)
        self._observe_transaction_transition(now, charger)
        self._resume_after_unplug(charger)
        self._observe_command_results(charger)
        self._update_actual_attribution(now, charger)
        cleanup_actions = self._unconfirmed_start_cleanup(now, charger)
        if cleanup_actions is not None:
            return cleanup_actions
        if self.reason_code in {"OCPP_START_FAILED", "OCPP_STOP_FAILED"}:
            return []
        if not charger.connected:
            self.state = ControllerState.DISCONNECTED
            self.reason = "OCPP charger is disconnected"
            return []
        if charger.error_code not in {"", "NoError"} or charger.status == "Faulted":
            if charger.error_code == "ConnectorLockFailure":
                if not charger.transaction_active:
                    self._suspend_until_unplug(now)
                self.state = ControllerState.FAULT
                self.reason_code = "CONNECTOR_LOCK_FAILURE"
                self.reason = "Connector lock failed; automatic restart is inhibited until vehicle unplug"
                self.intent = "WAIT"
                self.next_intent = None
                self.next_action_at = None
                return []
            self.state = ControllerState.FAULT
            self.reason_code = "CHARGER_FAULT"
            self.reason = f"Charger fault: {charger.error_code or charger.status}"
            return []
        self._update_solar_readiness_opportunity(now, charger)
        if self.charge_now_override_active:
            return self._evaluate_charge_now(now, charger)
        if self.charge_now_stop_on_return:
            if charger.transaction_active:
                return self._stop("controller_charge_now_returned_to_off")
            if (
                self.charge_now_stop_on_return_until is not None
                and now < self.charge_now_stop_on_return_until
            ):
                self.state = ControllerState.STOP_PENDING
                self.reason = "Waiting to stop a pending Charge Now transaction"
                self.reason_code = "CHARGE_NOW_RETURNED_TO_OFF"
                self.intent = "STOP"
                return []
            self.charge_now_stop_on_return = False
            self.charge_now_stop_on_return_until = None
        if self.mode == ControllerMode.OFF:
            self.state = ControllerState.IDLE
            if self.resume_mode_after_unplug is not None:
                self.reason = "Charging stopped; waiting for vehicle unplug"
                self.reason_code = "WAITING_FOR_UNPLUG"
            else:
                self.reason = "Controller is off; existing transactions are left unchanged"
                self.reason_code = "CONTROLLER_OFF"
            self.intent = "WAIT"
            return []
        return self._evaluate_base_mode(now, charger)

    def _unconfirmed_start_cleanup(
        self, now: datetime, charger: ChargerSnapshot
    ) -> list[ControllerAction] | None:
        """Stop a transaction that never became a physical charge.

        The bridge and controller share the same confirmation timeout.  The
        bridge may therefore report the RemoteStart as failed immediately
        before this evaluation.  An existing transaction must still be
        cleaned up instead of being hidden behind the generic FAULT return.
        """
        if (
            self.start_requested_at is None
            or not charger.transaction_active
            or charger.active_transaction_id is None
            or charger.status == "Charging"
            or charger.charging_power_w >= 100
            or (now - self.start_requested_at).total_seconds() < self.config.start_confirmation_s
        ):
            return None
        self.reason_code = "START_CONFIRMATION_TIMEOUT"
        return self._stop("controller_start_confirmation_timeout")

    def _evaluate_base_mode(self, now: datetime, charger: ChargerSnapshot) -> list[ControllerAction]:
        if self.mode == ControllerMode.OFF:
            self.state = ControllerState.IDLE
            self.reason = "Controller is off; existing transactions are left unchanged"
            self.reason_code = "CONTROLLER_OFF"
            self.intent = "WAIT"
            return []
        if self.mode == ControllerMode.ALWAYS:
            return self._evaluate_always(now, charger)
        return self._evaluate_solar(now, charger)

    def _evaluate_charge_now(self, now: datetime, charger: ChargerSnapshot) -> list[ControllerAction]:
        if self.charge_now_expires_at is not None and now >= self.charge_now_expires_at:
            self._record_charge_now_expiry(now)
            return_mode = self.return_to_automatic(now)
            self.reason = f"Charge Now expired; returning to {return_mode.value}"
            self.reason_code = "CHARGE_NOW_EXPIRED"
            if return_mode == ControllerMode.OFF and charger.transaction_active:
                return self._stop("controller_charge_now_expired")
            return self._evaluate_base_mode(now, charger)
        if charger.transaction_active:
            self.transaction_ownership = TransactionOwnership.CHARGE_NOW
            if charger.active_transaction_id is None:
                self.state = ControllerState.START_PENDING
                self.reason = "Transaction exists; waiting for a valid transaction ID"
                return []
            if self.start_requested_at is not None and not (
                charger.status == "Charging" or charger.charging_power_w >= 100
            ):
                waiting = int((now - self.start_requested_at).total_seconds())
                if waiting < self.config.start_confirmation_s:
                    self.state = ControllerState.START_PENDING
                    self.reason = "Transaction exists; waiting for Charging status or measured power"
                    return []
                return self._stop("controller_start_confirmation_timeout")
            physically_confirmed = charger.status == "Charging" or charger.charging_power_w >= 100
            if not physically_confirmed:
                self.state = ControllerState.START_PENDING
                self.reason = "Transaction exists; waiting for Charging status or measured power"
                return []
            if self.charge_now_started_at is None:
                self.charge_now_started_at = now
                self.charge_now_expires_at = (
                    now + timedelta(seconds=self.charge_now_duration_s)
                    if self.charge_now_duration_s is not None
                    else None
                )
                self.charge_now_events.append(
                    {
                        "timestamp": now.astimezone(UTC).isoformat(),
                        "event": "charge_now_started",
                        "transaction_id": charger.active_transaction_id,
                        "started_at": now.astimezone(UTC).isoformat(),
                        "expires_at": self._iso(self.charge_now_expires_at),
                        "power_w": self.charge_now_power_w,
                    }
                )
            self.state = ControllerState.CHARGE_NOW
            self.reason = "Charge Now transaction is active"
            self.reason_code = "CHARGE_NOW_REQUESTED"
            self.intent = "CHARGE_NOW"
            self._record_transaction_seen(now)
            self._update_emma_limiting(charger)
            self._update_calibration(charger)
            self.target_power_w = self.charge_now_power_w
            actions = self._limit_action(
                now,
                charger,
                self.charge_now_power_w,
                force=self.force_charge_now_limit_update,
            )
            if self.force_charge_now_limit_update:
                expected_limit = self._ocpp_limit_for_actual(self.charge_now_power_w)
                if actions or charger.charging_limit_w == expected_limit:
                    self.force_charge_now_limit_update = False
            return actions
        if self.charge_now_started_at is not None:
            self.charge_now_events.append(
                {
                    "timestamp": now.astimezone(UTC).isoformat(),
                    "event": "charge_now_returned_to_automatic",
                    "transaction_id": self.last_transaction_id,
                    "automatic": True,
                    "reason": "transaction_ended",
                    "return_mode": (self.charge_now_return_mode or self.mode).value,
                }
            )
            return_mode = self.return_to_automatic(now)
            self.reason = f"Charge Now transaction ended; returning to {return_mode.value}"
            self.reason_code = "CHARGE_NOW_COMPLETED"
            if return_mode == ControllerMode.OFF:
                self.charge_now_stop_on_return = False
                return []
            return self._evaluate_base_mode(now, charger)
        if charger.status != "Preparing":
            self.state = ControllerState.CHARGE_NOW_ARMED
            self.reason = f"Charge Now waiting for plugged-in vehicle ({charger.status})"
            self.reason_code = "CHARGE_NOW_ARMED"
            return []
        if self.start_requested_at is not None:
            waiting = int((now - self.start_requested_at).total_seconds())
            if waiting < self.config.start_confirmation_s:
                self.state = ControllerState.START_PENDING
                self.reason = "Waiting for Charge Now to create a transaction"
            else:
                self.state = ControllerState.FAULT
                self.reason = "Charge Now did not create a confirmed transaction"
            return []
        return self._start(now, "controller_charge_now")

    def _evaluate_always(self, now: datetime, charger: ChargerSnapshot) -> list[ControllerAction]:
        if charger.transaction_active:
            if charger.active_transaction_id is None:
                self.state = ControllerState.START_PENDING
                self.reason = "Transaction exists; waiting for a valid transaction ID"
                return []
            if self.transaction_ownership != TransactionOwnership.ALWAYS:
                self.state = ControllerState.CHARGING
                self.intent = "HOLD"
                self.reason_code = "EXTERNAL_TRANSACTION"
                self.reason = "External transaction is active; Always will not adopt it"
                return []
            if self.start_requested_at is not None and not (
                charger.status == "Charging" or charger.charging_power_w >= 100
            ):
                waiting = int((now - self.start_requested_at).total_seconds())
                if waiting < self.config.start_confirmation_s:
                    self.state = ControllerState.START_PENDING
                    self.reason = "Always transaction exists; waiting for Charging status or measured power"
                    return []
                return self._stop("controller_start_confirmation_timeout")
            self.state = ControllerState.CHARGING
            self.reason = "Always transaction is active"
            self.reason_code = "ALWAYS_CHARGING"
            self.intent = "CHARGE"
            self._record_transaction_seen(now)
            self._update_emma_limiting(charger)
            self._update_calibration(charger)
            self.target_power_w = self.config.charge_now_limit_w
            return self._limit_action(now, charger, self.config.charge_now_limit_w)
        if self.cooldown_until is not None and now < self.cooldown_until:
            self.state = ControllerState.COOLDOWN
            self.reason = "Always mode restart cooldown is active"
            self.reason_code = "COOLDOWN_ACTIVE"
            self.intent = "WAIT"
            self.next_action_at = self.cooldown_until
            return []
        if self.start_requested_at is not None:
            waiting = int((now - self.start_requested_at).total_seconds())
            if waiting < self.config.start_confirmation_s:
                self.state = ControllerState.START_PENDING
                self.reason = "Waiting for Always charging transaction"
            else:
                self.state = ControllerState.FAULT
                self.reason = "Always start did not create a confirmed transaction"
            return []
        if charger.status != "Preparing":
            self.state = ControllerState.IDLE
            self.reason = f"Always mode waiting for vehicle ({charger.status})"
            self.reason_code = "ALWAYS_WAITING"
            self.intent = "WAIT"
            return []
        return self._start(now, "controller_always")

    def _evaluate_solar(self, now: datetime, charger: ChargerSnapshot) -> list[ControllerAction]:
        if (
            charger.transaction_active
            and self.transaction_ownership == TransactionOwnership.SOLAR
            and self.start_requested_at is not None
            and not (charger.status == "Charging" or charger.charging_power_w >= 100)
        ):
            waiting = int((now - self.start_requested_at).total_seconds())
            if waiting < self.config.start_confirmation_s:
                self.state = ControllerState.START_PENDING
                self.reason = "Transaction exists; waiting for Charging status or measured power"
                return []
            return self._stop("controller_start_confirmation_timeout")

        telemetry_age = self._telemetry_age(now)
        if telemetry_age is None or telemetry_age > self.config.telemetry_stale_s:
            if self.telemetry_hold_since is None:
                self.telemetry_hold_since = now
            self.state = ControllerState.TELEMETRY_HOLD
            self.reason = "Site telemetry is missing or stale; power will not be increased"
            self.target_power_w = None
            self.intent = "HOLD"
            self.reason_code = "TELEMETRY_STALE"
            if charger.transaction_active:
                self._record_transaction_seen(now)
            if (
                charger.transaction_active
                and self.transaction_ownership == TransactionOwnership.SOLAR
                and (now - self.telemetry_hold_since).total_seconds() > self.config.telemetry_stop_s
                and self._minimum_runtime_elapsed(now)
            ):
                return self._stop("controller_telemetry_timeout")
            return []
        self.telemetry_hold_since = None

        candidate = self._select_candidate(charger)
        self._update_local_intelligence(now, candidate)
        if charger.transaction_active:
            if self.transaction_ownership != TransactionOwnership.SOLAR:
                self.state = ControllerState.CHARGING
                self.intent = "HOLD"
                self.reason_code = "EXTERNAL_TRANSACTION"
                self.reason = "External transaction is active; Solar controller will not adopt it"
                return []
            if charger.active_transaction_id is None:
                self.state = ControllerState.START_PENDING
                self.reason = "Transaction exists; waiting for a valid transaction ID"
                return []
            self._record_transaction_seen(now)
            self._update_emma_limiting(charger)
            self._update_calibration(charger)
            if charger.charging_power_w >= 500 and charger.active_phase_count != 3:
                self.phase_fault_samples += 1
            else:
                self.phase_fault_samples = 0
            if self.phase_fault_samples >= 3:
                self.reason_code = "UNEXPECTED_PHASE_MODE"
                return self._stop("controller_unexpected_phase_mode")
            if candidate is None:
                if self.low_pv_since is None:
                    self.low_pv_since = now
                self.state = ControllerState.LOW_PV_GRACE
                elapsed = int((now - self.low_pv_since).total_seconds())
                if self.solar_metrics.get("cloud_drop_active") or (
                    self.solar_metrics.get("cloud_volatility") == "high"
                    and self.solar_metrics.get("pv_recovery_count_30m", 0) > 0
                ):
                    self.reason_code = "PV_TEMPORARY_DROP"
                    median_recovery = self.solar_metrics.get("median_recovery_s")
                    recovery_text = (
                        f"; median recovery {median_recovery}s" if median_recovery is not None else ""
                    )
                    self.reason = (
                        f"Likely temporary PV drop; grace {elapsed}/{self.dynamic_grace_s}s{recovery_text}"
                    )
                else:
                    self.reason = f"PV opportunity below policy; grace {elapsed}/{self.dynamic_grace_s}s"
                    self.reason_code = self.candidate_rejection_reason_code
                self.intent = "HOLD_MINIMUM"
                self.next_intent = "STOP"
                grace_end = self.low_pv_since + timedelta(seconds=self.dynamic_grace_s)
                minimum_runtime_end = (
                    self.transaction_seen_at + timedelta(seconds=self.config.minimum_runtime_s)
                    if self.transaction_seen_at is not None
                    else grace_end
                )
                self.next_action_at = max(grace_end, minimum_runtime_end)
                if elapsed >= self.dynamic_grace_s and self._minimum_runtime_elapsed(now):
                    return self._stop("controller_low_pv")
                return self._limit_action(now, charger, self._minimum_solar_actual_w())
            self.low_pv_since = None
            self.state = ControllerState.CHARGING
            self.reason = "Solar transaction active"
            self.reason_code = "EMMA_LIMITING" if self.emma_limiting else "PV_AVAILABLE"
            self.intent = "HOLD" if self.emma_limiting else "INCREASE_POWER"
            self.next_intent = None
            self.next_action_at = None
            return self._limit_action(now, charger, candidate)

        self.transaction_seen_at = None
        self.last_requested_limit_w = None
        self.last_limit_sent_at = None
        if self.stop_requested:
            self.cooldown_until = now + self._seconds(self.config.cooldown_s)
            self.stop_requested = False
        if self.cooldown_until is not None and now < self.cooldown_until:
            self.state = ControllerState.COOLDOWN
            remaining = int((self.cooldown_until - now).total_seconds())
            self.reason = f"Restart cooldown active for {remaining}s"
            self.reason_code = "COOLDOWN_ACTIVE"
            self.intent = "WAIT"
            self.next_intent = "START"
            self.next_action_at = self.cooldown_until
            return []
        if self.start_requested_at is not None:
            waiting = int((now - self.start_requested_at).total_seconds())
            if waiting < self.config.start_confirmation_s:
                self.state = ControllerState.START_PENDING
                self.reason = "Waiting for Solar charging transaction"
            else:
                self.state = ControllerState.FAULT
                self.reason = "Solar start did not create a confirmed transaction"
            return []
        if charger.status != "Preparing":
            self.state = ControllerState.IDLE
            self.reason = f"No plugged-in vehicle ready to charge ({charger.status})"
            self.opportunity_since = None
            return []
        if candidate is None:
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = "PV opportunity does not meet start policy"
            self.reason_code = self.candidate_rejection_reason_code
            self.intent = "WAIT"
            self.opportunity_since = None
            return []
        if not self._start_budget_available(now):
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = "Transaction start budget exhausted"
            self.reason_code = "TRANSACTION_BUDGET"
            self.intent = "WAIT"
            return []
        if self.solar_metrics.get("expected_solar_window_min") is not None and (
            self.solar_metrics["expected_solar_window_min"] < self.config.minimum_expected_window_min
            or (
                self.local_expected_pv_capture_kwh is not None
                and self.local_expected_pv_capture_kwh < self.config.minimum_expected_capture_kwh
            )
        ):
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = "Learned local solar window is too short to start"
            self.reason_code = "SOLAR_WINDOW_TOO_SHORT"
            self.intent = "WAIT"
            self.opportunity_since = None
            return []
        if self.opportunity_since is None:
            self.opportunity_since = now
        stable_for = int((now - self.opportunity_since).total_seconds())
        required_stability = self._adaptive_start_stability_s()
        starts_today = len([item for item in self.start_history if item.date() == now.date()])
        if starts_today >= self.config.preferred_starts_per_day:
            required_stability = self.config.adaptive_start_max_s
        if stable_for < required_stability:
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = f"Qualifying PV opportunity stable for {stable_for}s"
            self.reason_code = "PV_AVAILABLE"
            self.intent = "WAIT"
            self.next_intent = "START"
            self.next_action_at = self.opportunity_since + timedelta(seconds=required_stability)
            return []
        confidence_threshold = self._start_confidence_threshold(now)
        if self.start_confidence < confidence_threshold:
            self.state = ControllerState.WAITING_FOR_PV
            self.reason = (
                f"Start confidence {self.start_confidence}% is below the {confidence_threshold}% threshold"
            )
            self.reason_code = "START_CONFIDENCE_LOW"
            self.intent = "WAIT"
            return []
        return self._start(now, "controller_solar_opportunity")

    def _start_confidence_threshold(self, now: datetime) -> int:
        return {
            "LOW": 55,
            "MODERATE": 65,
            "HIGH": 80,
            "LOCKED": 101,
        }[self.transaction_pressure(now)]

    def _select_candidate(self, charger: ChargerSnapshot, *, use_start_limit: bool = False) -> int | None:
        assert self.telemetry is not None
        grid_policy = self._seasonal_grid_assist_policy()
        if use_start_limit:
            grid_assist_limit_w = int(grid_policy["start_w"])
        elif charger.transaction_active:
            grid_assist_limit_w = self._effective_running_grid_assist_w()
        else:
            grid_assist_limit_w = int(grid_policy["start_w"])
        base_grid = tuple(
            grid - ev
            for grid, ev in zip(
                (
                    self.telemetry.grid_l1_w,
                    self.telemetry.grid_l2_w,
                    self.telemetry.grid_l3_w,
                ),
                charger.phase_power_w,
                strict=True,
            )
        )
        useful_pv_w = min(
            float(self.config.solar_max_w),
            sum(max(0.0, -phase) for phase in base_grid),
        )
        best: tuple[int, int] | None = None
        grid_assist_rejected = False
        phase_weights = self._phase_weights(charger.phase_voltage_v)
        for candidate in self._solar_actual_candidates():
            candidate_phase = tuple(candidate * weight for weight in phase_weights)
            attributed_grid = sum(
                max(0.0, base + phase_power) - max(0.0, base)
                for base, phase_power in zip(base_grid, candidate_phase, strict=True)
            )
            attributed_grid = min(float(candidate), max(0.0, attributed_grid))
            pv_capture = candidate - attributed_grid
            if attributed_grid > grid_assist_limit_w:
                grid_assist_rejected = True
                continue
            if pv_capture + self.config.pv_capture_tolerance_w < useful_pv_w:
                continue
            rank = (candidate, int(attributed_grid))
            if best is None or rank < best:
                best = rank
                self.target_power_w = candidate
                self.estimated_grid_assist_w = round(attributed_grid)
                self.estimated_pv_capture_w = round(pv_capture)
                self.estimated_pv_share_pct = round(pv_capture / candidate * 100, 1)
                self.start_confidence = min(
                    100,
                    round(self.estimated_pv_share_pct),
                )
                self.base_start_confidence = self.start_confidence
        if best is None:
            self.target_power_w = None
            self.estimated_grid_assist_w = None
            self.estimated_pv_capture_w = None
            self.estimated_pv_share_pct = None
            self.start_confidence = 0
            self.base_start_confidence = 0
            self.candidate_rejection_reason_code = (
                "GRID_ASSIST_HIGH" if grid_assist_rejected else "PV_INSUFFICIENT"
            )
            return None
        self.candidate_rejection_reason_code = "PV_AVAILABLE"
        return self.target_power_w

    def _update_solar_readiness_opportunity(self, now: datetime, charger: ChargerSnapshot) -> None:
        age = self._telemetry_age(now)
        if self.telemetry is None or age is None or age > self.config.telemetry_stale_s:
            self.readiness_candidate_available = False
            return
        control_selection = (
            self.target_power_w,
            self.estimated_grid_assist_w,
            self.estimated_pv_capture_w,
            self.estimated_pv_share_pct,
            self.start_confidence,
            self.base_start_confidence,
            self.candidate_rejection_reason_code,
        )
        try:
            candidate = self._select_candidate(charger, use_start_limit=True)
            self._update_local_intelligence(now, candidate)
            self.readiness_candidate_available = bool(
                candidate is not None and self.start_confidence >= self._start_confidence_threshold(now)
            )
        finally:
            (
                self.target_power_w,
                self.estimated_grid_assist_w,
                self.estimated_pv_capture_w,
                self.estimated_pv_share_pct,
                self.start_confidence,
                self.base_start_confidence,
                self.candidate_rejection_reason_code,
            ) = control_selection

    def _solar_readiness(self, now: datetime) -> dict[str, Any]:
        age = self._telemetry_age(now)
        minimum_useful_pv_w = self._solar_readiness_threshold_w()
        mature = self.seasonal_operating_days >= self.config.seasonal_operating_min_days and bool(
            self.seasonal_operating_curve_w
        )
        window_start: datetime | None = None
        window_end: datetime | None = None
        if mature:
            window_start, window_end = self.solar_intelligence.learned_window_bounds(
                now,
                minimum_useful_pv_w,
                self.seasonal_operating_curve_w,
            )
        local_now = now.astimezone(self.solar_intelligence.timezone)
        window_active = bool(
            window_start is not None and window_end is not None and window_start <= local_now < window_end
        )
        if self.telemetry is None or age is None or age > self.config.telemetry_stale_s:
            readiness = "telemetry_unavailable"
            reason = "Site telemetry is missing or stale"
        elif self.readiness_candidate_available:
            readiness = "ready_now"
            reason = "Live conditions meet the Solar start policy"
        elif not mature:
            readiness = "learning"
            reason = (
                f"Learning recent Solar operating curve "
                f"({self.seasonal_operating_days}/"
                f"{self.config.seasonal_operating_min_days} days)"
            )
        elif window_start is not None and window_end is not None:
            if window_active:
                readiness = "marginal"
                reason = "Learned Solar window is active, but live conditions do not meet the start policy"
            elif local_now < window_start:
                readiness = "connect_and_wait"
                reason = f"A learned Solar window is expected later today at {window_start.strftime('%H:%M')}"
            else:
                readiness = "too_late_today"
                reason = "Today's learned Solar window has ended"
        else:
            readiness = "too_late_today"
            reason = "No remaining learned Solar window is expected today"
        remaining_min = (
            max(
                0,
                round(
                    (
                        window_end
                        - max(
                            now.astimezone(self.solar_intelligence.timezone),
                            window_start,
                        )
                    ).total_seconds()
                    / 60
                ),
            )
            if window_start is not None and window_end is not None
            else 0
        )
        self.readiness_reason = reason
        return {
            "solar_readiness": readiness,
            "solar_readiness_reason": reason,
            "next_solar_window_start_at": self._iso(window_start),
            "solar_window_end_at": self._iso(window_end),
            "solar_window_remaining_min": remaining_min,
            "expected_solar_charge_kwh": self.expected_pv_capture_kwh,
            "solar_readiness_threshold_w": minimum_useful_pv_w,
            "learned_solar_window_active": window_active,
        }

    def _solar_readiness_threshold_w(self) -> int:
        """Use a stable threshold so calibration noise cannot move a bucket."""
        raw = self._minimum_useful_pv_w()
        step = max(100, self.config.candidate_step_w)
        return int((raw + step / 2) // step * step)

    def _learned_solar_window_active(self) -> bool:
        return bool(
            self.solar_intelligence.envelope_days >= self.config.seasonal_min_envelope_days
            and (self.solar_metrics.get("expected_solar_window_min") or 0) > 0
        )

    def _effective_running_grid_assist_w(self) -> int:
        """Return the active-session ceiling for the learned Solar window."""
        if self._learned_solar_window_active():
            return self.config.running_grid_assist_w
        return int(self._seasonal_grid_assist_policy()["start_w"])

    def _seasonal_grid_assist_policy(self) -> dict[str, Any]:
        start_w = self.config.start_grid_assist_w
        envelope_peak_w = (
            max(self.solar_intelligence.envelope_w.values()) if self.solar_intelligence.envelope_w else None
        )
        if not self.config.seasonal_adaptive_enabled:
            return {
                "state": "disabled",
                "factor_pct": 0,
                "envelope_peak_w": envelope_peak_w,
                "start_w": start_w,
                **self._seasonal_operating_metrics(),
            }
        if (
            self.seasonal_operating_days < self.config.seasonal_operating_min_days
            or not self.seasonal_operating_curve_w
        ):
            return {
                "state": "learning",
                "factor_pct": 0,
                "envelope_peak_w": envelope_peak_w,
                "start_w": start_w,
                **self._seasonal_operating_metrics(),
            }
        operating = self._seasonal_operating_metrics()

        def shortage(value: float, low: float, high: float) -> float:
            return max(0.0, min(1.0, (high - value) / (high - low)))

        factor = max(
            shortage(
                float(operating["operating_window_min"]),
                float(self.config.seasonal_low_window_min),
                float(self.config.seasonal_high_window_min),
            ),
            shortage(
                float(operating["operating_capture_kwh"]),
                float(self.config.seasonal_low_capture_kwh),
                float(self.config.seasonal_high_capture_kwh),
            ),
        )

        def interpolate(baseline: int, maximum: int) -> int:
            value = baseline + (maximum - baseline) * factor
            step = self.config.candidate_step_w
            return int((value + step / 2) // step * step)

        effective_start_w = interpolate(
            start_w,
            self.config.seasonal_start_grid_assist_max_w,
        )
        state = "pv_first" if factor == 0 else "winter_hybrid" if factor == 1 else "adaptive_hybrid"
        return {
            "state": state,
            "factor_pct": round(factor * 100),
            "envelope_peak_w": (round(envelope_peak_w) if envelope_peak_w is not None else None),
            "start_w": effective_start_w,
            **operating,
        }

    def _seasonal_operating_metrics(self) -> dict[str, Any]:
        baseline_threshold_w = max(
            0,
            self._minimum_solar_actual_w() - self.config.start_grid_assist_w,
        )
        best_window_min = 0
        best_capture_kwh = 0.0
        current_window_min = 0
        current_capture_wh = 0.0
        for bucket in range(97):
            power_w = self.seasonal_operating_curve_w.get(bucket, 0.0)
            if bucket < 96 and power_w >= baseline_threshold_w:
                current_window_min += 15
                current_capture_wh += min(power_w, float(self._minimum_solar_actual_w())) * 0.25
                continue
            if current_window_min > best_window_min or (
                current_window_min == best_window_min and current_capture_wh > best_capture_kwh * 1000
            ):
                best_window_min = current_window_min
                best_capture_kwh = current_capture_wh / 1000
            current_window_min = 0
            current_capture_wh = 0.0
        return {
            "operating_curve_days": self.seasonal_operating_days,
            "operating_baseline_pv_w": baseline_threshold_w,
            "operating_window_min": best_window_min,
            "operating_capture_kwh": round(best_capture_kwh, 2),
        }

    def _minimum_useful_pv_w(self) -> int:
        """PV level that can support the minimum charge at the start limit."""
        start_w = int(self._seasonal_grid_assist_policy()["start_w"])
        return max(0, self._minimum_solar_actual_w() - start_w)

    def _minimum_solar_actual_w(self) -> int:
        """Expected EV power at the charger's minimum safe OCPP ceiling."""
        return round(self.config.solar_min_w * self.ocpp_actual_ratio)

    def _solar_actual_candidates(self) -> list[int]:
        """Return calibrated actual-power candidates backed by valid profiles.

        Solar's lower bound is a raw OCPP TxProfile ceiling because live Huawei
        tests established 4500 W as the lowest transaction-safe request.  Grid
        attribution, however, must use the EV power that ceiling is expected to
        produce, not the numerically higher protocol value.
        """
        maximum_limit_w = self._ocpp_limit_for_actual(self.config.solar_max_w)
        candidates = [
            min(
                self.config.solar_max_w,
                round(limit_w * self.ocpp_actual_ratio),
            )
            for limit_w in range(
                self.config.solar_min_w,
                maximum_limit_w + 1,
                self.config.candidate_step_w,
            )
        ]
        return list(dict.fromkeys(candidates))

    def _update_local_intelligence(self, now: datetime, candidate: int | None) -> None:
        self.solar_metrics = self.solar_intelligence.snapshot(now, self._minimum_useful_pv_w())
        self.dynamic_grace_s = int(self.solar_metrics.get("dynamic_grace_s") or self.config.low_pv_grace_s)
        self._update_forecast_metrics(now)
        self.expected_pv_capture_kwh = None
        self.local_expected_pv_capture_kwh = None
        if candidate is None:
            self.start_confidence = 0
            return
        sample_count = int(self.solar_metrics.get("pv_sample_count") or 0)
        if sample_count < 6:
            self.start_confidence = self.base_start_confidence
            self._apply_forecast_confidence()
            return
        stability = int(self.solar_metrics.get("pv_stability_pct") or 0)
        local_expected_window = self.solar_metrics.get("expected_solar_window_min")
        if local_expected_window is not None:
            self.local_expected_pv_capture_kwh = round(
                (self.estimated_pv_capture_w or 0) * float(local_expected_window) / 60 / 1000,
                2,
            )
        effective_expected_window = self.forecast_metrics.get("effective_expected_window_min")
        if local_expected_window is None:
            self.start_confidence = round(self.base_start_confidence * 0.7 + stability * 0.3)
            if effective_expected_window is not None:
                self.expected_pv_capture_kwh = round(
                    (self.estimated_pv_capture_w or 0) * float(effective_expected_window) / 60 / 1000,
                    2,
                )
            self._apply_forecast_confidence()
            return
        self.expected_pv_capture_kwh = round(
            (self.estimated_pv_capture_w or 0)
            * float(effective_expected_window or local_expected_window)
            / 60
            / 1000,
            2,
        )
        energy_score = min(100, (self.local_expected_pv_capture_kwh or 0) / 2 * 100)
        self.start_confidence = round(self.base_start_confidence * 0.5 + stability * 0.2 + energy_score * 0.3)
        self._apply_forecast_confidence()

    def _update_forecast_metrics(self, now: datetime) -> None:
        local_grace = int(self.solar_metrics.get("dynamic_grace_s") or self.config.low_pv_grace_s)
        self.forecast_metrics = self.forecast_intelligence.snapshot(
            now,
            self.solar_metrics.get("expected_solar_window_min"),
            local_grace,
            self.config.dynamic_grace_min_s,
            self.config.dynamic_grace_max_s,
        )
        self.dynamic_grace_s = int(self.forecast_metrics["effective_dynamic_grace_s"])

    def _apply_forecast_confidence(self) -> None:
        adjustment = int(self.forecast_metrics.get("forecast_confidence_adjustment") or 0)
        self.start_confidence = max(0, min(100, self.start_confidence + adjustment))

    def _adaptive_start_stability_s(self) -> int:
        if int(self.solar_metrics.get("pv_sample_count") or 0) < 6:
            return self.config.start_stability_s
        stability = int(self.solar_metrics.get("pv_stability_pct") or 0)
        volatility = self.solar_metrics.get("cloud_volatility")
        if stability >= 85 and volatility == "low":
            return self.config.adaptive_start_min_s
        if volatility == "high":
            return min(self.config.adaptive_start_max_s, 450)
        return self.config.start_stability_s

    def _start(self, now: datetime, reason: str) -> list[ControllerAction]:
        self.state = ControllerState.START_PENDING
        self.reason = "Remote start requested; awaiting transaction and measured power"
        self.start_requested_at = now
        self.pending_ownership = (
            TransactionOwnership.CHARGE_NOW
            if self.charge_now_override_active
            else TransactionOwnership.SOLAR
            if self.mode == ControllerMode.SOLAR
            else TransactionOwnership.ALWAYS
        )
        self.intent = "START"
        self.reason_code = (
            "CHARGE_NOW_REQUESTED"
            if self.charge_now_override_active
            else "PV_AVAILABLE"
            if self.mode == ControllerMode.SOLAR
            else "ALWAYS_START_REQUESTED"
        )
        initial_limit_w = (
            self.charge_now_power_w
            if self.charge_now_override_active
            else self.config.charge_now_limit_w
            if self.mode == ControllerMode.ALWAYS
            else self.target_power_w
        )
        return [
            ControllerAction(
                ActionKind.START,
                reason,
                self._ocpp_limit_for_actual(initial_limit_w) if initial_limit_w is not None else None,
            )
        ]

    def _stop(self, reason: str) -> list[ControllerAction]:
        if self.stop_requested:
            self.state = ControllerState.STOP_PENDING
            self.reason = "Remote stop requested; awaiting transaction end"
            return []
        self.stop_requested = True
        self.pending_stop_reason = reason
        self.state = ControllerState.STOP_PENDING
        self.reason = "Remote stop requested; awaiting transaction end"
        self.intent = "STOP"
        return [ControllerAction(ActionKind.STOP, reason)]

    def _limit_action(
        self,
        now: datetime,
        charger: ChargerSnapshot,
        desired_actual_w: int,
        *,
        force: bool = False,
    ) -> list[ControllerAction]:
        self.target_power_w = desired_actual_w
        limit_w = self._ocpp_limit_for_actual(desired_actual_w)
        if charger.charging_limit_w == limit_w:
            self.last_requested_limit_w = limit_w
            return []
        if self.last_requested_limit_w == limit_w:
            if charger.charging_limit_status == "Failed":
                self.last_requested_limit_w = None
            else:
                return []
        if self.emma_limiting and charger.charging_limit_w is not None and limit_w > charger.charging_limit_w:
            return []
        if (
            not force
            and self.last_limit_sent_at is not None
            and (now - self.last_limit_sent_at).total_seconds() < self.config.limit_update_interval_s
        ):
            return []
        reference = charger.charging_limit_w or self.last_requested_limit_w
        if (
            not force
            and reference is not None
            and abs(limit_w - reference) < self.config.limit_update_delta_w
        ):
            return []
        self.last_limit_sent_at = now
        self.last_requested_limit_w = limit_w
        return [ControllerAction(ActionKind.SET_LIMIT, "controller_power_target", limit_w)]

    def _ocpp_limit_for_actual(self, desired_actual_w: int) -> int:
        limit_w = (
            round(desired_actual_w / max(0.5, self.ocpp_actual_ratio) / self.config.candidate_step_w)
            * self.config.candidate_step_w
        )
        return min(
            self.config.charge_now_limit_w,
            max(self.config.solar_min_w, limit_w),
        )

    def _record_transaction_seen(self, now: datetime) -> None:
        if self.transaction_seen_at is None:
            self.transaction_seen_at = now
        self.start_requested_at = None
        self.pending_ownership = None

    def _observe_transaction_transition(self, now: datetime, charger: ChargerSnapshot) -> None:
        if charger.transaction_active and not self.previous_transaction_active:
            recovered_ownership = (
                self.transaction_ownership
                if self.last_transaction_id is not None
                and self.last_transaction_id == charger.active_transaction_id
                else None
            )
            self.transaction_ownership = (
                recovered_ownership
                or self.pending_ownership
                or (
                    TransactionOwnership.CHARGE_NOW
                    if self.start_requested_at is not None and self.charge_now_override_active
                    else TransactionOwnership.SOLAR
                    if self.start_requested_at is not None and self.mode == ControllerMode.SOLAR
                    else TransactionOwnership.ALWAYS
                    if self.start_requested_at is not None and self.mode == ControllerMode.ALWAYS
                    else TransactionOwnership.EXTERNAL
                )
            )
            if self.transaction_ownership == TransactionOwnership.SOLAR:
                self.start_history.append(now)
            self.last_transaction_id = charger.active_transaction_id
            self.transaction_seen_at = now
        elif (
            charger.transaction_active
            and self.last_transaction_id is None
            and charger.active_transaction_id is not None
        ):
            self.last_transaction_id = charger.active_transaction_id
        elif not charger.transaction_active and self.previous_transaction_active:
            ended_ownership = self.transaction_ownership
            requested_stop_reason = self.pending_stop_reason if self.stop_requested else None
            stop_reason = (charger.last_stop_reason or "").lower()
            solar_temporary_stop = (
                ended_ownership == TransactionOwnership.SOLAR and requested_stop_reason == "controller_low_pv"
            )
            vehicle_already_unplugged = stop_reason == "evdisconnected"
            if not solar_temporary_stop and not vehicle_already_unplugged:
                self._suspend_until_unplug(now)
            self.opportunity_since = None
            self.low_pv_since = None
            self.phase_fault_samples = 0
            self.emma_low_samples = 0
            self.emma_recovery_samples = 0
            self.emma_limiting = False
            self.transaction_seen_at = None
            self.last_requested_limit_w = None
            self.last_limit_sent_at = None
            self.start_requested_at = None
            self.pending_ownership = None
            self.transaction_ownership = None
            self.last_transaction_id = None
            self.stop_requested = False
            self.pending_stop_reason = None
            self.charge_now_stop_on_return = False
            self.charge_now_stop_on_return_until = None
            self.cooldown_until = now + timedelta(seconds=self.config.cooldown_s)
        self.previous_transaction_active = charger.transaction_active

    def _suspend_until_unplug(self, now: datetime) -> None:
        """Temporarily inhibit automatic starts until the cable is removed."""
        if self.resume_mode_after_unplug is None and self.mode != ControllerMode.OFF:
            self.resume_mode_after_unplug = self.mode
        self.mode = ControllerMode.OFF
        self._clear_charge_now_lifecycle()
        self.opportunity_since = None
        self.low_pv_since = None
        self.start_requested_at = None
        self.pending_ownership = None
        self.next_intent = None
        self.next_action_at = None
        self.state = ControllerState.IDLE
        self.reason = "Charging stopped; waiting for vehicle unplug"
        self.reason_code = "WAITING_FOR_UNPLUG"
        self.intent = "WAIT"
        self._prune_start_history(now)

    def _resume_after_unplug(self, charger: ChargerSnapshot) -> None:
        if (
            self.resume_mode_after_unplug is None
            or charger.transaction_active
            or charger.status != "Available"
        ):
            return
        self.mode = self.resume_mode_after_unplug
        self.resume_mode_after_unplug = None
        self.last_requested_limit_w = None
        self.last_limit_sent_at = None

    def _observe_command_results(self, charger: ChargerSnapshot) -> None:
        if (
            self.start_requested_at is not None
            and charger.remote_start_status == "Failed"
            and not charger.transaction_active
        ):
            self.state = ControllerState.FAULT
            self.intent = "WAIT"
            self.reason_code = "OCPP_START_FAILED"
            self.reason = "OCPP remote start failed"
        if self.stop_requested and charger.remote_stop_status == "Failed":
            self.stop_requested = False
            self.state = ControllerState.FAULT
            self.intent = "HOLD"
            self.reason_code = "OCPP_STOP_FAILED"
            self.reason = "OCPP remote stop failed"
        if self.last_requested_limit_w is not None and charger.charging_limit_status == "Failed":
            self.last_requested_limit_w = None

    def _update_emma_limiting(self, charger: ChargerSnapshot) -> None:
        requested = charger.charging_limit_w
        if requested is None or requested < self.config.solar_min_w or charger.status != "Charging":
            self.emma_low_samples = 0
            self.emma_recovery_samples = 0
            return
        if charger.charging_power_w < requested * 0.7:
            self.emma_low_samples += 1
            self.emma_recovery_samples = 0
            if self.emma_low_samples >= 3:
                self.emma_limiting = True
        elif charger.charging_power_w >= requested * 0.9:
            self.emma_recovery_samples += 1
            self.emma_low_samples = 0
            if self.emma_recovery_samples >= 3:
                self.emma_limiting = False

    def _update_calibration(self, charger: ChargerSnapshot) -> None:
        requested = charger.charging_limit_w
        if (
            requested is None
            or requested <= 0
            or charger.charging_limit_status != "Accepted"
            or charger.active_phase_count != 3
            or self.emma_limiting
            or charger.meter_timestamp is None
            or charger.meter_timestamp == self.last_calibration_meter_timestamp
        ):
            return
        self.last_calibration_meter_timestamp = charger.meter_timestamp
        observed_ratio = charger.charging_power_w / requested
        if 0.5 <= observed_ratio <= 1.1:
            self.ocpp_actual_ratio = self.ocpp_actual_ratio * 0.8 + observed_ratio * 0.2

    def _update_actual_attribution(self, now: datetime, charger: ChargerSnapshot) -> None:
        if (
            self.telemetry is None
            or self._telemetry_age(now) is None
            or self._telemetry_age(now) > self.config.telemetry_stale_s
            or charger.charging_power_w <= 0
        ):
            self.actual_pv_to_ev_w = None
            self.actual_grid_to_ev_w = None
            self.actual_pv_share_pct = None
            self.actual_grid_phase_w = None
            return
        grid = (
            self.telemetry.grid_l1_w,
            self.telemetry.grid_l2_w,
            self.telemetry.grid_l3_w,
        )
        phase_grid: list[int] = []
        for measured_grid, ev_phase in zip(grid, charger.phase_power_w, strict=True):
            base_grid = measured_grid - ev_phase
            attributed = max(0.0, measured_grid) - max(0.0, base_grid)
            phase_grid.append(round(min(max(0.0, attributed), ev_phase)))
        grid_total = min(round(charger.charging_power_w), sum(phase_grid))
        pv_total = max(0, round(charger.charging_power_w) - grid_total)
        self.actual_grid_phase_w = tuple(phase_grid)
        self.actual_grid_to_ev_w = grid_total
        self.actual_pv_to_ev_w = pv_total
        self.actual_pv_share_pct = round(pv_total / charger.charging_power_w * 100, 1)

    @staticmethod
    def _phase_weights(voltages: tuple[float, float, float]) -> tuple[float, float, float]:
        total = sum(value for value in voltages if value > 0)
        if total <= 0 or any(value <= 0 for value in voltages):
            return (1 / 3, 1 / 3, 1 / 3)
        return tuple(value / total for value in voltages)

    def _minimum_runtime_elapsed(self, now: datetime) -> bool:
        return (
            self.transaction_seen_at is not None
            and (now - self.transaction_seen_at).total_seconds() >= self.config.minimum_runtime_s
        )

    def _telemetry_age(self, now: datetime) -> float | None:
        if self.telemetry is None:
            return None
        age = (now - self.telemetry.observed_at).total_seconds()
        if age < -5:
            return float("inf")
        return max(0.0, age)

    def _start_budget_available(self, now: datetime) -> bool:
        today = [item for item in self.start_history if item.date() == now.date()]
        recent = [item for item in self.start_history if (now - item).total_seconds() <= 3600]
        return len(today) < self.config.hard_starts_per_day and len(recent) < self.config.max_starts_per_hour

    def _prune_start_history(self, now: datetime) -> None:
        self.start_history = [item for item in self.start_history if (now - item).total_seconds() <= 86400]

    @staticmethod
    def _seconds(value: int) -> timedelta:
        return timedelta(seconds=value)

    @staticmethod
    def _parse_datetime(value: Any) -> datetime | None:
        if not isinstance(value, str) or not value:
            return None
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(UTC)

    @staticmethod
    def _iso(value: datetime | None) -> str | None:
        return value.astimezone(UTC).isoformat() if value is not None else None

    def transaction_pressure(self, now: datetime) -> str:
        count = len([item for item in self.start_history if item.date() == now.date()])
        if count >= self.config.hard_starts_per_day:
            return "LOCKED"
        if count >= 5:
            return "HIGH"
        if count >= 3:
            return "MODERATE"
        return "LOW"

    def snapshot(self, now: datetime) -> dict[str, Any]:
        self._update_forecast_metrics(now.astimezone(UTC))
        age = self._telemetry_age(now.astimezone(UTC))
        seasonal_policy = self._seasonal_grid_assist_policy()
        state = {
            "base_mode": self.mode.value,
            "mode": self.mode.value,
            "restart_inhibited_until_unplug": (self.resume_mode_after_unplug is not None),
            "resume_mode_after_unplug": (
                self.resume_mode_after_unplug.value if self.resume_mode_after_unplug is not None else None
            ),
            "state": self.state.value,
            "reason": self.reason,
            "intent": self.intent,
            "reason_code": self.reason_code,
            "next_intent": self.next_intent,
            "next_action_at": self._iso(self.next_action_at),
            "next_action_in_s": (
                max(0, round((self.next_action_at - now).total_seconds()))
                if self.next_action_at is not None
                else None
            ),
            "target_power_w": self.target_power_w,
            "requested_power_w": self.last_requested_limit_w,
            "estimated_pv_capture_w": self.estimated_pv_capture_w,
            "estimated_grid_assist_w": self.estimated_grid_assist_w,
            "estimated_pv_share_pct": self.estimated_pv_share_pct,
            "actual_pv_to_ev_w": self.actual_pv_to_ev_w,
            "actual_grid_to_ev_w": self.actual_grid_to_ev_w,
            "actual_pv_share_pct": self.actual_pv_share_pct,
            "actual_grid_phase_w": self.actual_grid_phase_w,
            "telemetry_age_s": round(age, 1) if age is not None else None,
            "telemetry_stale": age is None or age > self.config.telemetry_stale_s,
            "emma_limiting": self.emma_limiting,
            "three_phase_ok": self.phase_fault_samples == 0,
            "transaction_ownership": (
                self.transaction_ownership.value if self.transaction_ownership is not None else None
            ),
            "transaction_pressure": self.transaction_pressure(now),
            "start_confidence": self.start_confidence,
            "base_start_confidence": self.base_start_confidence,
            "expected_pv_capture_kwh": self.expected_pv_capture_kwh,
            "local_expected_pv_capture_kwh": (self.local_expected_pv_capture_kwh),
            "dynamic_grace_s": self.dynamic_grace_s,
            "seasonal_policy_state": seasonal_policy["state"],
            "seasonal_policy_factor_pct": seasonal_policy["factor_pct"],
            "seasonal_envelope_peak_w": seasonal_policy["envelope_peak_w"],
            "seasonal_operating_curve_days": seasonal_policy["operating_curve_days"],
            "seasonal_operating_baseline_pv_w": seasonal_policy["operating_baseline_pv_w"],
            "seasonal_operating_window_min": seasonal_policy["operating_window_min"],
            "seasonal_operating_capture_kwh": seasonal_policy["operating_capture_kwh"],
            "effective_start_grid_assist_w": seasonal_policy["start_w"],
            "running_grid_assist_w": self.config.running_grid_assist_w,
            "effective_running_grid_assist_w": (self._effective_running_grid_assist_w()),
            "capacity_solar_window_active": (self._learned_solar_window_active()),
            "minimum_useful_pv_w": self._minimum_useful_pv_w(),
            "charge_now_power_w": self.charge_now_power_w,
            "charge_now_duration_s": self.charge_now_duration_s,
            "charge_now_override_active": self.charge_now_override_active,
            "charge_now_return_mode": (
                self.charge_now_return_mode.value if self.charge_now_return_mode is not None else None
            ),
            "charge_now_armed": (self.charge_now_override_active and self.charge_now_started_at is None),
            "charge_now_active": (
                self.charge_now_override_active
                and self.charge_now_started_at is not None
                and self.transaction_ownership == TransactionOwnership.CHARGE_NOW
            ),
            "charge_now_armed_at": self._iso(self.charge_now_armed_at),
            "charge_now_started_at": self._iso(self.charge_now_started_at),
            "charge_now_expires_at": self._iso(self.charge_now_expires_at),
            "charge_now_remaining_s": (
                max(0, int((self.charge_now_expires_at - now).total_seconds()))
                if self.charge_now_expires_at is not None
                else None
            ),
            "ocpp_actual_ratio": round(self.ocpp_actual_ratio, 4),
            "starts_last_hour": len(
                [item for item in self.start_history if (now - item).total_seconds() <= 3600]
            ),
            "starts_today": len([item for item in self.start_history if item.date() == now.date()]),
            "auto_starts_today": len([item for item in self.start_history if item.date() == now.date()]),
            "auto_start_soft_budget": self.config.preferred_starts_per_day,
            "auto_start_hard_limit": self.config.hard_starts_per_day,
            "required_start_stability_s": self._adaptive_start_stability_s(),
            "start_confidence_threshold": self._start_confidence_threshold(now),
        }
        state.update(self.solar_metrics)
        state.update(self.forecast_metrics)
        state["forecast_error"] = self.forecast_error
        state["local_dynamic_grace_s"] = self.solar_metrics.get("dynamic_grace_s")
        state["dynamic_grace_s"] = self.dynamic_grace_s
        state.update(self._solar_readiness(now.astimezone(UTC)))
        state.update(self.policy_snapshot())
        return state
