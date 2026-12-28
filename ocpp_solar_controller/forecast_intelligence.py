"""Optional weather and irradiance forecast layer for assisted charging."""

from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from typing import Any


@dataclass(frozen=True, slots=True)
class ForecastTelemetry:
    observed_at: datetime
    provider: str | None = None
    valid_until: datetime | None = None
    cloud_cover_now_pct: float | None = None
    cloud_cover_next_30m_pct: float | None = None
    cloud_cover_next_60m_pct: float | None = None
    solar_irradiance_now_w_m2: float | None = None
    solar_irradiance_next_30m_w_m2: float | None = None
    solar_irradiance_next_60m_w_m2: float | None = None
    precipitation_probability_pct: float | None = None
    weather_condition: str | None = None

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ForecastTelemetry:
        observed_at = cls._timestamp(payload.get("timestamp"), "timestamp", True)
        valid_until = cls._timestamp(payload.get("valid_until"), "valid_until", False)

        def optional_number(key: str, minimum: float, maximum: float) -> float | None:
            value = payload.get(key)
            if value is None:
                return None
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{key} must be a number or null")
            number = float(value)
            if not isfinite(number) or not minimum <= number <= maximum:
                raise ValueError(f"{key} must be between {minimum:g} and {maximum:g}")
            return number

        provider = payload.get("provider")
        if provider is not None and (not isinstance(provider, str) or not provider.strip()):
            raise ValueError("provider must be a non-empty string or null")
        condition = payload.get("weather_condition")
        if condition is not None and (not isinstance(condition, str) or not condition.strip()):
            raise ValueError("weather_condition must be a non-empty string or null")

        result = cls(
            observed_at=observed_at,
            provider=provider.strip() if provider else None,
            valid_until=valid_until,
            cloud_cover_now_pct=optional_number("cloud_cover_now_pct", 0, 100),
            cloud_cover_next_30m_pct=optional_number("cloud_cover_next_30m_pct", 0, 100),
            cloud_cover_next_60m_pct=optional_number("cloud_cover_next_60m_pct", 0, 100),
            solar_irradiance_now_w_m2=optional_number("solar_irradiance_now_w_m2", 0, 2_000),
            solar_irradiance_next_30m_w_m2=optional_number("solar_irradiance_next_30m_w_m2", 0, 2_000),
            solar_irradiance_next_60m_w_m2=optional_number("solar_irradiance_next_60m_w_m2", 0, 2_000),
            precipitation_probability_pct=optional_number("precipitation_probability_pct", 0, 100),
            weather_condition=condition.strip() if condition else None,
        )
        if not result.has_signal:
            raise ValueError("forecast payload contains no forecast signal")
        if valid_until is not None and valid_until <= observed_at:
            raise ValueError("valid_until must be later than timestamp")
        return result

    @property
    def has_signal(self) -> bool:
        return any(
            value is not None
            for value in (
                self.cloud_cover_now_pct,
                self.cloud_cover_next_30m_pct,
                self.cloud_cover_next_60m_pct,
                self.solar_irradiance_now_w_m2,
                self.solar_irradiance_next_30m_w_m2,
                self.solar_irradiance_next_60m_w_m2,
                self.precipitation_probability_pct,
                self.weather_condition,
            )
        )

    @staticmethod
    def _timestamp(value: Any, key: str, required: bool) -> datetime | None:
        if value is None and not required:
            return None
        if not isinstance(value, str):
            message = f"{key} is required" if required else f"{key} must be ISO 8601"
            raise ValueError(message)
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"{key} must be ISO 8601") from exc
        if parsed.tzinfo is None:
            raise ValueError(f"{key} must include a timezone")
        return parsed.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class ForecastIntelligenceConfig:
    enabled: bool = True
    stale_s: int = 90 * 60
    maximum_confidence_adjustment: int = 15
    maximum_grace_extension_s: int = 180
    maximum_grace_reduction_s: int = 120


class ForecastIntelligence:
    """Turns optional provider data into bounded secondary adjustments."""

    def __init__(self, config: ForecastIntelligenceConfig | None = None) -> None:
        self.config = config or ForecastIntelligenceConfig()
        self.forecast: ForecastTelemetry | None = None

    def update(self, forecast: ForecastTelemetry) -> bool:
        if self.forecast is not None and forecast.observed_at <= self.forecast.observed_at:
            return False
        self.forecast = forecast
        return True

    def clear(self) -> None:
        self.forecast = None

    def snapshot(
        self,
        now: datetime,
        local_expected_window_min: int | None,
        local_dynamic_grace_s: int,
        minimum_grace_s: int,
        maximum_grace_s: int,
    ) -> dict[str, Any]:
        now = now.astimezone(UTC)
        forecast = self.forecast
        age_s = max(0, round((now - forecast.observed_at).total_seconds())) if forecast is not None else None
        stale = forecast is not None and (
            (now - forecast.observed_at).total_seconds() < -300
            or age_s is None
            or age_s > self.config.stale_s
            or (forecast.valid_until is not None and now > forecast.valid_until)
        )
        active = bool(self.config.enabled and forecast is not None and not stale)
        result = self._base_snapshot(
            forecast,
            age_s,
            stale,
            local_expected_window_min,
            local_dynamic_grace_s,
        )
        if not active or forecast is None:
            return result

        quality = self._quality_pct(forecast)
        condition = self._trend(forecast)
        forecast_window = self._expected_window(forecast)
        confidence_adjustment = self._confidence_adjustment(forecast, condition, quality)
        grace_adjustment = self._grace_adjustment(forecast, condition, quality)
        effective_window = self._effective_window(local_expected_window_min, forecast_window, condition)
        effective_grace = max(
            minimum_grace_s,
            min(maximum_grace_s, local_dynamic_grace_s + grace_adjustment),
        )
        result.update(
            forecast_available=True,
            forecast_active=True,
            forecast_quality_pct=quality,
            forecast_condition=condition,
            forecast_expected_window_min=forecast_window,
            effective_expected_window_min=effective_window,
            forecast_confidence_adjustment=confidence_adjustment,
            forecast_grace_adjustment_s=grace_adjustment,
            effective_dynamic_grace_s=effective_grace,
        )
        return result

    def _base_snapshot(
        self,
        forecast: ForecastTelemetry | None,
        age_s: int | None,
        stale: bool,
        local_expected_window_min: int | None,
        local_dynamic_grace_s: int,
    ) -> dict[str, Any]:
        return {
            "forecast_enabled": self.config.enabled,
            "forecast_available": forecast is not None,
            "forecast_active": False,
            "forecast_stale": stale,
            "forecast_age_s": age_s,
            "forecast_provider": forecast.provider if forecast else None,
            "forecast_valid_until": (
                forecast.valid_until.isoformat() if forecast and forecast.valid_until else None
            ),
            "forecast_quality_pct": 0,
            "forecast_condition": "unavailable",
            "forecast_expected_window_min": None,
            "effective_expected_window_min": local_expected_window_min,
            "forecast_confidence_adjustment": 0,
            "forecast_grace_adjustment_s": 0,
            "effective_dynamic_grace_s": local_dynamic_grace_s,
            "cloud_cover_now_pct": (forecast.cloud_cover_now_pct if forecast else None),
            "cloud_cover_next_30m_pct": (forecast.cloud_cover_next_30m_pct if forecast else None),
            "cloud_cover_next_60m_pct": (forecast.cloud_cover_next_60m_pct if forecast else None),
            "solar_irradiance_now_w_m2": (forecast.solar_irradiance_now_w_m2 if forecast else None),
            "solar_irradiance_next_30m_w_m2": (forecast.solar_irradiance_next_30m_w_m2 if forecast else None),
            "solar_irradiance_next_60m_w_m2": (forecast.solar_irradiance_next_60m_w_m2 if forecast else None),
            "precipitation_probability_pct": (forecast.precipitation_probability_pct if forecast else None),
            "forecast_weather_condition": (forecast.weather_condition if forecast else None),
        }

    @staticmethod
    def _quality_pct(forecast: ForecastTelemetry) -> int:
        weights = (
            (forecast.cloud_cover_now_pct, 10),
            (forecast.cloud_cover_next_30m_pct, 20),
            (forecast.cloud_cover_next_60m_pct, 20),
            (forecast.solar_irradiance_now_w_m2, 10),
            (forecast.solar_irradiance_next_30m_w_m2, 20),
            (forecast.solar_irradiance_next_60m_w_m2, 15),
            (forecast.precipitation_probability_pct, 3),
            (forecast.weather_condition, 2),
        )
        return sum(weight for value, weight in weights if value is not None)

    @classmethod
    def _trend(cls, forecast: ForecastTelemetry) -> str:
        now_score = cls._sky_score(
            forecast.cloud_cover_now_pct,
            forecast.solar_irradiance_now_w_m2,
        )
        future_scores = [
            score
            for score in (
                cls._sky_score(
                    forecast.cloud_cover_next_30m_pct,
                    forecast.solar_irradiance_next_30m_w_m2,
                ),
                cls._sky_score(
                    forecast.cloud_cover_next_60m_pct,
                    forecast.solar_irradiance_next_60m_w_m2,
                ),
            )
            if score is not None
        ]
        if now_score is None and len(future_scores) >= 2:
            delta = future_scores[-1] - future_scores[0]
        elif now_score is not None and future_scores:
            delta = sum(future_scores) / len(future_scores) - now_score
        else:
            delta = 0
        if delta >= 15:
            return "improving"
        if delta <= -15:
            return "worsening"
        condition = (forecast.weather_condition or "").lower()
        if (
            forecast.precipitation_probability_pct is not None
            and forecast.precipitation_probability_pct >= 70
            and any(word in condition for word in ("rain", "storm", "shower"))
        ):
            return "worsening"
        return "stable"

    @staticmethod
    def _sky_score(
        cloud_cover_pct: float | None,
        irradiance_w_m2: float | None,
    ) -> float | None:
        values: list[float] = []
        if cloud_cover_pct is not None:
            values.append(100 - cloud_cover_pct)
        if irradiance_w_m2 is not None:
            values.append(min(100, irradiance_w_m2 / 8))
        return sum(values) / len(values) if values else None

    @classmethod
    def _expected_window(cls, forecast: ForecastTelemetry) -> int | None:
        score_30 = cls._sky_score(
            forecast.cloud_cover_next_30m_pct,
            forecast.solar_irradiance_next_30m_w_m2,
        )
        score_60 = cls._sky_score(
            forecast.cloud_cover_next_60m_pct,
            forecast.solar_irradiance_next_60m_w_m2,
        )
        if score_30 is None and score_60 is None:
            return None
        if score_30 is not None and score_30 < 25:
            return 15
        if score_60 is not None and score_60 < 25:
            return 30
        return 60

    def _confidence_adjustment(self, forecast: ForecastTelemetry, condition: str, quality: int) -> int:
        raw = 8 if condition == "improving" else -12 if condition == "worsening" else 0
        forecast_window = self._expected_window(forecast)
        if forecast_window == 15:
            raw = min(raw, -10)
        elif forecast_window == 30:
            raw -= 4
        if (
            forecast.precipitation_probability_pct is not None
            and forecast.precipitation_probability_pct >= 70
        ):
            raw -= 3
        scaled = round(raw * quality / 100)
        limit = self.config.maximum_confidence_adjustment
        return max(-limit, min(limit, scaled))

    def _grace_adjustment(self, forecast: ForecastTelemetry, condition: str, quality: int) -> int:
        condition_name = (forecast.weather_condition or "").lower()
        broken_clouds = any(word in condition_name for word in ("partly", "broken", "scattered"))
        if condition == "improving":
            raw = self.config.maximum_grace_extension_s
        elif condition == "worsening":
            raw = -self.config.maximum_grace_reduction_s
        elif broken_clouds:
            raw = 120
        else:
            raw = 0
        return round(raw * quality / 100)

    @staticmethod
    def _effective_window(
        local_window_min: int | None,
        forecast_window_min: int | None,
        condition: str,
    ) -> int | None:
        if local_window_min is None:
            return forecast_window_min
        if forecast_window_min is None or condition != "worsening":
            return local_window_min
        return min(local_window_min, forecast_window_min)
