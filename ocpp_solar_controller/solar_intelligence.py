"""Local, forecast-free PV intelligence for the assisted charging controller."""

from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from statistics import median, pstdev
from typing import Any
from zoneinfo import ZoneInfo


@dataclass(frozen=True, slots=True)
class SolarSample:
    observed_at: datetime
    pv_power_w: float


@dataclass(frozen=True, slots=True)
class CloudEvent:
    kind: str
    timestamp: datetime
    started_at: datetime
    reference_power_w: int
    minimum_power_w: int
    duration_s: int | None = None
    recovered: bool | None = None


@dataclass(frozen=True, slots=True)
class SolarIntelligenceConfig:
    history_window_s: int = 30 * 60
    drop_ratio: float = 0.70
    drop_delta_w: int = 700
    recovery_ratio: float = 0.85
    recovery_confirm_s: int = 30
    base_grace_s: int = 420
    minimum_grace_s: int = 240
    maximum_grace_s: int = 900
    timezone_name: str = "Europe/Budapest"


class SolarIntelligence:
    def __init__(self, config: SolarIntelligenceConfig | None = None) -> None:
        self.config = config or SolarIntelligenceConfig()
        self.timezone = ZoneInfo(self.config.timezone_name)
        self.samples: deque[SolarSample] = deque()
        self.cloud_events: deque[CloudEvent] = deque()
        self.pending_events: list[CloudEvent] = []
        self.drop_started_at: datetime | None = None
        self.drop_reference_w = 0
        self.drop_minimum_w = 0
        self.recovery_candidate_at: datetime | None = None
        self.envelope_w: dict[int, float] = {}
        self.envelope_days = 0

    def restore_samples(self, samples: Iterable[SolarSample]) -> None:
        self.samples.clear()
        self.cloud_events.clear()
        self.pending_events.clear()
        self.drop_started_at = None
        self.recovery_candidate_at = None
        for sample in sorted(samples, key=lambda item: item.observed_at):
            self.observe(sample.observed_at, sample.pv_power_w)
        self.pending_events.clear()

    def set_envelope(self, envelope_w: dict[int, float], days: int) -> None:
        self.envelope_w = dict(envelope_w)
        self.envelope_days = max(0, days)

    def observe(self, observed_at: datetime, pv_power_w: float) -> bool:
        observed_at = observed_at.astimezone(UTC)
        if self.samples and observed_at <= self.samples[-1].observed_at:
            return False
        previous = list(self._samples_since(observed_at, 5 * 60))
        self.samples.append(SolarSample(observed_at, max(0.0, pv_power_w)))
        self._prune(observed_at)
        self._observe_cloud_event(observed_at, max(0.0, pv_power_w), previous)
        return True

    def drain_events(self) -> list[CloudEvent]:
        result = self.pending_events
        self.pending_events = []
        return result

    def snapshot(self, now: datetime, minimum_useful_pv_w: int) -> dict[str, Any]:
        now = now.astimezone(UTC)
        one = self._values_since(now, 60)
        five = self._values_since(now, 5 * 60)
        fifteen = self._values_since(now, 15 * 60)
        recent_events = [
            event for event in self.cloud_events if (now - event.started_at).total_seconds() <= 30 * 60
        ]
        recovered = [event for event in recent_events if event.kind == "cloud_recovered" and event.recovered]
        drop_count = len(recent_events) + int(self.drop_started_at is not None)
        recovery_count = len(recovered)
        recovery_durations = [event.duration_s for event in recovered if event.duration_s is not None]
        median_recovery_s = round(median(recovery_durations)) if recovery_durations else None
        drop_durations = [event.duration_s for event in recent_events if event.duration_s is not None]
        if self.drop_started_at is not None:
            drop_durations.append(max(0, round((now - self.drop_started_at).total_seconds())))
        median_drop_duration_s = round(median(drop_durations)) if drop_durations else None
        avg_5m = self._average(five)
        stddev_5m = self._stddev(five)
        slope_5m = self._slope_w_per_minute(now, 5 * 60)
        slope_15m = self._slope_w_per_minute(now, 15 * 60)
        variability = stddev_5m / max(500.0, avg_5m) if avg_5m is not None else 1.0
        slope_penalty = min(35.0, max(0.0, -(slope_5m or 0.0)) / 12.0)
        event_penalty = min(30.0, drop_count * 6.0)
        stability = round(max(0.0, min(100.0, 100.0 - variability * 100 - slope_penalty - event_penalty)))
        if stability < 45 or drop_count >= 4:
            volatility = "high"
        elif stability < 75 or drop_count >= 1:
            volatility = "medium"
        else:
            volatility = "low"

        bucket = self.bucket_for(now)
        expected_envelope_w = self.envelope_w.get(bucket)
        expected_window_min = self._expected_window_minutes(now, minimum_useful_pv_w)
        current_pv_w = self.samples[-1].pv_power_w if self.samples else None
        envelope_ratio_pct = (
            round(current_pv_w / expected_envelope_w * 100, 1)
            if current_pv_w is not None and expected_envelope_w
            else None
        )
        dynamic_grace_s = self._dynamic_grace(
            volatility,
            drop_count,
            recovery_count,
            median_recovery_s,
            slope_5m,
            expected_window_min,
        )
        return {
            "pv_sample_count": len(self.samples),
            "pv_avg_1m_w": self._rounded_average(one),
            "pv_avg_5m_w": self._rounded_average(five),
            "pv_avg_15m_w": self._rounded_average(fifteen),
            "pv_stddev_5m_w": self._rounded_stddev(five),
            "pv_stddev_15m_w": self._rounded_stddev(fifteen),
            "pv_slope_5m_w_per_min": self._rounded(slope_5m),
            "pv_slope_15m_w_per_min": self._rounded(slope_15m),
            "pv_drop_count_30m": drop_count,
            "pv_recovery_count_30m": recovery_count,
            "median_drop_duration_s": median_drop_duration_s,
            "median_recovery_s": median_recovery_s,
            "pv_stability_pct": stability,
            "cloud_volatility": volatility,
            "cloud_drop_active": self.drop_started_at is not None,
            "dynamic_grace_s": dynamic_grace_s,
            "expected_solar_window_min": expected_window_min,
            "solar_envelope_w": self._rounded(expected_envelope_w),
            "solar_envelope_ratio_pct": envelope_ratio_pct,
            "solar_envelope_days": self.envelope_days,
        }

    def bucket_for(self, value: datetime) -> int:
        utc_value = value.astimezone(UTC)
        return utc_value.hour * 4 + utc_value.minute // 15

    def learned_window_bounds(
        self,
        now: datetime,
        minimum_useful_pv_w: int,
        curve_w: dict[int, float] | None = None,
    ) -> tuple[datetime | None, datetime | None]:
        """Return today's primary viable learned window.

        Keeping the same interval for the whole local day gives dashboards a
        stable timeline before, during and after the window.  When a noisy
        curve contains multiple qualifying ranges, prefer the longest one,
        then the range with the most expected energy, then the earlier range.
        """
        local_now = now.astimezone(self.timezone)
        curve = self.envelope_w if curve_w is None else curve_w
        ranges: list[tuple[int, int]] = []
        start_bucket: int | None = None
        for bucket in range(97):
            qualifies = bucket < 96 and curve.get(bucket, 0) >= minimum_useful_pv_w
            if qualifies and start_bucket is None:
                start_bucket = bucket
            if start_bucket is not None and not qualifies:
                ranges.append((start_bucket, bucket))
                start_bucket = None
        if not ranges:
            return None, None
        start_bucket, end_bucket = max(
            ranges,
            key=lambda item: (
                item[1] - item[0],
                sum(curve.get(bucket, 0) for bucket in range(*item)),
                -item[0],
            ),
        )
        utc_midnight = datetime.combine(local_now.date(), time.min, tzinfo=UTC)
        start = (utc_midnight + timedelta(minutes=start_bucket * 15)).astimezone(self.timezone)
        end = (utc_midnight + timedelta(minutes=end_bucket * 15)).astimezone(self.timezone)
        return start, end

    def _observe_cloud_event(
        self,
        now: datetime,
        pv_power_w: float,
        previous: list[SolarSample],
    ) -> None:
        previous_values = [item.pv_power_w for item in previous]
        reference = max(previous_values, default=pv_power_w)
        if self.drop_started_at is None:
            if (
                reference >= self.config.drop_delta_w
                and pv_power_w <= reference * self.config.drop_ratio
                and reference - pv_power_w >= self.config.drop_delta_w
            ):
                self.drop_started_at = now
                self.drop_reference_w = round(reference)
                self.drop_minimum_w = round(pv_power_w)
                event = CloudEvent(
                    "cloud_drop_detected",
                    now,
                    now,
                    self.drop_reference_w,
                    self.drop_minimum_w,
                )
                self.pending_events.append(event)
            return

        self.drop_minimum_w = min(self.drop_minimum_w, round(pv_power_w))
        if pv_power_w >= self.drop_reference_w * self.config.recovery_ratio:
            if self.recovery_candidate_at is None:
                self.recovery_candidate_at = now
            if (now - self.recovery_candidate_at).total_seconds() >= self.config.recovery_confirm_s:
                duration_s = round((now - self.drop_started_at).total_seconds())
                event = CloudEvent(
                    "cloud_recovered",
                    now,
                    self.drop_started_at,
                    self.drop_reference_w,
                    self.drop_minimum_w,
                    duration_s,
                    True,
                )
                self.cloud_events.append(event)
                self.pending_events.append(event)
                self.drop_started_at = None
                self.recovery_candidate_at = None
        else:
            self.recovery_candidate_at = None

        if (
            self.drop_started_at is not None
            and (now - self.drop_started_at).total_seconds() > self.config.history_window_s
        ):
            event = CloudEvent(
                "cloud_drop_expired",
                now,
                self.drop_started_at,
                self.drop_reference_w,
                self.drop_minimum_w,
                round((now - self.drop_started_at).total_seconds()),
                False,
            )
            self.cloud_events.append(event)
            self.pending_events.append(event)
            self.drop_started_at = None
            self.recovery_candidate_at = None

    def _dynamic_grace(
        self,
        volatility: str,
        drop_count: int,
        recovery_count: int,
        median_recovery_s: int | None,
        slope_5m: float | None,
        expected_window_min: int | None,
    ) -> int:
        grace = self.config.base_grace_s
        recovery_rate = recovery_count / max(1, drop_count)
        if (
            recovery_count >= 2
            and recovery_rate >= 0.5
            and median_recovery_s is not None
            and median_recovery_s <= 5 * 60
        ):
            grace = 600 + min(300, max(0, drop_count - 2) * 60)
        elif (
            volatility == "high"
            and recovery_count >= 1
            and median_recovery_s is not None
            and median_recovery_s <= 5 * 60
        ):
            grace = 600
        if slope_5m is not None and slope_5m <= -150 and recovery_count == 0:
            grace = min(grace, 300)
        if expected_window_min is not None and expected_window_min < 10:
            grace = min(grace, 300)
        return max(
            self.config.minimum_grace_s,
            min(self.config.maximum_grace_s, grace),
        )

    def _expected_window_minutes(self, now: datetime, minimum_useful_pv_w: int) -> int | None:
        if self.envelope_days < 3 or not self.envelope_w:
            return None
        bucket = self.bucket_for(now)
        current_pv_w = self.samples[-1].pv_power_w if self.samples else 0
        remaining = 0
        for offset in range(24):
            expected = self.envelope_w.get((bucket + offset) % 96)
            if expected is None:
                return None
            effective = max(expected, current_pv_w) if offset == 0 else expected
            if effective < minimum_useful_pv_w:
                break
            remaining += 15
        return remaining

    def _prune(self, now: datetime) -> None:
        cutoff = now - timedelta(seconds=self.config.history_window_s)
        while self.samples and self.samples[0].observed_at < cutoff:
            self.samples.popleft()
        while self.cloud_events and self.cloud_events[0].started_at < cutoff:
            self.cloud_events.popleft()

    def _samples_since(self, now: datetime, seconds: int) -> Iterable[SolarSample]:
        cutoff = now - timedelta(seconds=seconds)
        return (item for item in self.samples if item.observed_at >= cutoff)

    def _values_since(self, now: datetime, seconds: int) -> list[float]:
        return [item.pv_power_w for item in self._samples_since(now, seconds)]

    def _slope_w_per_minute(self, now: datetime, seconds: int) -> float | None:
        samples = list(self._samples_since(now, seconds))
        if len(samples) < 3:
            return None
        origin = samples[0].observed_at
        x = [(item.observed_at - origin).total_seconds() / 60 for item in samples]
        y = [item.pv_power_w for item in samples]
        x_mean = sum(x) / len(x)
        y_mean = sum(y) / len(y)
        denominator = sum((value - x_mean) ** 2 for value in x)
        if denominator <= 0:
            return None
        return (
            sum((x_value - x_mean) * (y_value - y_mean) for x_value, y_value in zip(x, y, strict=True))
            / denominator
        )

    @staticmethod
    def _average(values: list[float]) -> float | None:
        return sum(values) / len(values) if values else None

    @staticmethod
    def _stddev(values: list[float]) -> float:
        return pstdev(values) if len(values) >= 2 else 0.0

    @classmethod
    def _rounded_average(cls, values: list[float]) -> int | None:
        return cls._rounded(cls._average(values))

    @classmethod
    def _rounded_stddev(cls, values: list[float]) -> int | None:
        return cls._rounded(cls._stddev(values)) if values else None

    @staticmethod
    def _rounded(value: float | None) -> int | None:
        return round(value) if value is not None else None
