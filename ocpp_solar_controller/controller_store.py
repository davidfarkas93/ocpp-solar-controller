"""Durable Phase 1 state, energy accounting, and session history."""

import json
import sqlite3
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from math import ceil
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .solar_intelligence import CloudEvent, SolarSample

COUNTER_NAMES = (
    "ev_energy_total_wh",
    "pv_to_ev_total_wh",
    "grid_to_ev_total_wh",
    "unclassified_energy_total_wh",
    "grid_to_ev_l1_total_wh",
    "grid_to_ev_l2_total_wh",
    "grid_to_ev_l3_total_wh",
    "auto_sessions_total",
    "manual_sessions_total",
    "controller_stops_total",
    "controller_restarts_total",
    "emma_interventions_total",
    "solar_windows_used_total",
    "solar_windows_rejected_total",
)


@dataclass(frozen=True, slots=True)
class EnergyAttribution:
    ev_wh: int
    pv_wh: int
    grid_wh: int
    unclassified_wh: int
    grid_phase_wh: tuple[int, int, int]


class ControllerStore:
    def __init__(self, path: Path, timezone_name: str = "Europe/Budapest") -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path)
        self.connection.row_factory = sqlite3.Row
        self.timezone = ZoneInfo(timezone_name)
        self._initialize()

    def _initialize(self) -> None:
        self.connection.executescript(
            """
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS runtime (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS counters (
                name TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id INTEGER,
                started_at TEXT NOT NULL,
                ended_at TEXT,
                mode TEXT NOT NULL,
                ownership TEXT NOT NULL,
                automatic_start INTEGER NOT NULL,
                energy_wh INTEGER NOT NULL DEFAULT 0,
                pv_energy_wh INTEGER NOT NULL DEFAULT 0,
                grid_energy_wh INTEGER NOT NULL DEFAULT 0,
                unclassified_energy_wh INTEGER NOT NULL DEFAULT 0,
                grid_l1_wh INTEGER NOT NULL DEFAULT 0,
                grid_l2_wh INTEGER NOT NULL DEFAULT 0,
                grid_l3_wh INTEGER NOT NULL DEFAULT 0,
                charging_s INTEGER NOT NULL DEFAULT 0,
                ocpp_limit_changes INTEGER NOT NULL DEFAULT 0,
                emma_interventions INTEGER NOT NULL DEFAULT 0,
                stop_reason TEXT
            );
            CREATE UNIQUE INDEX IF NOT EXISTS one_open_session
                ON sessions((ended_at IS NULL)) WHERE ended_at IS NULL;
            CREATE TABLE IF NOT EXISTS solar_samples (
                observed_at TEXT PRIMARY KEY,
                pv_power_w INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS solar_envelope (
                local_date TEXT NOT NULL,
                bucket INTEGER NOT NULL,
                max_pv_w INTEGER NOT NULL,
                sample_count INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(local_date, bucket)
            );
            CREATE TABLE IF NOT EXISTS cloud_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                started_at TEXT NOT NULL,
                ended_at TEXT NOT NULL,
                reference_power_w INTEGER NOT NULL,
                minimum_power_w INTEGER NOT NULL,
                duration_s INTEGER,
                recovered INTEGER
            );
            """
        )
        self.connection.executemany(
            "INSERT OR IGNORE INTO counters(name, value) VALUES(?, 0)",
            [(name,) for name in COUNTER_NAMES],
        )
        self._discard_completed_zero_energy_sessions()
        self.connection.commit()

    def _discard_completed_zero_energy_sessions(self) -> None:
        """Migrate legacy aborted attempts out of history and counters."""
        rows = self.connection.execute(
            """
            SELECT automatic_start, COUNT(*) AS session_count
            FROM sessions
            WHERE ended_at IS NOT NULL AND energy_wh <= 0
            GROUP BY automatic_start
            """
        ).fetchall()
        for row in rows:
            counter = "auto_sessions_total" if bool(row["automatic_start"]) else "manual_sessions_total"
            self.connection.execute(
                """
                UPDATE counters SET value = MAX(0, value - ?)
                WHERE name = ?
                """,
                (int(row["session_count"]), counter),
            )
        self.connection.execute(
            """
            DELETE FROM sessions
            WHERE ended_at IS NOT NULL AND energy_wh <= 0
            """
        )

    def close(self) -> None:
        self.connection.close()

    def _read_json(self, key: str) -> dict[str, Any]:
        row = self.connection.execute("SELECT value FROM runtime WHERE key = ?", (key,)).fetchone()
        if row is None:
            return {}
        try:
            value = json.loads(row["value"])
        except json.JSONDecodeError, TypeError:
            return {}
        return value if isinstance(value, dict) else {}

    def _write_json(self, key: str, value: dict[str, Any]) -> None:
        # The caller owns the transaction, including energy + checkpoint writes.
        self.connection.execute(
            "INSERT INTO runtime(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, json.dumps(value, separators=(",", ":"))),
        )

    def load_runtime(self) -> dict[str, Any]:
        return self._read_json("controller")

    def save_runtime(self, value: dict[str, Any]) -> None:
        with self.connection:
            self._write_json("controller", value)

    def load_policy_overrides(self) -> dict[str, bool | int | float]:
        return self._read_json("policy_overrides")

    def save_policy_overrides(self, value: dict[str, bool | int | float]) -> None:
        with self.connection:
            self._write_json("policy_overrides", value)

    def load_accounting_checkpoint(self) -> dict[str, Any]:
        return self._read_json("accounting")

    def save_accounting_checkpoint(
        self,
        meter_timestamp: datetime | None,
        total_energy_kwh: float | None,
    ) -> None:
        with self.connection:
            self._write_checkpoint(meter_timestamp, total_energy_kwh)

    def _write_checkpoint(self, meter_timestamp: datetime | None, total_energy_kwh: float | None) -> None:
        value = {
            "meter_timestamp": (
                meter_timestamp.astimezone(UTC).isoformat() if meter_timestamp is not None else None
            ),
            "total_energy_kwh": total_energy_kwh,
        }
        self._write_json("accounting", value)

    def clear_accounting_checkpoint(self) -> None:
        self.connection.execute("DELETE FROM runtime WHERE key = 'accounting'")
        self.connection.commit()

    def record_solar_sample(self, sample: SolarSample) -> bool:
        observed_at = sample.observed_at.astimezone(UTC)
        local = observed_at.astimezone(self.timezone)
        bucket = local.hour * 4 + local.minute // 15
        pv_power_w = max(0, round(sample.pv_power_w))
        with self.connection:
            cursor = self.connection.execute(
                "INSERT OR IGNORE INTO solar_samples(observed_at, pv_power_w) VALUES(?, ?)",
                (observed_at.isoformat(), pv_power_w),
            )
            if cursor.rowcount == 0:
                return False
            self.connection.execute(
                """
                INSERT INTO solar_envelope(
                    local_date, bucket, max_pv_w, sample_count
                ) VALUES(?, ?, ?, 1)
                ON CONFLICT(local_date, bucket) DO UPDATE SET
                    max_pv_w = MAX(max_pv_w, excluded.max_pv_w),
                    sample_count = sample_count + 1
                """,
                (local.date().isoformat(), bucket, pv_power_w),
            )
            sample_cutoff = observed_at - timedelta(minutes=30)
            envelope_cutoff = local.date() - timedelta(days=60)
            self.connection.execute(
                "DELETE FROM solar_samples WHERE observed_at < ?",
                (sample_cutoff.isoformat(),),
            )
            self.connection.execute(
                "DELETE FROM solar_envelope WHERE local_date < ?",
                (envelope_cutoff.isoformat(),),
            )
        return True

    def recent_solar_samples(self) -> list[SolarSample]:
        rows = self.connection.execute(
            "SELECT observed_at, pv_power_w FROM solar_samples ORDER BY observed_at"
        ).fetchall()
        return [
            SolarSample(
                datetime.fromisoformat(row["observed_at"]).astimezone(UTC),
                float(row["pv_power_w"]),
            )
            for row in rows
        ]

    def solar_envelope(self) -> tuple[dict[int, float], int]:
        rows = self.connection.execute(
            "SELECT local_date, bucket, max_pv_w FROM solar_envelope ORDER BY bucket, max_pv_w"
        ).fetchall()
        return self._curve(rows, percentile=90, minimum_days=3)

    def seasonal_operating_curve(
        self,
        window_days: int,
        percentile_pct: int,
        minimum_days: int,
    ) -> tuple[dict[int, float], int]:
        """Build a recent, clear-ish curve for seasonal start policy."""
        latest_row = self.connection.execute(
            "SELECT MAX(local_date) AS latest FROM solar_envelope"
        ).fetchone()
        if latest_row is None or latest_row["latest"] is None:
            return {}, 0
        latest = date.fromisoformat(str(latest_row["latest"]))
        cutoff = latest - timedelta(days=window_days - 1)
        rows = self.connection.execute(
            "SELECT local_date, bucket, max_pv_w FROM solar_envelope "
            "WHERE local_date >= ? ORDER BY bucket, max_pv_w",
            (cutoff.isoformat(),),
        ).fetchall()
        return self._curve(rows, percentile_pct, minimum_days)

    def _curve(
        self, rows: list[sqlite3.Row], percentile: int, minimum_days: int
    ) -> tuple[dict[int, float], int]:
        by_bucket = defaultdict(list)
        days = set()
        for day, bucket, power in rows:
            by_bucket[self._utc_bucket(day, bucket)].append(power)
            days.add(day)
        curve = {
            bucket: float(sorted(values)[ceil(len(values) * percentile / 100) - 1])
            for bucket, values in by_bucket.items()
            if len(values) >= minimum_days
        }
        return curve, len(days)

    def _utc_bucket(self, local_date: str, local_bucket: int) -> int:
        """Normalize a stored civil-time bucket across DST boundaries."""
        local_day = date.fromisoformat(local_date)
        local_value = datetime(
            local_day.year,
            local_day.month,
            local_day.day,
            local_bucket // 4,
            local_bucket % 4 * 15,
            tzinfo=self.timezone,
        )
        utc_value = local_value.astimezone(UTC)
        return utc_value.hour * 4 + utc_value.minute // 15

    def record_cloud_event(self, event: CloudEvent) -> None:
        self.connection.execute(
            """
            INSERT INTO cloud_events(
                event_type, started_at, ended_at, reference_power_w,
                minimum_power_w, duration_s, recovered
            ) VALUES(?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.kind,
                event.started_at.astimezone(UTC).isoformat(),
                event.timestamp.astimezone(UTC).isoformat(),
                event.reference_power_w,
                event.minimum_power_w,
                event.duration_s,
                int(event.recovered) if event.recovered is not None else None,
            ),
        )
        self.connection.commit()

    def counters(self) -> dict[str, float]:
        return {
            row["name"]: float(row["value"])
            for row in self.connection.execute("SELECT name, value FROM counters")
        }

    def increment(self, name: str, amount: float = 1) -> None:
        self.connection.execute(
            "UPDATE counters SET value = value + ? WHERE name = ?",
            (amount, name),
        )
        self.connection.commit()

    def open_session(
        self,
        transaction_id: int | None,
        started_at: datetime,
        mode: str,
        ownership: str,
    ) -> bool:
        existing = self.connection.execute("SELECT id FROM sessions WHERE ended_at IS NULL").fetchone()
        if existing is not None:
            return False
        automatic = ownership == "solar"
        self.connection.execute(
            """
            INSERT INTO sessions(
                transaction_id, started_at, mode, ownership, automatic_start
            ) VALUES(?, ?, ?, ?, ?)
            """,
            (
                transaction_id,
                started_at.astimezone(UTC).isoformat(),
                mode,
                ownership,
                int(automatic),
            ),
        )
        self.increment("auto_sessions_total" if automatic else "manual_sessions_total")
        return True

    def update_open_session_transaction(self, transaction_id: int) -> None:
        self.connection.execute(
            """
            UPDATE sessions SET transaction_id = ?
            WHERE ended_at IS NULL AND transaction_id IS NULL
            """,
            (transaction_id,),
        )
        self.connection.commit()

    def add_energy(
        self,
        value: EnergyAttribution,
        charging_s: int,
        *,
        checkpoint: tuple[datetime, float] | None = None,
    ) -> None:
        additions = {
            "ev_energy_total_wh": value.ev_wh,
            "pv_to_ev_total_wh": value.pv_wh,
            "grid_to_ev_total_wh": value.grid_wh,
            "unclassified_energy_total_wh": value.unclassified_wh,
            "grid_to_ev_l1_total_wh": value.grid_phase_wh[0],
            "grid_to_ev_l2_total_wh": value.grid_phase_wh[1],
            "grid_to_ev_l3_total_wh": value.grid_phase_wh[2],
        }
        with self.connection:
            self.connection.executemany(
                "UPDATE counters SET value = value + ? WHERE name = ?",
                [(amount, name) for name, amount in additions.items()],
            )
            session = self.connection.execute(
                """
                UPDATE sessions SET
                    energy_wh = energy_wh + ?,
                    pv_energy_wh = pv_energy_wh + ?,
                    grid_energy_wh = grid_energy_wh + ?,
                    unclassified_energy_wh = unclassified_energy_wh + ?,
                    grid_l1_wh = grid_l1_wh + ?,
                    grid_l2_wh = grid_l2_wh + ?,
                    grid_l3_wh = grid_l3_wh + ?,
                    charging_s = charging_s + ?
                WHERE ended_at IS NULL
                """,
                (
                    value.ev_wh,
                    value.pv_wh,
                    value.grid_wh,
                    value.unclassified_wh,
                    *value.grid_phase_wh,
                    charging_s,
                ),
            )

            if checkpoint is not None:
                if session.rowcount != 1:
                    raise RuntimeError("Cannot credit energy without an open session")
                self._write_checkpoint(*checkpoint)

    def increment_session(self, column: str) -> None:
        if column not in {"ocpp_limit_changes", "emma_interventions"}:
            raise ValueError(f"unsupported session counter: {column}")
        self.connection.execute(f"UPDATE sessions SET {column} = {column} + 1 WHERE ended_at IS NULL")
        self.connection.commit()

    def close_session(self, ended_at: datetime, stop_reason: str) -> bool:
        """Close a real energy session and discard zero-energy transactions."""
        row = self.connection.execute(
            """
            SELECT id, automatic_start, energy_wh
            FROM sessions WHERE ended_at IS NULL
            """
        ).fetchone()
        if row is None:
            return False
        if int(row["energy_wh"]) <= 0:
            counter = "auto_sessions_total" if bool(row["automatic_start"]) else "manual_sessions_total"
            with self.connection:
                self.connection.execute("DELETE FROM sessions WHERE id = ?", (row["id"],))
                self.connection.execute(
                    """
                    UPDATE counters SET value = MAX(0, value - 1)
                    WHERE name = ?
                    """,
                    (counter,),
                )
            return False
        self.connection.execute(
            """
            UPDATE sessions SET ended_at = ?, stop_reason = ?
            WHERE id = ?
            """,
            (ended_at.astimezone(UTC).isoformat(), stop_reason, row["id"]),
        )
        self.connection.commit()
        return True

    def session_snapshot(self) -> dict[str, Any]:
        row = self.connection.execute("SELECT * FROM sessions WHERE ended_at IS NULL").fetchone()
        if row is None:
            return {
                "session_energy_kwh": 0,
                "session_pv_energy_kwh": 0,
                "session_grid_energy_kwh": 0,
                "session_unclassified_energy_kwh": 0,
                "session_pv_share_pct": None,
                "session_charging_s": 0,
            }
        total = float(row["energy_wh"])
        pv = float(row["pv_energy_wh"])
        return {
            "session_energy_kwh": round(total / 1000, 3),
            "session_pv_energy_kwh": round(pv / 1000, 3),
            "session_grid_energy_kwh": round(float(row["grid_energy_wh"]) / 1000, 3),
            "session_unclassified_energy_kwh": round(float(row["unclassified_energy_wh"]) / 1000, 3),
            "session_pv_share_pct": round(pv / total * 100, 1) if total > 0 else None,
            "session_charging_s": int(row["charging_s"]),
        }

    def recent_sessions(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.connection.execute("SELECT * FROM sessions ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [self._session_dict(row) for row in rows]

    def last_completed_session(self) -> dict[str, Any] | None:
        row = self.connection.execute(
            "SELECT * FROM sessions WHERE ended_at IS NOT NULL ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return self._session_dict(row) if row is not None else None

    def period_aggregates(self, now: datetime) -> dict[str, Any]:
        local_now = now.astimezone(self.timezone)
        starts = {
            "day": local_now.replace(hour=0, minute=0, second=0, microsecond=0),
            "month": local_now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
            "year": local_now.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0),
        }
        ends = {
            "day": starts["day"] + timedelta(days=1),
            "month": (
                starts["month"].replace(year=starts["month"].year + 1, month=1)
                if starts["month"].month == 12
                else starts["month"].replace(month=starts["month"].month + 1)
            ),
            "year": starts["year"].replace(year=starts["year"].year + 1),
        }
        result: dict[str, Any] = {}
        for period, local_start in starts.items():
            start = local_start.astimezone(UTC).isoformat()
            end = ends[period].astimezone(UTC).isoformat()
            row = self.connection.execute(
                """
                SELECT
                    COUNT(*) AS session_count,
                    COALESCE(SUM(energy_wh), 0) AS energy_wh,
                    COALESCE(SUM(pv_energy_wh), 0) AS pv_energy_wh,
                    COALESCE(SUM(grid_energy_wh), 0) AS grid_energy_wh,
                    COALESCE(SUM(unclassified_energy_wh), 0) AS unclassified_energy_wh,
                    COALESCE(SUM(charging_s), 0) AS charging_s
                FROM sessions
                WHERE started_at >= ? AND started_at < ?
                """,
                (start, end),
            ).fetchone()
            total = int(row["energy_wh"])
            pv = int(row["pv_energy_wh"])
            result.update(
                {
                    f"{period}_session_count": int(row["session_count"]),
                    f"{period}_energy_kwh": round(total / 1000, 3),
                    f"{period}_pv_energy_kwh": round(pv / 1000, 3),
                    f"{period}_grid_energy_kwh": round(int(row["grid_energy_wh"]) / 1000, 3),
                    f"{period}_unclassified_energy_kwh": round(int(row["unclassified_energy_wh"]) / 1000, 3),
                    f"{period}_pv_share_pct": (round(pv / total * 100, 1) if total > 0 else None),
                    f"{period}_charging_s": int(row["charging_s"]),
                }
            )
        return result

    @staticmethod
    def _session_dict(row: sqlite3.Row) -> dict[str, Any]:
        item = dict(row)
        started_at = datetime.fromisoformat(item["started_at"])
        ended_at = (
            datetime.fromisoformat(item["ended_at"]) if item["ended_at"] is not None else datetime.now(UTC)
        )
        energy_wh = int(item["energy_wh"])
        pv_energy_wh = int(item["pv_energy_wh"])
        item.update(
            session_id=f"{item['started_at']}-{item['transaction_id'] or item['id']}",
            duration_s=max(0, round((ended_at - started_at).total_seconds())),
            pv_share_pct=(round(pv_energy_wh / energy_wh * 100, 2) if energy_wh > 0 else None),
            energy_kwh=round(energy_wh / 1000, 3),
            pv_energy_kwh=round(pv_energy_wh / 1000, 3),
            grid_energy_kwh=round(int(item["grid_energy_wh"]) / 1000, 3),
            unclassified_energy_kwh=round(int(item["unclassified_energy_wh"]) / 1000, 3),
            grid_energy_l1_wh=int(item["grid_l1_wh"]),
            grid_energy_l2_wh=int(item["grid_l2_wh"]),
            grid_energy_l3_wh=int(item["grid_l3_wh"]),
        )
        return item
