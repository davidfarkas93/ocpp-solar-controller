# Charging controls and telemetry

## Admission and recovery

The charger must use the configured source IP and negotiate `ocpp1.6`.
In the default allowlist mode, an unrecognized or missing tag receives
`Invalid` on Authorize and StartTransaction. A rejected start returns the
unassigned sentinel 0 without consuming an ID or changing session ownership.
Remote starts require the configured remote tag to be allowed. StopTransaction
remains independent of the start policy. See [migration settings](../README.md#upgrading-an-existing-installation)
for the explicit trusted-client option.

A delayed or duplicate stop cannot close a different transaction. The charger
receives a normal stop acknowledgement without changing the current profile,
pending stop or ownership. Stops with an invalid or absent ID are ignored.
Meter values with a conflicting transaction ID cannot reassign the session.
Connector-wide readings without an ID remain supported. Journal recovery uses
the same rules. An Available notification for a nonzero connector still ends
the session.

Each valid meter delta, its session and lifetime totals, and the meter
checkpoint commit in one SQLite transaction. Only then does the controller
advance its in-memory checkpoint. Duplicate and older samples are ignored.

## Explicit start and stop

The request state and last request timestamp are exposed as diagnostic MQTT
entities. The retired legacy Start/Stop buttons and their MQTT subscriptions
are deleted, so the old HA auto-start automation cannot operate even if
somebody accidentally enables it. Explicit manual control uses
`button.ev_charge_now_start`, the optional power-only
`button.ev_charge_now_max` preset, `button.ev_return_to_automatic`, and the
separate `button.ev_charge_stop`.

An OCPP `Accepted` response is only command acknowledgement. The bridge reports
the start as `Waiting for charging` until it observes either a `Charging`
`StatusNotification` or at least the configured measured power. If neither is
seen before the timeout, the result becomes `Failed` and the diagnostic error
contains the reason. This prevents the PV-preferred failure mode (accepted
remote start and a transaction, but no physical charging) from appearing as a
successful start.

`Stop charging` sends `RemoteStopTransaction` only when the bridge has both an
active transaction and its integer OCPP transaction ID. The ID assigned in the
`StartTransaction` response is persisted and recoverable from the event log;
later `MeterValues` can recover a missing ID. With no active ID, the button is a safe
no-op. Repeated presses while the same stop is pending do not send another OCPP
call. `Accepted - waiting for stop` becomes `Stopped` only after the matching
`StopTransaction` or an `Available` status, otherwise it times out as `Failed`.

Runtime configuration:

```dotenv
OCPP_REMOTE_START_ID_TAG=HA_AUTO_CHARGE
OCPP_REMOTE_START_CONFIRM_TIMEOUT_S=300
OCPP_REMOTE_START_CONFIRM_POWER_KW=0.1
OCPP_REMOTE_STOP_CONFIRM_TIMEOUT_S=120
OCPP_SMART_CHARGING_PROFILE_ID=1000
OCPP_SMART_CHARGING_STACK_LEVEL=10
OCPP_SMART_CHARGING_MIN_W=4500
OCPP_SMART_CHARGING_MAX_W=11000
OCPP_SMART_CHARGING_STEP_W=100
CONTROLLER_CHARGE_NOW_MIN_W=4200
```

## Smart Charging power limit

Home Assistant discovers a `Charging power limit` MQTT number and a
`Clear charging power limit` button. The number is deliberately expressed in
watts because this SCharger advertises power as its allowed OCPP charging-rate
unit. For example, `5500` means a maximum of 5.5 kW; it does not mean 5500 A or
5.5 A.

The bridge sends the limit as OCPP 1.6 `SetChargingProfile` on connector 1 with
the active transaction ID, profile ID 1000, stack level 10, purpose `TxProfile`,
kind `Relative`, rate unit `W`, and a single period beginning at zero. Clearing
targets the same profile ID, connector and purpose, so profiles not owned by
this bridge are not removed. A limit cannot be sent or cleared without a valid
active transaction ID. Repeating an identical accepted limit or a request
already in flight is a no-op.

The MQTT number is constrained to 4500-11000 W in 100 W steps. Values outside
that range are rejected locally and are never sent to the charger. Diagnostic
entities expose the last request time, `Requested` / `Accepted` / `Cleared` /
`Failed` state, and the last error. The displayed number changes only after the
charger returns `Accepted`.

The legacy manual limit and clear controls are accepted only while controller
mode is `Off`. This prevents a user-set profile and the active controller from
fighting over the same transaction.

This is a ceiling, not a power demand. The vehicle may draw less, and EMMA may
reduce the value further or pause output entirely to protect the main breaker.
The bridge does not send current limits, phase commands, Modbus writes, or
Huawei configuration changes.

## Assisted-charging controller

Home Assistant discovers a `Charging mode` select with three explicit modes:

- `Off`: initial default. It sends no automatic action and
  deliberately leaves an already active transaction unchanged.
- `Solar`: deterministic phase-aware control based on fresh site telemetry.
- `Always`: automatically starts a ready vehicle at the configured 11 kW site
  ceiling, remains selected after a session ends, and starts again after the
  next plug-in subject to the restart cooldown.

The selected mode, transaction budget, cooldown, OCPP calibration and active
transaction ownership survive bridge restarts in `controller.sqlite3`. Solar
controls only transactions it started itself; a local/FusionSolar/unknown
transaction is exposed as `external` and is not adopted. When an active
transaction ends for any reason other than the controller's own Solar low-PV
stop or an already observed EV disconnect, automatic starts are latched off for
the rest of that plug-in cycle. This covers vehicle-side charge-limit stops,
FusionSolar/local stops, the MQTT Stop button and controller safety stops. The
selected persistent mode is saved and restored only after OCPP `Available`
confirms that the cable has been removed. The `Available` edge is evaluated
immediately rather than waiting for the periodic controller loop, so a brief
state between unplug and replug also releases the latch. The latch and return
mode survive a bridge restart. An explicit mode selection supersedes the latch.

The sole restart-without-unplug exception is Solar's own
`controller_low_pv` stop after grace: it retains Solar mode, observes the normal
cooldown, and may start a new transaction if PV becomes sufficient again.

The retired automatic-start implementation is not used by any mode. `Solar`
requires a vehicle in OCPP `Preparing`, an adaptive qualifying PV window,
available transaction budget and fresh three-phase telemetry.
`RemoteStartTransaction Accepted` is not success: the state remains
`START_PENDING` until `Charging` or at least 100 W measured charger power is
observed. A transaction that fails this confirmation is stopped instead of
being counted as a successful charge. Cleanup takes precedence over a bridge
confirmation timeout or charger fault: if a transaction ID already exists,
the controller still sends `RemoteStopTransaction` and waits for the
transaction to end instead of leaving a stale transaction behind. The initial
Watt-based `TxProfile` is included in `RemoteStartTransaction` so the charger
receives the limit before power can ramp up; the normal transaction-bound
`SetChargingProfile` is still sent after the transaction ID appears.

`ConnectorLockFailure` is exposed as its own controller reason instead of a
generic start failure. If no transaction exists, automatic starts are inhibited
for the rest of the plug-in cycle immediately. If a transaction was already
created, confirmation-timeout cleanup stops it first; no second RemoteStart is
sent against the same cable connection.

The first controller envelope is intentionally conservative: Solar starts at
the transaction-safe 4.5 kW OCPP ceiling and considers higher profiles in
100 W steps up to a 5.0 kW actual-power target. Candidate PV/grid attribution
uses the calibrated expected actual EV power, not the raw TxProfile number.
At most 1.5 kW grid assistance is allowed to start and at most 3.0 kW while a
Solar transaction is already running. The separate running threshold
provides hysteresis: crossing the start threshold does not interrupt an active
transaction; crossing the running threshold begins low-PV grace. Other defaults
are 30 seconds and 300 W between limit changes, seven-minute low-PV grace,
15-minute minimum runtime and ten-minute restart cooldown. The controller never
uses a zero or sub-stable `TxProfile` as a pause because
charger tests showed that this ends the transaction. It uses the safe
`RemoteStopTransaction` path after grace instead.

### Temporary Charge Now override

Home Assistant discovers `number.ev_charge_now_power` (4.2-11 kW desired
actual power),
`select.ev_charge_now_duration`, `button.ev_charge_now_start`, the optional
11 kW preset `button.ev_charge_now_max`, and
`button.ev_return_to_automatic`. Charge Now is not a persistent charging mode:
it is a temporary override layered over the selected `Off`, `Solar`, or
`Always` base mode. The Max button only changes the number value; it does not
arm or start charging. Repeated Start presses while Charge Now is
already armed or owns an active transaction are ignored without changing its
timer, power, or transaction.

An unplugged Start enters `CHARGE_NOW_ARMED`. Plugging the vehicle in later
causes one `RemoteStartTransaction`. The duration starts only after a valid
transaction ID and either OCPP `Charging` or at least 100 W measured power are
visible. The retained `base_mode`, `charge_now_return_mode`,
`charge_now_armed_at`, `charge_now_started_at`, and `charge_now_expires_at`
values survive restarts; an armed request has no expiry and therefore cannot
lose time while waiting.

If a Solar or external transaction is already physically charging, Start
adopts the existing transaction ID, changes ownership to `charge_now`, and
applies the selected TxProfile without a new RemoteStart or contactor cycle.
At expiry, manual Return to Automatic, or natural transaction end, the override
is cleared and control returns to its saved base mode. `Solar` takes over the
same transaction and applies its normal adaptive/grace policy; `Always` keeps
the same transaction charging without a contactor cycle; `Off` stops an active
Charge Now-owned transaction. `Until stopped` removes only the time expiry—it
does not turn Charge Now into a persistent mode. For persistent charging after
future plug-ins, select `Always`. The separate Stop button cancels the override,
temporarily inhibits automatic starts until unplug, and uses idempotent
`RemoteStopTransaction`; it does not erase the selected persistent base mode.

Changing `number.ev_charge_now_power` during an active Charge Now transaction
applies the newly calibrated TxProfile immediately. Explicit user changes
bypass Solar's 30-second/300 W update filters, but identical limits remain
idempotent and the existing transaction and Charge Now timer are preserved.
The requested actual target, accepted charger ceiling and in-flight request are
published separately as `sensor.ev_target_power`,
`sensor.ev_active_ocpp_limit` and `sensor.ev_pending_ocpp_limit`. The legacy
`sensor.ev_requested_power` remains an alias of the accepted active ceiling.
Rejected or timed-out profile changes keep the previous active value visible
and expose the failure through the existing charging-limit status/error fields.

The removed Solar Boost discovery topics are explicitly tombstoned so retained
MQTT discovery cannot leave obsolete Home Assistant entities behind. Legacy
Boost fields in an older runtime record are ignored and disappear on the next
save.

Solar validates three active phases over consecutive MeterValues samples. It
also exposes probable EMMA limiting when measured EV power remains materially
below an accepted OCPP ceiling; while this overlay is active, it does not raise
the ceiling to compensate. Requested-to-actual power calibration is learned
from stable three-phase samples and persisted instead of using a permanent
hard-coded multiplier.

## Local solar intelligence (Phase 2)

The forecast-free intelligence layer consumes only the retained EMMA MQTT
telemetry. It maintains rolling 1, 5 and 15 minute PV averages, 5 and 15 minute
standard deviations and slopes, plus cloud-drop and confirmed-recovery events
over the last 30 minutes. Derived `PV stability` (0-100%) and `Cloud
volatility` (`low`, `medium`, `high`) are published as canonical Home Assistant
entities.

A cloud drop begins after at least a 700 W and 30% decline from the recent
five-minute reference. Recovery requires PV to return to at least 85% of that
reference for 30 seconds. Repeated drops with fast recoveries extend the
low-PV grace from the seven-minute base toward 10-15 minutes. A strong falling
trend or a learned solar window shorter than ten minutes shortens grace toward
four to five minutes. The 15-minute minimum session runtime remains an
independent lower bound before any automatic stop.

Each 15-minute Europe/Budapest time bucket stores the daily maximum PV power
for 60 days in SQLite. The 90th percentile becomes the learned clear-ish local
solar envelope, naturally including seasonal changes and site shading. At
least three recorded days are required before the envelope can reject a short
window. It never overrides fresh EMMA measurements.

### Seasonal adaptive hybrid policy

Seasonal start adaptation uses a second, recent operating curve instead of a
single PV peak. For every 15-minute bucket it takes the 75th percentile of the
last 21 days, after at least seven days have been recorded. It then measures
the longest contiguous interval above the baseline useful-PV threshold and
the energy capturable inside that interval. This reflects whether recent days
can actually sustain a useful charging session; an isolated high peak no
longer makes October or winter look like summer.

With the deploy defaults, a 420-minute useful interval carrying at least
24 kWh keeps the 1.5 kW PV-first start grid-assist threshold. An interval of
180 minutes or less, or less than 12 kWh capturable energy, enables the bounded
2.5 kW winter ceiling. Values between the endpoints interpolate in 100 W
steps, using whichever of duration or energy indicates the weaker season. A
backtest against the current October curve (about 345 useful minutes and
20.3 kWh) selects roughly 31% adaptation, or a 1.8 kW start limit.

The original 60-day 90th-percentile capacity envelope remains separate. It is
used for the learned Solar window and the 3.0 kW transient tolerance of an
already-running session. Outside that learned window, the active session falls
back to the effective seasonal start limit and crossing it begins low-PV
grace. Fresh three-phase EMMA telemetry remains authoritative.

Minimum useful PV is derived rather than configured separately from the
calibrated expected actual power at the 4.5 kW minimum TxProfile minus the
effective start grid-assist threshold. With a learned request-to-actual ratio
of 0.9534 this is about 2.79 kW at the 1.5 kW summer start threshold and about
1.79 kW at the 2.5 kW winter ceiling. The learned envelope uses this derived
value when estimating the remaining useful solar window.

The layer is enabled by default but has no effect until the recent operating
curve has seven days. Home Assistant discovers
`switch.ev_policy_seasonal_adaptive_enabled` plus number entities for the
operating window, percentile, maturity, duration/energy endpoints and seasonal
start ceiling. Runtime overrides are persisted and can be reset with the
existing policy reset button. Diagnostic entities expose:

- `sensor.ev_seasonal_policy_state`: `learning`, `pv_first`,
  `adaptive_hybrid`, `winter_hybrid` or `disabled`;
- `sensor.ev_seasonal_policy_factor`: interpolation percentage;
- `sensor.ev_seasonal_envelope_peak`: 60-day capacity-envelope peak (a
  diagnostic, no longer the seasonal start input);
- `sensor.ev_seasonal_operating_days`: recent days represented;
- `sensor.ev_seasonal_operating_baseline_pv`: baseline used to measure the
  recent curve;
- `sensor.ev_seasonal_operating_window`: longest useful recent interval;
- `sensor.ev_seasonal_operating_capture`: capturable energy in that interval;
- `sensor.ev_effective_start_grid_assist`: current seasonally adjusted hard
  start limit;
- `sensor.ev_running_grid_assist`: active-session grace threshold;
- `sensor.ev_minimum_useful_pv`: derived PV level used for learned-window
  estimation.

Deploy defaults:

```dotenv
CONTROLLER_SEASONAL_ADAPTIVE_ENABLED=true
CONTROLLER_SEASONAL_MIN_ENVELOPE_DAYS=3
CONTROLLER_SEASONAL_OPERATING_WINDOW_DAYS=21
CONTROLLER_SEASONAL_OPERATING_MIN_DAYS=7
CONTROLLER_SEASONAL_OPERATING_PERCENTILE_PCT=75
CONTROLLER_SEASONAL_LOW_WINDOW_MIN=180
CONTROLLER_SEASONAL_HIGH_WINDOW_MIN=420
CONTROLLER_SEASONAL_LOW_CAPTURE_KWH=12
CONTROLLER_SEASONAL_HIGH_CAPTURE_KWH=24
CONTROLLER_START_GRID_ASSIST_W=1500
CONTROLLER_RUNNING_GRID_ASSIST_W=3000
CONTROLLER_SEASONAL_START_GRID_ASSIST_MAX_W=2500
```

### Solar readiness dashboard contract

The controller publishes a canonical recommendation for deciding whether it
is useful to connect the car in Solar mode. Dashboards should display this
state instead of independently rebuilding the charging policy from raw PV and
grid measurements:

- `sensor.ev_solar_readiness`: `ready_now`, `connect_and_wait`, `marginal`,
  `too_late_today`, `learning` or `telemetry_unavailable`;
- `sensor.ev_solar_readiness_reason`: human-readable explanation;
- `sensor.ev_next_solar_window_start` and `sensor.ev_solar_window_end`:
  boundaries of today's primary learned interval; they remain available after
  it ends so the dashboard keeps a stable daily timeline;
- `sensor.ev_solar_window_remaining`: useful minutes remaining in that
  interval;
- `sensor.ev_expected_solar_charge`: expected capturable Solar energy;
- `sensor.ev_solar_readiness_threshold`: the 100 W-stabilized PV threshold
  used to select the displayed interval;
- `binary_sensor.ev_solar_window_active`: whether the current time is inside
  the recent learned useful interval;
- `binary_sensor.ev_capacity_solar_window_active`: whether the controller is
  inside the longer-term capacity window used for running-session tolerance.

The displayed interval is derived from the recent 21-day 75th-percentile
operating curve and a minimum-useful-PV threshold rounded to 100 W. The
rounding prevents small OCPP calibration changes from moving an endpoint by a
whole 15-minute bucket. If the learned curve contains multiple qualifying
ranges, the longest interval is displayed, with expected energy and earlier
start used as tie-breakers. Its remaining duration becomes zero after the end;
timestamps become unavailable only while learning, when no useful interval
exists, or when the data is unavailable. Historical civil-time buckets are
normalized to UTC using each sample's date, so both spring and autumn
daylight-saving changes keep the curve aligned with the Sun. The 60-day
90th-percentile capacity
envelope remains independent and controls only learned capacity diagnostics
and the transient running-session grid-assist window.

Fresh EMMA telemetry is authoritative, so sufficiently good live conditions
can produce `ready_now` even outside the learned interval. Until the operating
curve has enough recent days, the recommendation is `learning` unless live
conditions already satisfy the start policy.

The hard start grid-assist check runs before confidence. Start confidence
combines the qualifying candidate's PV share
with local stability and, when the envelope is mature, expected captured PV
energy. Stable low-volatility PV can reduce the qualifying window to three
minutes; high volatility can extend it to 7.5 minutes, and transaction pressure
raises the confidence threshold. Charge Now remains independent of all Solar
start budgets and intelligence decisions.

Phase 2 publishes cloud lifecycle events and discovers `ev_pv_stability`,
`ev_cloud_volatility`, `ev_expected_solar_window`, `ev_dynamic_grace`, rolling
PV statistics, drop/recovery counts, envelope values and expected PV capture.

Initial Phase 2 policy settings:

```dotenv
CONTROLLER_DYNAMIC_GRACE_MIN_S=240
CONTROLLER_DYNAMIC_GRACE_MAX_S=900
CONTROLLER_ADAPTIVE_START_MIN_S=180
CONTROLLER_ADAPTIVE_START_MAX_S=600
CONTROLLER_MINIMUM_EXPECTED_WINDOW_MIN=15
CONTROLLER_MINIMUM_EXPECTED_CAPTURE_KWH=0.5
```

## Optional forecast intelligence (Phase 3)

Phase 3 is a strictly optional secondary layer. The deterministic controller
and all Phase 2 local intelligence continue to work when no forecast publisher
exists, when the feature is disabled, or when forecast data is missing, stale,
expired or invalid. Forecast data never creates a charging opportunity, never
sets OCPP power directly and never overrides fresh EMMA/grid measurements.

Publish retained QoS 1 JSON to `scharger/controller/input/forecast`:

```json
{
  "timestamp": "2026-09-22T12:00:00+02:00",
  "valid_until": "2026-09-22T13:30:00+02:00",
  "provider": "open-meteo",
  "cloud_cover_now_pct": 35,
  "cloud_cover_next_30m_pct": 55,
  "cloud_cover_next_60m_pct": 75,
  "solar_irradiance_now_w_m2": 620,
  "solar_irradiance_next_30m_w_m2": 480,
  "solar_irradiance_next_60m_w_m2": 260,
  "precipitation_probability_pct": 20,
  "weather_condition": "partlycloudy"
}
```

`timestamp` plus at least one forecast signal is required. Every other field
is optional. Percentages must be 0–100 and irradiance 0–2000 W/m². Out-of-order
updates are ignored. By default a forecast is stale after 90 minutes;
`valid_until` can expire it sooner. An invalid update immediately removes the
previous forecast influence instead of silently continuing with old data.

The layer classifies the near-term trend as `improving`, `stable` or
`worsening`, derives a conservative 15/30/60-minute forecast window, and
combines it with the learned local envelope. Its confidence adjustment is
bounded to ±15 points. Its grace adjustment is bounded to +180/-120 seconds,
then clamped again to the global 4–15 minute grace range. A forecast-only short
window is not a hard veto: it can lower confidence, while only measured/local
policy can independently reject a start.

Phase 3 publishes `forecast_updated`, `forecast_stale` and `forecast_invalid`
events and exposes
forecast availability, freshness, quality, trend, provider inputs, effective
window and both bounded adjustments through MQTT Discovery entities.

```dotenv
CONTROLLER_FORECAST_ENABLED=true
CONTROLLER_FORECAST_STALE_S=5400
CONTROLLER_FORECAST_MAX_CONFIDENCE_ADJUSTMENT=15
CONTROLLER_FORECAST_MAX_GRACE_EXTENSION_S=180
CONTROLLER_FORECAST_MAX_GRACE_REDUCTION_S=120
```

No Home Assistant forecast source is required by the bridge. An HA publisher
can use Open-Meteo, Solcast or another provider as long as it emits this
provider-neutral MQTT contract.

## Runtime policy overrides

Operational charging policy can be tuned through Home Assistant MQTT Discovery
number entities without rebuilding the container. Configuration precedence is
explicit and per key:

```text
built-in default < deploy-time environment < persistent runtime override
```

Runtime overrides are stored in the controller SQLite database and therefore
survive daemon and container restarts. A deploy-time environment change affects
an overridden key only after that key is reset. The controller state publishes
the deploy baseline, effective values, active overrides and the source of every
key. `sensor.ev_policy_overrides` exposes the same information as attributes.

Home Assistant number commands use individual non-retained topics such as:

```text
scharger/controller/command/policy/low_pv_grace_s
```

For atomic multi-key changes publish non-retained JSON to
`scharger/controller/command/policy`:

```json
{
  "set": {
    "dynamic_grace_min_s": 300,
    "low_pv_grace_s": 480,
    "dynamic_grace_max_s": 900,
    "start_grid_assist_w": 1200
  },
  "reset": ["cooldown_s"],
  "reset_all": false
}
```

All fields and cross-field relationships are validated before anything changes.
The entire command is rejected atomically on any error. `reset` removes selected
overrides; `reset_all` returns every policy value to its deploy baseline. Home
Assistant also discovers `button.ev_policy_reset_all`. Retained commands are
always ignored to prevent stale broker state from changing policy after deploy.

Runtime-configurable policy includes start stability, low-PV grace, minimum
runtime, cooldown, start/running grid-assist thresholds, the bounded seasonal
hybrid layer, automatic-start budgets, expected-window thresholds and
bounded forecast influence. MQTT/OCPP
addresses and credentials, telemetry safety timeouts, OCPP profile identifiers,
charger hard power limits, candidate step, filesystem paths and timezone remain
deploy-only. Updates generate `config_updated`, `config_reset` or
`config_rejected` events.

EMMA site telemetry is an MQTT input contract, not a second Modbus or Home
Assistant API client. Home Assistant must publish the following retained JSON
to `scharger/controller/input/site` at least
every 30 seconds; grid power is positive for import and negative for export:

```json
{
  "timestamp": "2026-09-21T21:00:00Z",
  "grid_l1_w": -900,
  "grid_l2_w": -1050,
  "grid_l3_w": -980,
  "pv_power_w": 5100
}
```

The HA publisher must normalize the Huawei entities to watts and verify their
sign against live import/export: positive means import and negative means
export. The payload timestamp must describe the source measurement, not merely
the MQTT publish time. Without all three valid phase values Solar stays in
`TELEMETRY_HOLD`. The bridge needs no Home Assistant URL or access token and
never opens a Modbus connection or writes Huawei registers.

Missing or older telemetry moves `Solar` to `TELEMETRY_HOLD`, prevents starts
and power increases, and eventually stops an established Solar transaction
after the minimum-runtime safety guard. Controller state is retained on
`scharger/controller/state`; decisions are emitted on the non-retained
`scharger/controller/event` topic. Home Assistant
also discovers the complete `ev_` entity contract: mode, intent/reason/next
action, realtime and per-phase power, overlays, Charge Now target/duration,
session energy, lifetime source-attributed energy and lifecycle counters.
These discovered controls and diagnostics form the Phase 1 basic UI without
editing Home Assistant's internal `.storage` files.

## Persistent accounting and history

`controller.sqlite3` is stored on the existing `/data` volume. Charger meter
deltas are accumulated as integer Wh totals and attributed per phase
to PV, grid, or `unclassified`. Missing/stale site telemetry is never guessed:
the complete meter delta goes to the unclassified counter, preserving:

```text
EV total = PV to EV + Grid to EV + Unclassified
```

The database records session ownership, mode, transaction ID, start/end,
source-attributed energy, charging time, profile changes, EMMA interventions
and stop reason. Accounting starts only after a valid transaction ID plus
physical charging confirmation (`Charging` or at least 100 W). Transactions
that end with zero measured energy are discarded, so rejected/aborted starts
do not appear as 0 kWh sessions or increment session totals. Completed legacy
0 kWh records and their session-counter increments are removed once when the
updated store opens. The latest 20 records are retained on
`scharger/controller/sessions` and exposed through
`sensor.ev_session_history` as a `sessions` attribute. Dedicated entities show
the latest completed session's timestamps, energy, PV/grid split, PV share,
duration, mode and stop reason. Current Budapest-local day, month and year
aggregates publish total, PV, grid, PV-share and session-count entities. A
session is assigned to the period in which it started. Every new completion is
also emitted as a non-retained `event.ev_charging_session` MQTT event with the
same compact accounting fields, allowing Home Assistant Recorder to preserve
an unbounded per-session timeline independently of the 20-record quick-view
attribute. Cumulative
`total_increasing` MQTT sensors continue to feed Home Assistant long-term
statistics and Utility Meter helpers.
The last processed meter timestamp and charger total are checkpointed in the
same database, so a daemon restart cannot silently double-count or discard the
next meter delta.
Recent PV samples, completed cloud events and the 60-day learned solar envelope
are durable SQLite data as well. A daemon restart reconstructs the active
30-minute volatility window before taking another Solar decision.
