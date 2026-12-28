"""Private, bounded JSONL journal. Only one process may own the data directory."""

import json
import os
from pathlib import Path
from typing import Any, NamedTuple

MIN_TRANSACTION_ID = 1
MAX_TRANSACTION_ID = 2_147_483_647


def valid_transaction_id(value: Any) -> bool:
    return type(value) is int and MIN_TRANSACTION_ID <= value <= MAX_TRANSACTION_ID


MISSING_ID = sentinel("MISSING_ID")


def unrelated_transaction(action: str, payload: dict, current: int | None) -> bool:
    """Never let an old frame replace or close a known transaction."""
    if action not in ("StopTransaction", "MeterValues"):
        return False
    observed = payload.get("transactionId", MISSING_ID)
    if action == "MeterValues" and observed is MISSING_ID:
        return False  # connector-wide readings remain usable
    return not valid_transaction_id(observed) or (valid_transaction_id(current) and observed != current)


class Recovery(NamedTuple):
    active: bool | None = None
    active_id: int | None = None
    next_id: int = MIN_TRANSACTION_ID

    def apply(self, event: dict) -> Recovery:
        """Replay legacy frames or a v1 snapshot. Meter IDs never seed the allocator."""
        if event.get("journal") == 1:
            active, current, next_id = (event.get("active"), event.get("active_id"), event.get("next_id"))
            if (
                not valid_transaction_id(next_id)
                or (active is not None and type(active) is not bool)
                or (current is not None and not (active and valid_transaction_id(current)))
            ):
                raise ValueError("Invalid transaction checkpoint")
            return Recovery(active, current, next_id)
        msg = event.get("message")
        if not isinstance(msg, list) or len(msg) < 3:
            return self
        if (
            event.get("event") == "ocpp_response"
            and msg[0] == 3
            and event.get("action") == "StartTransaction"
            and isinstance(msg[2], dict)
        ):
            assigned = msg[2].get("transactionId")
            if valid_transaction_id(assigned):
                next_id = max(self.next_id, assigned + 1)
                if next_id > MAX_TRANSACTION_ID:
                    next_id = MIN_TRANSACTION_ID
                return Recovery(True, assigned, next_id)
        if msg[0] != 2 or len(msg) != 4 or not isinstance(msg[3], dict):
            return self
        action, payload = msg[2:]
        if unrelated_transaction(action, payload, self.active_id):
            return self
        if action == "StartTransaction":
            return Recovery(True, None, self.next_id)
        if action == "MeterValues" and self.active:
            observed = payload.get("transactionId")
            if valid_transaction_id(observed):
                return self._replace(active_id=observed)
        if action == "StopTransaction" or (
            action == "StatusNotification"
            and payload.get("connectorId", 1) != 0
            and payload.get("status") == "Available"
        ):
            return Recovery(False, None, self.next_id)
        return self


def recover(path: Path) -> Recovery:
    state = Recovery()
    try:
        stream = path.open("rb")
    except FileNotFoundError:
        return state
    with stream:
        # The newest complete v1 line is self-contained. Fall back to a
        # streaming replay for old installations or an interrupted append.
        size = stream.seek(0, os.SEEK_END)
        offset = max(0, size - 4096)
        stream.seek(offset)
        tail = stream.read().splitlines()
        if tail and (not offset or len(tail) > 1):
            try:
                last = json.loads(tail[-1])
            except ValueError:
                last = None
            if isinstance(last, dict) and last.get("journal") == 1:
                return state.apply(last)
        stream.seek(0)
        for line in stream:
            try:
                event = json.loads(line)
            except ValueError:
                continue  # interrupted write or malformed legacy frame
            if isinstance(event, dict):
                state = state.apply(event)
    return state


ACTIONS = frozenset(
    {
        "Authorize",
        "BootNotification",
        "Heartbeat",
        "StartTransaction",
        "MeterValues",
        "StopTransaction",
        "StatusNotification",
        "DiagnosticsStatusNotification",
        "FirmwareStatusNotification",
        "SecurityEventNotification",
        "DataTransfer",
        "RemoteStartTransaction",
        "RemoteStopTransaction",
        "SetChargingProfile",
        "ClearChargingProfile",
        "GetConfiguration",
        "GetCompositeSchedule",
        "ChangeConfiguration",
        "TriggerMessage",
    }
)


def safe_action(action: Any) -> str:
    return action if isinstance(action, str) and action in ACTIONS else "Other"


class Journal:
    def __init__(self, path: Path, limit: int):
        if limit < 1024:
            raise ValueError("OCPP_EVENT_LOG_BYTES must be at least 1024")
        self.path = path
        self.limit = limit
        self.state = recover(path)
        self.first_write = True

    def append(self, event: dict) -> None:
        state = self.state.apply(event)
        # Store only internal event names, timestamps and recovery fields. Never
        # serialize arbitrary charger data, network addresses or credential tags.
        row = dict(journal=1, timestamp=event.get("timestamp"), event=event["event"], **state._asdict())
        msg = event.get("message")
        if isinstance(msg, list) and len(msg) >= 3 and msg[0] == 2:
            row["action"] = safe_action(msg[2])
        elif "action" in event:
            row["action"] = safe_action(event["action"])
        data = (json.dumps(row, separators=(",", ":")) + "\n").encode()
        with self.path.open("a+b") as stream:
            size = stream.tell()
            if size + len(data) > self.limit:
                # The replacement contains a complete checkpoint before rename.
                # Keep the old file reachable throughout, including after a crash.
                temp = self.path.with_suffix(".next")
                previous = self.path.with_suffix(".previous.jsonl")
                with temp.open("wb") as target:
                    target.write(data)
                    target.flush()
                    os.fsync(target.fileno())
                if not previous.exists() or not previous.samefile(self.path):
                    previous.unlink(missing_ok=True)
                    os.link(self.path, previous)
                temp.replace(self.path)
                directory = os.open(self.path.parent, os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            else:
                if size and self.first_write:
                    stream.seek(-1, os.SEEK_END)
                    if stream.read(1) != b"\n":
                        stream.write(b"\n")
                stream.write(data)
                if state != self.state:
                    stream.flush()
                    os.fsync(stream.fileno())
        self.first_write = False
        self.state = state
