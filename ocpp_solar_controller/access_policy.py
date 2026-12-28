"""Single-charger admission and OCPP tag checks."""

import logging
import re
from dataclasses import dataclass
from ipaddress import ip_address


@dataclass(frozen=True, slots=True)
class AccessPolicy:
    client: str
    mode: str
    tags: frozenset[str]

    @classmethod
    def configure(cls, host: str, client: str, mode: str, tags: str):
        if not client:
            if not ip_address(host).is_loopback:
                raise ValueError("Set OCPP_ALLOWED_CLIENT_IP for a network listener")
            client = host
        address = ip_address(client)
        if address.is_unspecified or address.is_multicast:
            raise ValueError("Expected one charger IP")
        if mode not in ("allowlist", "trusted-client"):
            raise ValueError("Invalid OCPP_AUTH_MODE")
        values = frozenset(tag.strip() for tag in tags.split(",") if tag.strip())
        if any(len(tag) > 20 for tag in values):
            raise ValueError("OCPP tags cannot exceed 20 characters")
        if mode == "trusted-client" and values:
            raise ValueError("Remove OCPP_ALLOWED_ID_TAGS or select allowlist")
        return cls(str(address), mode, values)

    def accepts(self, tag: object) -> bool:
        return self.mode == "trusted-client" or (isinstance(tag, str) and tag in self.tags)


class PrivateLog(logging.Filter):
    """Keep static log messages without interpolating peer-controlled data."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.args:
            record.msg = re.sub(r"%[-.0-9]*[a-zA-Z]", "[redacted]", str(record.msg))
            record.args = ()
        record.exc_info = None
        record.exc_text = None
        return True
