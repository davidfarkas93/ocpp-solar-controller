"""Validate deployment settings before accessing the controller data directory."""

import ssl
from collections.abc import Mapping
from ipaddress import ip_address

from .access_policy import AccessPolicy


def local(host: str) -> bool:
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def transport(env: Mapping[str, str], service: str, host: str, secure: str) -> str:
    key = f"{service}_TRANSPORT"
    files = any(env.get(f"{service}_TLS_{k}") for k in ("CA", "CERT", "KEY"))
    default = "loopback" if local(host) and not files else secure
    value = env.get(key, default)
    if value == "loopback" and not local(host):
        raise ValueError(f"{key}=loopback requires a literal loopback address")
    if value not in ("loopback", "legacy-plaintext", secure):
        raise ValueError(f"Unknown {key}")
    if value != secure and files:
        raise ValueError(f"{key} conflicts with TLS files")
    return value


def charger_context(
    env: Mapping[str, str], host: str, access: AccessPolicy, remote_tag: str
) -> ssl.SSLContext | None:
    if not local(host) and not access.accepts(remote_tag):
        raise ValueError(
            "Network deployment requires the remote tag in OCPP_ALLOWED_ID_TAGS "
            "or explicit OCPP_AUTH_MODE=trusted-client"
        )
    mode = transport(env, "OCPP", host, "mtls")
    if mode != "mtls":
        return None
    if not all(env.get(k) for k in ("OCPP_TLS_CERT", "OCPP_TLS_KEY", "OCPP_TLS_CA")):
        raise ValueError("Network OCPP requires OCPP_TLS_CERT, OCPP_TLS_KEY and OCPP_TLS_CA")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(env["OCPP_TLS_CERT"], env["OCPP_TLS_KEY"])
    context.load_verify_locations(cafile=env["OCPP_TLS_CA"])
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def broker_context(env: Mapping[str, str], host: str) -> ssl.SSLContext | None:
    if not host:
        return None
    mode = transport(env, "MQTT", host, "tls")
    cert, key = env.get("MQTT_TLS_CERT"), env.get("MQTT_TLS_KEY")
    if bool(cert) != bool(key):
        raise ValueError("MQTT_TLS_CERT and MQTT_TLS_KEY must be configured together")
    if (
        not local(host)
        and not cert
        and not (env.get("MQTT_USERNAME", "").strip() and env.get("MQTT_PASSWORD"))
    ):
        raise ValueError("Network MQTT requires credentials or a client certificate")
    if mode != "tls":
        return None
    context = ssl.create_default_context(cafile=env.get("MQTT_TLS_CA") or None)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    if cert:
        context.load_cert_chain(cert, key)
    return context
