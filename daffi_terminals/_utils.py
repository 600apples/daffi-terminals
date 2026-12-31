"""Shared utilities for daffi-terminals.

Keep this module free of heavy imports so it can be used from both the
router and the worker entry points without adding startup latency.
"""

from __future__ import annotations

import datetime
import os
import sys


# A worker's display name is independent of the daffi service name, which is
# the worker's UUID.  64 bytes matches the handshake limit used in 3.x.
MAX_WORKER_NAME = 64
ROUTER_SERVICE = "TermRouter"


def worker_display_name(name: str | None, hostname: str) -> str:
    """The name shown for a worker: ``--name``, or a short host name plus a suffix."""
    if name:
        raw = name.encode()
        if not name or len(raw) > MAX_WORKER_NAME or "," in name:
            raise SystemExit(
                f"worker name must be 1 to {MAX_WORKER_NAME} bytes and contain no comma (got {name!r})"
            )
        return name
    import uuid

    suffix = f"-0x{uuid.uuid4().hex[:8]}"
    host = hostname or "localhost"
    room = MAX_WORKER_NAME - len(suffix.encode())
    encoded = host.encode()
    if len(encoded) > room:
        host = encoded[:room].decode("utf-8", "ignore") or "x"
    return f"{host}{suffix}"


def rpc_transport(args):
    """TCP between the router and its workers.

    With ``--ssl-cert`` and ``--ssl-key``, the router presents that certificate
    and a worker checks it. The worker does not need the key.
    """
    from daffi import TCPTransport

    cert = getattr(args, "ssl_cert", None) or ""
    key = getattr(args, "ssl_key", None) or ""
    if cert and key:
        return TCPTransport(args.rpc_host, int(args.rpc_port), tls=True, cert=cert, key=key)
    if cert:
        return TCPTransport(args.rpc_host, int(args.rpc_port), tls=True, ca=cert)
    return TCPTransport(args.rpc_host, int(args.rpc_port))


def silence_native_stdio() -> None:
    """Permanently redirect fd 1 and fd 2 to ``/dev/null``."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass

    devnull_fd = os.open(os.devnull, os.O_WRONLY)
    try:
        os.dup2(devnull_fd, 1)
        os.dup2(devnull_fd, 2)
    finally:
        os.close(devnull_fd)


def generate_self_signed_tls(
    *,
    common_name: str = "daffi-terminals-local",
    days: int = 3650,
) -> tuple[str, str]:
    """Return ``(cert_pem, key_pem)`` for an ephemeral self-signed certificate."""

    # Imported lazily so importing this module stays cheap.
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    subject = issuer = x509.Name([
        x509.NameAttribute(NameOID.COMMON_NAME, common_name),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "daffi-terminals"),
    ])
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=days))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None),
            critical=True,
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                key_encipherment=True,
                key_cert_sign=True,
                content_commitment=False,
                data_encipherment=False,
                key_agreement=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage([
                x509.oid.ExtendedKeyUsageOID.SERVER_AUTH,
                x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH,
            ]),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode("ascii")
    key_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    return cert_pem, key_pem
