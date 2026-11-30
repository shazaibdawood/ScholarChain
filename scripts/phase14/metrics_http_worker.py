#!/usr/bin/env python3
"""One-request bounded worker for private service /metrics collection.

The parent supervises this process with an absolute wall-clock timeout. It emits
only a bounded response envelope; bearer credentials are supplied in the
environment and are never arguments or output.
"""
import base64
import hashlib
import json
import os
import socket
import ssl
import sys
import time


def main():
    started = time.monotonic()
    cfg = json.loads(sys.stdin.buffer.read(65536))
    host, port, target = cfg["host"], cfg["port"], cfg["taskIp"]
    maximum = cfg["maxBytes"]
    token = os.environ.get("SCHOLARCHAIN_METRICS_BEARER")
    if not token or len(token) > 8192 or "\r" in token or "\n" in token:
        raise ValueError("credential_unavailable")
    resolved = sorted({item[4][0] for item in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)})
    expected = sorted(set(cfg["expectedIps"]))
    if target not in expected or not resolved or any(ip not in expected for ip in resolved) or target not in resolved:
        raise ValueError("dns_task_binding_mismatch")
    raw = socket.create_connection((target, port), timeout=cfg["timeoutSeconds"])
    context = ssl.create_default_context()
    if cfg.get("caPemBase64") is not None:
        ca_bytes = base64.b64decode(cfg["caPemBase64"], validate=True)
        if hashlib.sha256(ca_bytes).hexdigest() != cfg.get("caSha256") or b"PRIVATE KEY" in ca_bytes or b"CERTIFICATE" not in ca_bytes:
            raise ValueError("ca_trust_pin_invalid")
        context.load_verify_locations(cadata=ca_bytes.decode("ascii"))
    tls = context.wrap_socket(raw, server_hostname=host)
    try:
        tls.settimeout(cfg["timeoutSeconds"])
        tls.sendall((f"GET /metrics HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\nAccept: text/plain\r\nConnection: close\r\n\r\n").encode("ascii"))
        data = bytearray()
        while len(data) <= maximum + 16384:
            chunk = tls.recv(min(8192, maximum + 16385 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
        head, sep, body = bytes(data).partition(b"\r\n\r\n")
        if not sep or len(head) > 16384 or len(body) > maximum:
            raise ValueError("metrics_response_size_or_header_invalid")
        lines = head.decode("iso-8859-1").split("\r\n")
        status_parts = lines[0].split()
        if len(status_parts) < 2 or not status_parts[1].isdigit():
            raise ValueError("metrics_http_status_invalid")
        headers = {}
        for line in lines[1:]:
            if ":" not in line:
                raise ValueError("metrics_http_header_invalid")
            key, value = line.split(":", 1)
            headers[key.strip().lower()] = value.strip()
        if "location" in headers or "transfer-encoding" in headers:
            raise ValueError("metrics_redirect_or_chunking_refused")
        if "content-length" in headers and int(headers["content-length"]) != len(body):
            raise ValueError("metrics_content_length_mismatch")
        if token.encode("utf-8") in body:
            raise ValueError("metrics_credential_reflected")
        out = {"status": int(status_parts[1]), "bodyBase64": base64.b64encode(body).decode("ascii"),
               "latencySeconds": time.monotonic() - started}
        sys.stdout.write(json.dumps(out, separators=(",", ":")))
    finally:
        tls.close()


if __name__ == "__main__":
    try:
        main()
    except BaseException as exc:
        # Only a type tag reaches stderr; exception text can contain sensitive data.
        sys.stderr.write(type(exc).__name__)
        raise SystemExit(2)
