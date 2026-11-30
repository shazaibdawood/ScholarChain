"""Known credential-shape detection for bounded Phase 13 local interfaces."""
from __future__ import annotations

import json
import re

_PATTERNS = (
    re.compile(rb"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(rb"(?i)(?:aws_access_key_id|aws_secret_access_key|aws_session_token|aws_security_token|api[_-]?key|client[_-]?secret|private[_-]?key|access[_-]?token|refresh[_-]?token|password|authorization)\s*[:=]\s*[^\s,;]+"),
    re.compile(rb"(?im)^\s*(?:Proxy-)?Authorization\s*:\s*[^\r\n]+$"),
    re.compile(rb"(?im)^\s*Bearer\s+[A-Za-z0-9._~+/-]{8,}={0,2}\s*$"),
    re.compile(rb"-----BEGIN (?:(?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY|ENCRYPTED PRIVATE KEY)-----"),
    re.compile(rb'''(?i)["'](?:aws[_-]?(?:access[_-]?key[_-]?id|secret[_-]?access[_-]?key|session[_-]?token|security[_-]?token)|api[_-]?key|client[_-]?secret|private[_-]?key|secret|password|access[_-]?token|refresh[_-]?token|authorization|bearer)["']\s*:\s*["'][^"']+["']'''),
)
_KEYS = {"awsaccesskeyid", "awssecretaccesskey", "awssessiontoken", "awssecuritytoken", "apikey", "clientsecret", "privatekey", "secret", "password", "accesstoken", "refreshtoken", "authorization", "bearer"}


def contains_credential(data: bytes | str) -> bool:
    """Detect common credential encodings; arbitrary opaque strings are out of scope."""
    raw = data.encode("utf-8", "replace") if isinstance(data, str) else data
    if any(pattern.search(raw) for pattern in _PATTERNS):
        return True
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False

    def nonempty(item):
        return item is not None and item != "" and item != [] and item != {}

    def visit(item):
        if type(item) is dict:
            for key, child in item.items():
                if re.sub(r"[^a-z0-9]", "", str(key).lower()) in _KEYS and nonempty(child):
                    return True
                if visit(child):
                    return True
        elif type(item) is list:
            return any(visit(child) for child in item)
        return False
    return visit(value)
