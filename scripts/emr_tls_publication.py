#!/usr/bin/env python3
"""Offline EMR PEM TLS request, inspection, and generator helpers.

Cloud publication entrypoints in this legacy companion are disabled. The exact-
request host publisher is the only supported publication route. The Ohio CN
wildcard basis is documented; matching it in SAN remains a candidate inference.
This module never prints ZIP bytes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import zipfile
from datetime import datetime, timedelta, timezone
from io import BytesIO

REQUIRED = {"privateKey.pem", "certificateChain.pem"}
OPTIONAL = {"trustedCertificates.pem"}
MAX_BUNDLE_BYTES = 2 * 1024 * 1024
MAX_ENTRY_BYTES = 1024 * 1024
CRYPTOGRAPHY_VERSION = "46.0.5"
CRYPTO_IMAGE = "sha256:3fd55575990da8429f2d9f724f80b422419e4f3596274eaaf4c42b91b8db2434"
OHIO_DNS_WILDCARD = "*.us-east-2.compute.internal"
HEX64 = re.compile(r"^[0-9a-f]{64}$")
ACCOUNT_RE = re.compile(r"^[0-9]{12}$")
S3_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
KEY_RE = re.compile(r"^artifacts/emr-tls/[A-Za-z0-9][A-Za-z0-9._/-]{0,180}/[0-9a-f]{64}\.zip$")
ROLE_RE = re.compile(r"^arn:aws:iam::([0-9]{12}):role/([A-Za-z0-9+=,.@_-]+)$")


class GateError(ValueError):
    pass


def digest_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def generate_pem_zip(validity_days: int = 7) -> tuple[bytes, dict]:
    """Generate a short-lived project CA/server pair using the pinned crypto runtime.

    The CN and SAN both use Ohio's documented private DNS wildcard. CN wildcard
    support is documented by EMR; adding the matching SAN is this candidate's
    hostname-verification design inference, not an AWS-stated SAN mandate.
    This function was not run while preparing the candidate.
    """
    if os.name != "posix":
        raise GateError("certificate generation requires the reviewed Linux execution image")
    if isinstance(validity_days, bool) or not 1 <= validity_days <= 14:
        raise GateError("certificate validity must be between 1 and 14 days")
    try:
        import cryptography
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
    except ImportError as exc:
        raise GateError("pinned cryptography runtime is unavailable") from exc
    if cryptography.__version__ != CRYPTOGRAPHY_VERSION:
        raise GateError("cryptography version differs from the reviewed 46.0.5 binding")

    now = datetime.now(timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "ScholarChain EMR Ohio Ephemeral CA")])
    ca_cert = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=2)).not_valid_after(now + timedelta(days=validity_days))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False,
            key_encipherment=False, data_encipherment=False, key_agreement=False,
            key_cert_sign=True, crl_sign=True, encipher_only=None, decipher_only=None), critical=True)
        .sign(ca_key, hashes.SHA384()))
    server_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    server_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, OHIO_DNS_WILDCARD)])
    server_cert = (x509.CertificateBuilder().subject_name(server_name).issuer_name(ca_cert.subject)
        .public_key(server_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=2)).not_valid_after(now + timedelta(days=validity_days))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(OHIO_DNS_WILDCARD)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(ca_key, hashes.SHA384()))

    private_key_pem = server_key.private_bytes(serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    chain_pem = server_cert.public_bytes(serialization.Encoding.PEM) + ca_cert.public_bytes(serialization.Encoding.PEM)
    trusted_pem = ca_cert.public_bytes(serialization.Encoding.PEM)
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, value in (("privateKey.pem", private_key_pem), ("certificateChain.pem", chain_pem),
                            ("trustedCertificates.pem", trusted_pem)):
            info = zipfile.ZipInfo(name)
            info.external_attr = (stat.S_IFREG | 0o600) << 16
            archive.writestr(info, value)
    bundle = buffer.getvalue()
    metadata = {
        "cryptoLibrary": "cryptography",
        "cryptoVersion": cryptography.__version__,
        "requiredCryptoRuntimeImage": CRYPTO_IMAGE,
        "hostnamePattern": OHIO_DNS_WILDCARD,
        "subjectAlternativeNames": [OHIO_DNS_WILDCARD],
        "hostnamePatternBasis": "CN documented by EMR; identical SAN is candidate inference",
        "validityDays": validity_days,
        "notAfterUtc": (now + timedelta(days=validity_days)).isoformat(),
        "caFingerprintSha256": ca_cert.fingerprint(hashes.SHA256()).hex(),
        "serverFingerprintSha256": server_cert.fingerprint(hashes.SHA256()).hex(),
        "bundleSha256": digest_bytes(bundle),
        "bundleBytes": len(bundle),
    }
    # Drop references before returning; callers must keep the ZIP in an ephemeral
    # owner-only file and remove it after upload/readback.
    del ca_key, server_key, private_key_pem
    return bundle, metadata


def write_ephemeral_bundle(raw: bytes, directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    if os.name != "posix":
        raise GateError("PEM bundle staging requires POSIX mode enforcement")
    path = directory / (digest_bytes(raw) + ".zip")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        path.unlink(missing_ok=True)
        raise
    return path


def inspect_bundle(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise GateError("TLS bundle must be a regular non-symlink file")
    raw = path.read_bytes()
    if not raw or len(raw) > MAX_BUNDLE_BYTES:
        raise GateError("TLS bundle is empty or exceeds the 2 MiB bound")
    try:
        with zipfile.ZipFile(path) as archive:
            entries = archive.infolist()
            names = [item.filename for item in entries]
            if len(names) != len(set(names)):
                raise GateError("TLS bundle has duplicate ZIP entries")
            if not REQUIRED.issubset(names) or set(names) - REQUIRED - OPTIONAL:
                raise GateError("TLS bundle must contain only required PEM entries and optional trustedCertificates.pem")
            for item in entries:
                if (item.is_dir() or item.flag_bits & 0x1 or item.file_size <= 0
                        or item.file_size > MAX_ENTRY_BYTES or item.filename.startswith("/")
                        or "\\" in item.filename or any(part in ("", ".", "..") for part in item.filename.split("/"))):
                    raise GateError("TLS bundle contains an unsafe, encrypted, empty, or oversized entry")
                mode = (item.external_attr >> 16) & 0xFFFF
                if mode and (mode & 0o170000) == 0o120000:
                    raise GateError("TLS bundle must not contain symlinks")
            # Read only to force CRC/ZIP integrity checks. Never retain or emit PEM bytes.
            for name in names:
                content = archive.read(name)
                if not content:
                    raise GateError("TLS bundle contains an empty PEM entry")
                del content
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise GateError("TLS bundle is not a readable valid ZIP") from exc
    return {"bundleSha256": digest_bytes(raw), "bundleBytes": len(raw), "entryNames": sorted(names)}


def validate_request(bundle: Path, bucket: str, key: str, account: str, region: str,
                     kms_key_arn: str, publisher_role_arn: str,
                     certificate_metadata_sha256: str) -> dict:
    if not ACCOUNT_RE.fullmatch(account):
        raise GateError("expected account must be a 12-digit identifier")
    if region != "us-east-2":
        raise GateError("EMR candidate is pinned to us-east-2")
    if not S3_BUCKET_RE.fullmatch(bucket):
        raise GateError("invalid S3 bucket name")
    if not KEY_RE.fullmatch(key) or ".." in key.split("/"):
        raise GateError("object key must be a unique content-addressed artifacts/emr-tls key")
    if not kms_key_arn.startswith(f"arn:aws:kms:{region}:{account}:key/"):
        raise GateError("SSE-KMS key must be an exact key ARN in the expected account and region")
    role = ROLE_RE.fullmatch(publisher_role_arn)
    if not role or role.group(1) != account:
        raise GateError("publisher role ARN must be an exact role in the expected account")
    if not HEX64.fullmatch(certificate_metadata_sha256):
        raise GateError("certificate-generation metadata SHA-256 is required")
    bundle_meta = inspect_bundle(bundle)
    if not key.endswith(f"/{bundle_meta['bundleSha256']}.zip"):
        raise GateError("object key must end with the exact bundle SHA-256")
    return {
        "schema": "scholarchain.emr-pem-publication-request.v1",
        "region": region,
        "expectedBucketOwner": account,
        "bucket": bucket,
        "key": key,
        "uri": f"s3://{bucket}/{key}",
        "kmsKeyArn": kms_key_arn,
        "publisherRoleArn": publisher_role_arn,
        "certificateMetadataSha256": certificate_metadata_sha256,
        **bundle_meta,
        "emrS3ObjectVersionPin": False,
        "mustVerifyCurrentObjectImmediatelyBeforeClusterPlanAndApply": True,
    }


def aws_json(*args: str) -> dict:
    """Fail closed: this offline companion no longer exposes AWS CLI access."""
    raise GateError("legacy companion cloud access is disabled; use the exact-request host publisher")


def require_publisher_identity(account: str, role_arn: str) -> None:
    """Fail closed: the approved host publisher owns AWS identity checks."""
    raise GateError("legacy companion AWS identity checks are disabled; use the exact-request host publisher")


def execute_publication(request: dict, bundle: Path, receipt_path: Path) -> dict:
    """Fail closed: this legacy companion is no longer a cloud publisher."""
    raise GateError("legacy companion cloud publication is disabled; use the exact-request host publisher")


def current_version_matches(receipt: dict) -> bool:
    """Fail closed: current-object checks are part of the approved host receipt flow."""
    raise GateError("legacy companion cloud reads are disabled; use the exact-request host publisher")


def generate_and_publish(account: str, region: str, bucket: str, request_id: str,
                         kms_key_arn: str, publisher_role_arn: str,
                         validity_days: int, receipt_path: Path) -> dict:
    """Fail closed: publication is available only through the reviewed host publisher."""
    raise GateError("legacy companion generation/publication is disabled; use the exact-request host publisher")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--key")
    parser.add_argument("--account", required=True)
    parser.add_argument("--region", default="us-east-2")
    parser.add_argument("--kms-key-arn", required=True)
    parser.add_argument("--publisher-role-arn", required=True)
    parser.add_argument("--certificate-metadata-sha256")
    parser.add_argument("--request-output", type=Path)
    parser.add_argument("--receipt-output", type=Path)
    parser.add_argument("--request-id")
    parser.add_argument("--validity-days", type=int, default=7)
    parser.add_argument("--generate-and-publish", action="store_true")
    parser.add_argument("--verify-current-receipt", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    args = parser.parse_args()
    try:
        # Reject every legacy cloud mode before receipt reads or any other branch.
        if (args.verify_current_receipt or args.generate_and_publish or args.execute or args.human_approved):
            raise GateError("legacy companion cloud paths are disabled; use the exact-request host publisher")
        if args.verify_current_receipt:
            receipt = json.loads(args.verify_current_receipt.read_text(encoding="utf-8"))
            if receipt.get("schema") != "scholarchain.emr-pem-publication-receipt.v1":
                raise GateError("unsupported TLS publication receipt schema")
            require_publisher_identity(receipt["expectedBucketOwner"], receipt["publisherRoleArn"])
            if not current_version_matches(receipt):
                raise GateError("current TLS object version/hash differs from approved receipt")
            print(json.dumps({"status": "CURRENT_OBJECT_MATCH", "versionId": receipt["versionId"],
                              "bundleSha256": receipt["bundleSha256"], "uri": receipt["uri"]}))
            return 0
        if not args.bundle or not args.key or not args.request_output or not args.certificate_metadata_sha256:
            raise GateError("offline request mode requires a bundle, certificate metadata hash, and request output")
        request = validate_request(args.bundle, args.bucket, args.key, args.account, args.region,
                                   args.kms_key_arn, args.publisher_role_arn,
                                   args.certificate_metadata_sha256)
        args.request_output.parent.mkdir(parents=True, exist_ok=True)
        args.request_output.write_text(json.dumps(request, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"status": "PREPARED_ONLY", "bundleSha256": request["bundleSha256"],
                          "bundleBytes": request["bundleBytes"], "uri": request["uri"],
                          "requiresHumanApprovedPublisher": True, "versionPinInEmrConfig": False}))
        return 0
    except (GateError, OSError) as exc:
        print(f"refused: {exc}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
