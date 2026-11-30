"""Join full-byte readback receipts into the exact final publication closure.

This is an offline operation. It reads supplied JSON files only and performs
no AWS or filesystem discovery beyond the explicit input/output paths.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
from urllib.parse import urlparse

ACCOUNT = "001531385091"
REGION = "us-east-2"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"


class ReceiptError(ValueError):
    pass


def is_byte_count(value: object) -> bool:
    return type(value) is int and value >= 0


def read_json(path: Path) -> tuple[dict, bytes]:
    raw = path.read_bytes()
    value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise ReceiptError(f"{path} must contain a JSON object")
    return value, raw


def assemble(publication_path: Path, receipt_paths: list[Path]) -> dict:
    publication, publication_bytes = read_json(publication_path)
    expected_binding = {"account": ACCOUNT, "region": REGION, "bucket": BUCKET, "runId": RUN_ID, "profile": "scholarchain-readiness"}
    if any(publication.get(key) != value for key, value in expected_binding.items()):
        raise ReceiptError("final publication account/region/bucket/run/profile binding mismatch")
    declared = {}
    for item in publication.get("objects", []):
        if not isinstance(item, dict):
            raise ReceiptError("publication object must be an object")
        uri = item.get("uri")
        parsed = urlparse(uri) if isinstance(uri, str) else None
        if parsed is None or parsed.scheme != "s3" or parsed.netloc != BUCKET or not parsed.path.startswith(f"/runs/{RUN_ID}/"):
            raise ReceiptError("publication object URI is outside exact Ohio run scope")
        key = parsed.path.lstrip("/")
        identity = (key, item.get("sha256"), item.get("bytes"), item.get("versionId"))
        if key in declared or not item.get("role") or not isinstance(item.get("localPath"), str):
            raise ReceiptError("duplicate key or incomplete publication object")
        if not isinstance(identity[1], str) or len(identity[1]) != 64 or not is_byte_count(identity[2]) or not isinstance(identity[3], str) or not identity[3] or identity[3] == "null":
            raise ReceiptError("publication object lacks exact hash/size/version")
        declared[key] = identity
    if not declared:
        raise ReceiptError("final publication has no objects")
    observed = {}
    source_receipts = []
    for receipt_path in receipt_paths:
        receipt, raw = read_json(receipt_path)
        if any(receipt.get(key) != value for key, value in expected_binding.items() if key != "profile") or receipt.get("profile") != expected_binding["profile"]:
            raise ReceiptError(f"receipt binding mismatch: {receipt_path}")
        if receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK":
            raise ReceiptError(f"receipt is not complete full-byte readback: {receipt_path}")
        source_receipts.append({"path": str(receipt_path), "sha256": hashlib.sha256(raw).hexdigest()})
        for item in receipt.get("objects", []):
            if not isinstance(item, dict):
                raise ReceiptError("receipt object must be an object")
            if any(not is_byte_count(item.get(field)) for field in ("bytes", "readbackBytes")):
                raise ReceiptError("receipt object byte counts must be non-Boolean nonnegative integers")
            if item.get("readbackStatus") != "PASS" or item.get("readbackSha256") != item.get("sha256") or item.get("readbackBytes") != item.get("bytes"):
                raise ReceiptError("receipt object lacks successful exact full-byte readback")
            key = item.get("key")
            if not isinstance(key, str) or key in observed:
                raise ReceiptError(f"duplicate or invalid receipt key: {key!r}")
            observed[key] = (key, item.get("sha256"), item.get("bytes"), item.get("versionId"))
    if observed != declared:
        missing = sorted(set(declared) - set(observed))
        extra = sorted(set(observed) - set(declared))
        wrong = sorted(key for key in set(observed) & set(declared) if observed[key] != declared[key])
        raise ReceiptError(f"readback closure differs from final publication: missing={missing}, extra={extra}, wrong={wrong}")
    return {
        "status": "COMPLETE_FULL_BYTE_READBACK",
        **expected_binding,
        "publicationPath": str(publication_path),
        "publicationSha256": hashlib.sha256(publication_bytes).hexdigest(),
        "objectCount": len(declared),
        "sourceReceipts": source_receipts,
        "objects": [
            {"key": item[0], "sha256": item[1], "bytes": item[2], "versionId": item[3],
             "readbackSha256": item[1], "readbackBytes": item[2], "readbackStatus": "PASS"}
            for item in sorted(observed.values())
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--publication", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.output.resolve() in {args.publication.resolve(), *(path.resolve() for path in args.receipt)}:
        raise SystemExit("output must not overwrite an input evidence file")
    try:
        value = assemble(args.publication, args.receipt)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"status": "PASS", "objectCount": value["objectCount"], "output": str(args.output)}, sort_keys=True))
        return 0
    except (OSError, json.JSONDecodeError, ReceiptError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
