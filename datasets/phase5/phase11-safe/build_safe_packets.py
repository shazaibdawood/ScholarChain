"""Create hardened local successors from the two immutable Phase 5 packets."""
from pathlib import Path
import re
import stat

ROOT = Path(__file__).resolve().parents[3]
BASE = ROOT / "datasets" / "phase5"
OUT = BASE / "phase11-safe"

def replace_one(text, pattern, replacement, label):
    callback = replacement if callable(replacement) else lambda _: replacement
    result, count = re.subn(pattern, callback, text, count=1, flags=re.S)
    if count != 1:
        raise SystemExit(f"template boundary mismatch: {label}")
    return result

def canonical_csv_function(source, label):
    start_marker = "function encodeCSV(rows)"
    end_marker = "function parseCSV"
    if source.count(start_marker) != 1 or source.count(end_marker) != 1:
        raise SystemExit(f"{label} helper boundary mismatch")
    start = source.index(start_marker)
    end = source.index(end_marker, start)
    helper = source[start:end]
    if not helper.endswith("\n"):
        raise SystemExit(f"{label} helper boundary mismatch")
    function = helper[:-1]
    if not function.endswith("}"):
        raise SystemExit(f"{label} helper boundary mismatch")
    return function

def reject_existing_target(path):
    if path.is_symlink():
        raise SystemExit(f"refusing symlink output: {path.name}")
    if path.exists():
        raise SystemExit(f"refusing existing output: {path.name}")
    try:
        if path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise SystemExit(f"refusing reparse-point output: {path.name}")
    except FileNotFoundError:
        pass

def main_packet():
    source = (BASE / "review" / "review.html").read_text(encoding="utf-8")
    if source.count("function encodeCSV(rows)") != 1 or source.count("function download(kind)") != 1:
        raise SystemExit("main template boundary mismatch")
    csv_source = (BASE / "review_ui_helpers.js").read_text(encoding="utf-8")
    csv_function = canonical_csv_function(csv_source, "main")
    source = replace_one(source, r"function encodeCSV\(rows\)\{.*?\}\nfunction parseCSV", lambda _: csv_function + "\nfunction parseCSV", "main helper")
    source = replace_one(source, r"const key='scholarchain-phase5-labels-[^']+'", "const key='scholarchain-phase11-safe-labels-1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7'", "main storage key")
    source = replace_one(source, r"function download\(kind\)\{.*?\}function importFile", lambda m: "function download(kind){try{" + re.search(r"^function download\(kind\)\{(.*)\}$", m.group(0)[:m.group(0).index("}function importFile") + 1]).group(1) + "}catch(err){alert((kind==='csv'?'CSV':'JSON')+' export failed: '+err.message)}}function importFile", "main download")
    return source

def supplement_packet():
    source = (BASE / "supplement-20261101" / "review.html").read_text(encoding="utf-8")
    if source.count("function encodeCSV(rows)") != 1 or source.count("function download(kind)") != 1:
        raise SystemExit("supplement template boundary mismatch")
    csv_source = (BASE / "supplement-20261101" / "review_ui_helpers.js").read_text(encoding="utf-8")
    csv_function = canonical_csv_function(csv_source, "supplement")
    source = replace_one(source, r"function encodeCSV\(rows\)\{.*?\}\nfunction parseCSV", lambda _: csv_function + "\nfunction parseCSV", "supplement helper")
    source = replace_one(source, r"key='scholarchain-phase5-supplement-'\+packetHash", "key='scholarchain-phase11-safe-supplement-66793d19358d7fa51d0caec928f9d6e63b5a8e3308585b6d2a52177092aa0f2d'", "supplement storage key")
    source = replace_one(source, r"function download\(kind\)\{.*?\}function importFile", lambda m: "function download(kind){try{" + re.search(r"^function download\(kind\)\{(.*)\}$", m.group(0)[:m.group(0).index("}function importFile") + 1]).group(1) + "}catch(err){alert((kind==='csv'?'CSV':'JSON')+' export failed: '+err.message)}}function importFile", "supplement download")
    return source

def main():
    main_output = main_packet()
    supplement_output = supplement_packet()
    OUT.mkdir(parents=True, exist_ok=True)
    if OUT.is_symlink() or OUT.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise SystemExit("refusing symlink output directory")
    main_path = OUT / "review.html"
    supplement_path = OUT / "supplement-review.html"
    reject_existing_target(main_path)
    reject_existing_target(supplement_path)
    main_path.write_text(main_output, encoding="utf-8", newline="\n")
    supplement_path.write_text(supplement_output, encoding="utf-8", newline="\n")

if __name__ == "__main__":
    main()
