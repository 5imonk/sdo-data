#!/usr/bin/env python3
"""Cross-language sync test: Python `smoke.py.load_arff` vs Rust `load_arff`.

Reads the same ARFF files with both implementations and compares
n_rows, n_features, features, and labels. The Rust side is a standalone
binary (see /tmp/opencode/sync_arff_reader) that ports
`sdo-eval/src/arff.rs::load_arff` 1:1.

Usage:
    python3 providers/sync_test.py [arff-file ...]
    # no args: checks every file under external/
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "providers"))

import smoke  # noqa: E402

RUST_BINARY = Path("/tmp/opencode/sync_arff_reader/target/release/sync_arff_reader")
TOLERANCE = 1e-9


def read_with_python(path: Path) -> dict:
    table = smoke.load_arff(path)
    return {
        "ok": True,
        "n_rows": table.n_rows,
        "n_features": table.n_features,
        "features": table.features,
        "labels": table.labels,
    }


def read_with_rust(paths: list[Path]) -> list[dict]:
    if not RUST_BINARY.is_file():
        raise RuntimeError(
            f"Rust binary not found: {RUST_BINARY}. Build it first:\n"
            f"  cd /tmp/opencode/sync_arff_reader && cargo build --release"
        )
    result = subprocess.run(
        [str(RUST_BINARY)] + [str(p) for p in paths],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(result.stdout)


def compare(py: dict, rust: dict, path: Path) -> list[str]:
    errors: list[str] = []
    if not py["ok"] or not rust["ok"]:
        errors.append(f"{path}: one side failed to read")
        return errors
    if py["n_rows"] != rust["n_rows"]:
        errors.append(
            f"{path}: n_rows python={py['n_rows']} rust={rust['n_rows']}"
        )
    if py["n_features"] != rust["n_features"]:
        errors.append(
            f"{path}: n_features python={py['n_features']} rust={rust['n_features']}"
        )
    if len(py["features"]) != len(rust["features"]):
        errors.append(
            f"{path}: feature count python={len(py['features'])} "
            f"rust={len(rust['features'])}"
        )
    else:
        for i, (a, b) in enumerate(zip(py["features"], rust["features"])):
            if abs(a - b) > TOLERANCE:
                errors.append(
                    f"{path}: feature[{i}] python={a} rust={b} "
                    f"diff={abs(a - b)}"
                )
                break
    if len(py["labels"]) != len(rust["labels"]):
        errors.append(
            f"{path}: label count python={len(py['labels'])} "
            f"rust={len(rust['labels'])}"
        )
    else:
        for i, (a, b) in enumerate(zip(py["labels"], rust["labels"])):
            if a != b:
                errors.append(f"{path}: label[{i}] python={a} rust={b}")
                break
    return errors


def main(argv: list[str]) -> None:
    if argv:
        paths = [Path(p) for p in argv]
    else:
        external = ROOT / "external"
        paths = sorted(
            p for p in external.rglob("*.arff") if p.is_file()
        )
    if not paths:
        print("no ARFF files found", file=sys.stderr)
        raise SystemExit(1)

    # Python side: read each file individually (load_arff takes one path)
    py_results: dict[str, dict] = {}
    for path in paths:
        try:
            py_results[str(path)] = read_with_python(path)
        except Exception as exc:  # noqa: BLE001
            py_results[str(path)] = {"ok": False, "error": str(exc)}

    # Rust side: batch all files in one process
    rust_results_list = read_with_rust(paths)
    rust_results: dict[str, dict] = {r["file"]: r for r in rust_results_list}

    failures = 0
    for path in paths:
        key = str(path)
        py = py_results.get(key, {"ok": False})
        rust = rust_results.get(key, {"ok": False})
        errs = compare(py, rust, path)
        if errs:
            failures += 1
            print(f"FAIL {path}", file=sys.stderr)
            for e in errs:
                print(f"  {e}", file=sys.stderr)
        else:
            print(f"OK   {path} ({py.get('n_rows', '?')} rows, "
                  f"{py.get('n_features', '?')} features)")

    if failures:
        print(f"\n{failures} file(s) out of sync", file=sys.stderr)
        raise SystemExit(1)
    print(f"\nall {len(paths)} file(s) in sync")


if __name__ == "__main__":
    main(sys.argv[1:])
