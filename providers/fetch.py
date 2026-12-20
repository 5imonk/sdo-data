#!/usr/bin/env python3
"""Build the external/ ARFF cuts, then run `smoke.py --eval` for that provider.

Nothing under external/ or cache/ is meant to be committed. Sources are
checked against the checksums in manifest.toml before a cut is written.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import smoke

ROOT = smoke.ROOT


def output_path(rel: str) -> Path:
    path = smoke.ensure_inside(ROOT / rel, ROOT / "external")
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def build_sesame(spec: dict) -> None:
    cap = int(spec["max_rows"])
    id_column = int(spec["id_column"])
    if id_column != 0:
        raise smoke.ProviderError("sesame id column in the manifest is not 0; re-check the source before changing it")
    for entry in spec["files"]:
        src = smoke.download_file(
            entry["url"],
            smoke.raw_cache("sesame", entry["source"]),
            size=int(entry["bytes"]),
            md5=entry["md5"],
        )
        # Check the running id on the kept rows before the column is dropped.
        fields, rows, exhausted = smoke.source_exhausted_sesame(src, id_column, cap)
        dest = output_path(entry["output"])
        written = smoke.write_arff(
            dest,
            entry["id"],
            [f"f{i}" for i in range(fields - 2)],
            smoke.open_sesame_body(src, id_column, rows),
            [
                ("provider", "sesame"),
                ("task", spec["task"]),
                ("source", entry["source"]),
                ("record", spec["record"]),
                ("license", spec["license"]),
                ("rows", str(rows)),
                ("row_cap", str(cap)),
                ("source_exhausted", "true" if exhausted else "false"),
                ("id_column_dropped", "0"),
                (
                    "id_check",
                    "column 0 matched the running index 0..n-1 on every kept row and was dropped",
                ),
            ],
        )
        if written != rows:
            dest.unlink(missing_ok=True)
            raise smoke.ProviderError(f"{entry['output']}: wrote {written} rows, scan kept {rows}")
        print(f"wrote {entry['output']} ({written} rows)", flush=True)


def build_munich(spec: dict) -> None:
    if len(spec["files"]) != 1:
        raise smoke.ProviderError("munich manifest must list exactly one file")
    entry = spec["files"][0]
    src = smoke.download_file(
        entry["url"],
        smoke.raw_cache("munich", entry["source"]),
        size=int(entry["bytes"]),
        md5=entry["md5"],
    )
    expected = int(entry["rows"])
    dest = output_path(entry["output"])
    written = smoke.write_arff(
        dest,
        entry["id"],
        ["startlat", "startlon", "hour"],
        smoke.iter_munich_rows(src, spec, None),
        [
            ("provider", "munich"),
            ("task", spec["task"]),
            ("source", entry["source"]),
            ("record", spec["record"]),
            ("license", spec["license"]),
            ("rows", str(expected)),
            ("source_exhausted", "true"),
            ("class", "0"),
            ("hour_timezone", spec["hour_timezone"]),
            ("note", "class 0 is a placeholder; this cut has no ground truth"),
        ],
    )
    if written != expected:
        dest.unlink(missing_ok=True)
        raise smoke.ProviderError(f"munich: wrote {written} rows, manifest expects {expected}")
    print(f"wrote {entry['output']} ({written} rows)", flush=True)


def build_skab(spec: dict) -> None:
    folder = smoke.ensure_inside(ROOT / "external" / "skab", ROOT / "external")
    folder.mkdir(parents=True, exist_ok=True)
    expected = {smoke.skab_output_name(entry["path"]) for entry in spec["files"]}
    for existing in folder.glob("*.arff"):
        rel = existing.relative_to(ROOT)
        if str(rel) not in expected:
            existing.unlink()
            print(f"removed stale {rel}", flush=True)
    for entry in spec["files"]:
        rel = entry["path"]
        expected_out = smoke.skab_output_name(rel)
        if entry["output"] != expected_out:
            raise smoke.ProviderError(f"{rel}: output {entry['output']} != {expected_out}")
        src = smoke.download_file(
            smoke.skab_url(spec, rel),
            smoke.raw_cache("skab", rel),
            size=int(entry["bytes"]),
            blob=entry["blob"],
        )
        names, rows, origin = smoke.parse_skab(src, spec)
        dest = output_path(expected_out)
        written = smoke.write_arff(
            dest,
            dest.stem,
            names,
            rows,
            [
                ("provider", "skab"),
                ("task", spec["task"]),
                ("source", rel),
                ("repo", spec["repo"]),
                ("commit", spec["commit"]),
                ("license", spec["license"]),
                ("rows", str(len(rows))),
                ("anomaly", "1 -> class -1, otherwise 0"),
                ("time", "seconds since the first datetime of this file"),
                ("time_origin", origin),
            ],
        )
        print(f"wrote {expected_out} ({written} rows)", flush=True)


def build_rialto(spec: dict) -> None:
    data_entry, labels_entry = smoke.rialto_parts(spec)
    data_src = smoke.download_listed("rialto", data_entry)
    labels_src = smoke.download_listed("rialto", labels_entry)
    expected = int(spec["rows"])
    dest = output_path(data_entry["output"])
    written = smoke.write_arff(
        dest,
        data_entry["id"],
        [f"f{i}" for i in range(int(spec["features"]))],
        smoke.iter_rialto_rows(data_src, labels_src, int(spec["features"]), None),
        [
            ("provider", "rialto"),
            ("task", spec["task"]),
            ("source", data_entry["source"]),
            ("labels", labels_entry["source"]),
            ("record", spec["record"]),
            ("commit", spec["commit"]),
            ("license", spec["license"]),
            ("citation", spec["citation"]),
            ("rows", str(expected)),
            ("source_exhausted", "true"),
        ],
    )
    if written != expected:
        dest.unlink(missing_ok=True)
        raise smoke.ProviderError(f"rialto: wrote {written} rows, manifest expects {expected}")
    print(f"wrote {data_entry['output']} ({written} rows)", flush=True)


def build_powersupply(spec: dict) -> None:
    if len(spec["files"]) != 1:
        raise smoke.ProviderError("powersupply manifest must list exactly one file")
    entry = spec["files"][0]
    src = smoke.download_listed("powersupply", entry)
    expected = int(spec["rows"])
    dest = output_path(entry["output"])
    written = smoke.write_arff(
        dest,
        entry["id"],
        [f"f{i}" for i in range(int(spec["features"]))],
        smoke.iter_powersupply_rows(src, int(spec["features"]), None),
        [
            ("provider", "powersupply"),
            ("task", spec["task"]),
            ("source", entry["source"]),
            ("record", spec["record"]),
            ("license", spec["license"]),
            ("origin", spec["origin"]),
            ("rows", str(expected)),
            ("source_exhausted", "true"),
        ],
    )
    if written != expected:
        dest.unlink(missing_ok=True)
        raise smoke.ProviderError(f"powersupply: wrote {written} rows, manifest expects {expected}")
    print(f"wrote {entry['output']} ({written} rows)", flush=True)


def build_gecco(spec: dict) -> None:
    if len(spec["files"]) != 1:
        raise smoke.ProviderError("gecco manifest must list exactly one file")
    if int(spec["id_column"]) != 0:
        raise smoke.ProviderError("gecco id column in the manifest is not 0; re-check the source before changing it")
    entry = spec["files"][0]
    src = smoke.download_listed("gecco", entry)
    names, rows, origin = smoke.parse_gecco(src, spec)
    expected = int(spec["rows"])
    dest = output_path(entry["output"])
    written = smoke.write_arff(
        dest,
        entry["id"],
        names,
        rows,
        [
            ("provider", "gecco"),
            ("task", spec["task"]),
            ("source", entry["source"]),
            ("record", spec["record"]),
            ("license", spec["license"]),
            ("rows", str(expected)),
            ("source_exhausted", "true"),
            ("id_column_dropped", "0"),
            (
                "id_check",
                "column 0 matched the running index 1..n on every source row and was dropped",
            ),
            ("missing_sensor_rows_dropped", str(spec["dropped_missing"])),
            ("anomaly", "EVENT TRUE -> class -1, otherwise 0"),
            ("time", "seconds since the first kept Time of this file"),
            ("time_origin", origin),
        ],
    )
    if written != expected:
        dest.unlink(missing_ok=True)
        raise smoke.ProviderError(f"gecco: wrote {written} rows, manifest expects {expected}")
    print(f"wrote {entry['output']} ({written} rows)", flush=True)


def build_smd(spec: dict) -> None:
    folder = smoke.ensure_inside(ROOT / "external" / "smd", ROOT / "external")
    folder.mkdir(parents=True, exist_ok=True)
    expected = {
        smoke.smd_parts(spec, machine_id)["train"]["output"]
        for machine_id in smoke.smd_machine_ids(spec)
    }
    for existing in folder.glob("*.arff"):
        rel = existing.relative_to(ROOT)
        if str(rel) not in expected:
            existing.unlink()
            print(f"removed stale {rel}", flush=True)
    for machine_id in smoke.smd_machine_ids(spec):
        parts = smoke.smd_parts(spec, machine_id)
        dest = output_path(parts["train"]["output"])
        written = smoke.write_smd_cut(dest, spec, machine_id, "cut")
        print(f"wrote {parts['train']['output']} ({written} rows)", flush=True)


def build_psm(spec: dict) -> None:
    dest = output_path(smoke.psm_parts(spec)["train"]["output"])
    written = smoke.write_psm_cut(dest, spec, "cut")
    print(f"wrote {smoke.psm_parts(spec)['train']['output']} ({written} rows)", flush=True)


def build_telemanom(spec: dict) -> None:
    expected = {
        smoke.telemanom_parts(spec, channel_id)["train"]["output"]
        for channel_id in smoke.telemanom_channel_ids(spec)
    }
    for folder_name in ("smap", "msl"):
        folder = smoke.ensure_inside(ROOT / "external" / folder_name, ROOT / "external")
        folder.mkdir(parents=True, exist_ok=True)
        for existing in folder.glob("*.arff"):
            rel = str(existing.relative_to(ROOT))
            if rel not in expected:
                existing.unlink()
                print(f"removed stale {rel}", flush=True)
    for channel_id in smoke.telemanom_channel_ids(spec):
        parts = smoke.telemanom_parts(spec, channel_id)
        dest = output_path(parts["train"]["output"])
        written = smoke.write_telemanom_cut(dest, spec, channel_id, "cut")
        print(f"wrote {parts['train']['output']} ({written} rows)", flush=True)


def build_calit2(spec: dict) -> None:
    data_entry, events_entry = smoke.calit2_parts(spec)
    data_src = smoke.download_listed("calit2", data_entry)
    events_src = smoke.download_listed("calit2", events_entry)
    names, rows, origin = smoke.parse_calit2(data_src, events_src, spec)
    dest = output_path(data_entry["output"])
    written = smoke.write_arff(
        dest,
        data_entry["id"],
        names,
        rows,
        [
            ("provider", "calit2"),
            ("task", spec["task"]),
            ("source", data_entry["source"]),
            ("events", events_entry["source"]),
            ("record", spec["record"]),
            ("license", spec["license"]),
            ("rows", str(len(rows))),
            ("anomaly", "slot inside a CalIt2.events window -> class -1, otherwise 0"),
            ("time", "seconds since the first slot of this file"),
            ("time_origin", origin),
        ],
    )
    if written != int(spec["rows"]):
        dest.unlink(missing_ok=True)
        raise smoke.ProviderError(f"calit2: wrote {written} rows, manifest expects {spec['rows']}")
    print(f"wrote {data_entry['output']} ({written} rows)", flush=True)


BUILDERS = {
    "sesame": build_sesame,
    "munich": build_munich,
    "skab": build_skab,
    "rialto": build_rialto,
    "powersupply": build_powersupply,
    "gecco": build_gecco,
    "smd": build_smd,
    "psm": build_psm,
    "telemanom": build_telemanom,
    "calit2": build_calit2,
}


def eval_provider(provider_id: str) -> None:
    script = Path(__file__).resolve().with_name("smoke.py")
    result = subprocess.run(
        [sys.executable, str(script), "--eval", provider_id],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        if result.stderr:
            print(result.stderr, end="")
        if result.stdout:
            print(result.stdout, end="")
        raise SystemExit(result.returncode)


def main(argv: list[str]) -> None:
    manifest = smoke.load_manifest()
    ids = argv[1:] or smoke.provider_ids(manifest)
    unknown = [item for item in ids if item not in manifest["providers"]]
    if unknown:
        raise smoke.ProviderError(f"unknown provider {unknown[0]!r}")
    for provider_id in ids:
        try:
            builder = BUILDERS[provider_id]
        except KeyError as exc:
            raise smoke.ProviderError(f"{provider_id}: no fetch implementation") from exc
        print(f"fetch {provider_id}", flush=True)
        builder(smoke.provider_spec(manifest, provider_id))
        eval_provider(provider_id)


if __name__ == "__main__":
    try:
        main(sys.argv)
    except smoke.ProviderError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
