#!/usr/bin/env python3
"""Smoke checks for the sdo-data providers.

`python3 providers/smoke.py` reaches each source, writes a small ARFF under
cache/smoke/, and reads it with the same rules as sdo-eval `load_arff`.
A column named `time` or `timestamp` is the clock, not a feature.
`python3 providers/smoke.py --eval [provider]` checks the files in external/
that the eval binary sees. Probes never land in external/.
"""

from __future__ import annotations

import argparse
import hashlib
import math
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover
    sys.stderr.write("providers/smoke.py needs Python 3.11+ (tomllib)\n")
    raise SystemExit(1)

USER_AGENT = "sdo-data-provider"
MIN_ROWS = 100
PREFIX_READ = 64 * 1024
ROOT = Path(__file__).resolve().parents[1]
MANIFEST = Path(__file__).resolve().with_name("manifest.toml")


class ProviderError(Exception):
    pass


def load_manifest() -> dict:
    with MANIFEST.open("rb") as handle:
        data = tomllib.load(handle)
    providers = data.get("providers")
    if not isinstance(providers, dict) or not providers:
        raise ProviderError(f"{MANIFEST}: missing [providers.*] tables")
    return data


def validate_manifest(data: dict) -> None:
    """Schema-Check für providers/manifest.toml nach dem TOML-Laden."""
    providers = data.get("providers")
    if not isinstance(providers, dict) or not providers:
        raise ProviderError("manifest: missing [providers.*] tables")
    allowed_tasks = {"cluster", "outlier"}
    for provider_id, spec in providers.items():
        if not isinstance(spec, dict):
            raise ProviderError(f"{provider_id}: manifest entry must be a table")
        if "task" in spec and spec["task"] not in allowed_tasks:
            raise ProviderError(f"{provider_id}: invalid task {spec['task']!r}")
        if "files" not in spec:
            raise ProviderError(f"{provider_id}: manifest has no files")
        files = spec["files"]
        if not isinstance(files, list) or not files:
            raise ProviderError(f"{provider_id}: files must be a non-empty list")
        for entry in files:
            if not isinstance(entry, dict):
                raise ProviderError(f"{provider_id}: file entry must be a table")
            if "id" not in entry and "path" not in entry:
                raise ProviderError(f"{provider_id}: file entry missing id/path")
            if "output" not in entry:
                raise ProviderError(f"{provider_id}: file entry missing output")
            if "url" in entry and not entry["url"].startswith("https://"):
                raise ProviderError(f"{provider_id}: url must be https: {entry['url']}")
            if not str(Path(entry["output"])).startswith("external/"):
                raise ProviderError(
                    f"{provider_id}: output must start with external/: {entry['output']}"
                )
            if (
                "size" not in entry
                and "bytes" not in entry
                and "md5" not in entry
                and "blob" not in entry
            ):
                raise ProviderError(
                    f"{provider_id}: file entry needs at least one checksum (size/bytes/md5/blob)"
                )
        if provider_id == "rialto":
            roles = {entry.get("role") for entry in files}
            if roles != {"data", "labels"}:
                raise ProviderError("rialto: files must list role data and role labels")
        if provider_id == "smd":
            roles_by_id: dict[str, set[str]] = {}
            for entry in files:
                machine_id = entry.get("id")
                role = entry.get("role")
                if not machine_id or role not in {"train", "test", "test_label"}:
                    raise ProviderError("smd: each file needs id and role train/test/test_label")
                roles_by_id.setdefault(machine_id, set()).add(role)
            if not roles_by_id:
                raise ProviderError("smd: no machines in the manifest")
            for machine_id, roles in roles_by_id.items():
                if roles != {"train", "test", "test_label"}:
                    raise ProviderError(f"smd {machine_id}: need train, test and test_label")
        if provider_id == "gecco":
            if spec.get("id_column") != 0:
                raise ProviderError("gecco: id_column must be 0")
            if spec.get("time_attribute") != "time":
                raise ProviderError("gecco: time_attribute must be time")


def provider_ids(manifest: dict) -> list[str]:
    return list(manifest["providers"].keys())


def provider_spec(manifest: dict, provider_id: str) -> dict:
    try:
        spec = manifest["providers"][provider_id]
    except KeyError as exc:
        known = ", ".join(provider_ids(manifest))
        raise ProviderError(f"unknown provider {provider_id!r} (known: {known})") from exc
    if "files" not in spec:
        raise ProviderError(f"{provider_id}: manifest has no files")
    return spec


def ensure_inside(path: Path, root: Path) -> Path:
    path = path.resolve()
    root = root.resolve()
    if path != root and root not in path.parents:
        raise ProviderError(f"{path} is outside {root}")
    return path


def reset_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    for child in path.iterdir():
        if child.is_file():
            child.unlink()


def md5_file(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def git_blob_sha1(path: Path) -> str:
    size = path.stat().st_size
    digest = hashlib.sha1()
    digest.update(f"blob {size}\0".encode())
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def file_matches(path: Path, *, size: int | None, md5: str | None, blob: str | None) -> bool:
    if not path.is_file():
        return False
    if size is not None and path.stat().st_size != size:
        return False
    if md5 is not None and md5_file(path) != md5:
        return False
    if blob is not None and git_blob_sha1(path) != blob:
        return False
    return True


def urlopen_retry(request: urllib.request.Request, timeout: int):
    last: Exception | None = None
    for attempt in range(3):
        try:
            return urllib.request.urlopen(request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise ProviderError(f"GET {request.full_url}: HTTP {exc.code}") from exc
        except urllib.error.URLError as exc:
            last = exc
            if attempt == 2:
                break
        time.sleep(2 * (attempt + 1))
    raise ProviderError(f"GET {request.full_url}: {last}")


def download_file(
    url: str,
    dest: Path,
    *,
    size: int | None = None,
    md5: str | None = None,
    blob: str | None = None,
) -> Path:
    """Download `url` to `dest`. Reuse the file when the manifest checksum matches."""
    dest = ensure_inside(dest, ROOT)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if file_matches(dest, size=size, md5=md5, blob=blob):
        print(f"cache hit {dest.relative_to(ROOT)}", flush=True)
        return dest
    tmp = dest.with_name(dest.name + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    written = 0
    try:
        with urlopen_retry(request, timeout=120) as response, tmp.open("wb") as handle:
            while True:
                chunk = response.read(1 << 20)
                if not chunk:
                    break
                handle.write(chunk)
                written += len(chunk)
                if written // (20 << 20) != (written - len(chunk)) // (20 << 20):
                    print(f"  {dest.name}: {written // (1 << 20)} MiB", flush=True)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    if size is not None and written != size:
        tmp.unlink(missing_ok=True)
        raise ProviderError(f"{url}: expected {size} bytes, got {written}")
    tmp.replace(dest)
    if md5 is not None and md5_file(dest) != md5:
        dest.unlink(missing_ok=True)
        raise ProviderError(f"{url}: md5 does not match the manifest")
    if blob is not None and git_blob_sha1(dest) != blob:
        dest.unlink(missing_ok=True)
        raise ProviderError(f"{url}: git blob sha1 does not match the manifest")
    print(f"downloaded {dest.relative_to(ROOT)} ({written} bytes)", flush=True)
    return dest


def read_prefix(url: str, limit: int) -> bytes:
    """First `limit` bytes. Stop there even if the server ignores Range."""
    request = urllib.request.Request(
        url,
        headers={"User-Agent": USER_AGENT, "Range": f"bytes=0-{limit - 1}"},
    )
    chunks: list[bytes] = []
    got = 0
    with urlopen_retry(request, timeout=60) as response:
        while got < limit:
            block = response.read(min(65536, limit - got))
            if not block:
                break
            chunks.append(block)
            got += len(block)
    if got == 0:
        raise ProviderError(f"{url}: empty response")
    return b"".join(chunks)


def complete_text(blob: bytes) -> str:
    try:
        text = blob.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProviderError(f"source is not UTF-8: {exc}") from exc
    if text and not text.endswith("\n"):
        text = text.rsplit("\n", 1)[0]
    if not text.strip():
        raise ProviderError("prefix has no complete line")
    return text


def rust_round(value: float) -> int:
    """Match Rust `f64::round` (half away from zero), then cast to i64."""
    if math.isnan(value) or math.isinf(value):
        raise ProviderError(f"class is not finite: {value}")
    if value >= 0:
        return math.floor(value + 0.5)
    return math.ceil(value - 0.5)


def write_arff(path: Path, relation: str, attributes: list[str], rows, comments: list[tuple[str, str]]) -> int:
    """Write a numeric ARFF. `rows` yields string columns, last one the class."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    count = 0
    try:
        with tmp.open("w", encoding="utf-8", newline="\n") as handle:
            handle.write("% format_version: 1\n")
            for key, value in comments:
                handle.write(f"% {key}: {value}\n")
            handle.write(f"@relation {relation}\n")
            for name in attributes:
                handle.write(f"@attribute {name} real\n")
            handle.write("@attribute class real\n")
            handle.write("@data\n")
            width = len(attributes) + 1
            for row in rows:
                if len(row) != width:
                    raise ProviderError(f"{path.name}: row {count + 1} has {len(row)} columns, expected {width}")
                handle.write(",".join(row))
                handle.write("\n")
                count += 1
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    if count < MIN_ROWS:
        tmp.unlink(missing_ok=True)
        raise ProviderError(f"{path.name}: only {count} rows (need at least {MIN_ROWS})")
    tmp.replace(path)
    return count


class ArffTable:
    def __init__(
        self,
        path: Path,
        comments: dict[str, str],
        n_features: int,
        features: list[float],
        labels: list[int],
        times: list[float] | None = None,
    ):
        self.path = path
        self.comments = comments
        self.n_features = n_features
        self.features = features
        self.labels = labels
        self.times = times

    @property
    def n_rows(self) -> int:
        return len(self.labels)


def attribute_name(line: str) -> str | None:
    """Name from an `@attribute` line, matching sdo-eval `src/arff.rs`."""
    rest: str | None = None
    for prefix in ("@attribute", "@ATTRIBUTE", "@Attribute"):
        if line.startswith(prefix):
            rest = line[len(prefix) :].strip()
            break
    if rest is None or not rest:
        return None
    if rest[0] in {"'", '"'}:
        quote = rest[0]
        name = rest[1:].split(quote, 1)[0]
    else:
        name = rest.split()[0]
    return name or None


def time_column(names: list[str], n_cols: int) -> int | None:
    """Index of `time` or `timestamp` when the attribute list matches the row width."""
    if len(names) != n_cols:
        return None
    for index, name in enumerate(names):
        lowered = name.lower()
        if lowered == "time" or lowered == "timestamp":
            return index
    return None


def load_arff(path: Path) -> ArffTable:
    """Numeric ARFF reader aligned with sdo-eval `src/arff.rs` `load_arff`.

    The last column is the class. An attribute named `time` or `timestamp`
    (any case) is the clock and does not count toward `n_features`.
    """
    comments: dict[str, str] = {}
    in_data = False
    names: list[str] = []
    n_features: int | None = None
    features: list[float] = []
    labels: list[int] = []
    times: list[float] = []
    saw_time = False
    with path.open(encoding="utf-8", newline="") as handle:
        for line_no, line in enumerate(handle, start=1):
            trimmed = line.strip()
            if not trimmed or trimmed.startswith("%"):
                if trimmed.startswith("%") and ": " in trimmed:
                    key, value = trimmed[1:].strip().split(": ", 1)
                    comments[key] = value
                continue
            if not in_data:
                if trimmed.lower() == "@data":
                    in_data = True
                    continue
                name = attribute_name(trimmed)
                if name is not None:
                    names.append(name)
                continue
            cols: list[float] = []
            for part in trimmed.split(","):
                part = part.strip()
                if not part:
                    continue
                try:
                    cols.append(float(part))
                except ValueError as exc:
                    raise ProviderError(f"{path}:{line_no}: not a number: {part}") from exc
            if len(cols) < 2:
                raise ProviderError(f"{path}:{line_no}: expected at least one feature and a class")
            time_idx = time_column(names, len(cols))
            class_idx = len(cols) - 1
            if time_idx is not None and time_idx == class_idx:
                raise ProviderError(f"{path}:{line_no}: time column cannot be the class")
            row: list[float] = []
            for index, value in enumerate(cols):
                if index == class_idx:
                    continue
                if time_idx is not None and index == time_idx:
                    continue
                row.append(value)
            if not row:
                raise ProviderError(
                    f"{path}:{line_no}: expected at least one feature besides time and class"
                )
            if n_features is None:
                n_features = len(row)
            elif len(row) != n_features:
                raise ProviderError(f"{path}:{line_no}: expected {n_features} features, got {len(row)}")
            if time_idx is not None:
                saw_time = True
                times.append(cols[time_idx])
            features.extend(row)
            labels.append(rust_round(cols[class_idx]))
    if not in_data:
        raise ProviderError(f"{path}: missing @data section")
    if not labels:
        raise ProviderError(f"{path}: no data rows")
    if n_features is None or n_features < 1:
        raise ProviderError(f"{path}: need at least one feature column")
    if len(labels) < MIN_ROWS:
        raise ProviderError(f"{path}: only {len(labels)} rows (need at least {MIN_ROWS})")
    return ArffTable(path, comments, n_features, features, labels, times if saw_time else None)


def feature_column(table: ArffTable, index: int) -> list[float]:
    width = table.n_features
    return table.features[index::width]


def assert_id_not_written(table: ArffTable) -> None:
    """A kept running id would be feature 0 after a failed drop."""
    take = min(32, table.n_rows)
    column = feature_column(table, 0)
    if all(abs(column[i] - i) < 1e-9 for i in range(take)):
        raise ProviderError(f"{table.path}: id column was written (feature 0 is a running index)")


def running_index(token: str, index: int) -> None:
    if any(ch in token for ch in ".eE"):
        raise ProviderError(
            f"row {index}: column 0 is {token!r}, not an integer row id; refusing to drop it"
        )
    try:
        value = int(token)
    except ValueError as exc:
        raise ProviderError(f"row {index}: column 0 is {token!r}, not a row id") from exc
    if value != index:
        raise ProviderError(
            f"row {index}: column 0 is {value}, expected the running index {index}; refusing to drop it"
        )


def sesame_rows(lines, id_column: int, max_rows: int | None):
    """Yield feature tokens plus class. Drop `id_column` only after it matches 0..n-1."""
    expected: int | None = None
    kept = 0
    for raw in lines:
        cols = raw.split()
        if not cols:
            continue
        if expected is None:
            expected = len(cols)
        elif len(cols) != expected:
            raise ProviderError(f"sesame row {kept}: expected {expected} fields, got {len(cols)}")
        if id_column < 0 or id_column >= len(cols) - 1:
            raise ProviderError(f"id column {id_column} is not a feature column")
        if max_rows is not None and kept >= max_rows:
            return
        running_index(cols[id_column], kept)
        body = [tok for i, tok in enumerate(cols) if i != id_column]
        if len(body) < 2:
            raise ProviderError(f"sesame row {kept}: nothing left after dropping the id")
        kept += 1
        yield body


def source_exhausted_sesame(path: Path, id_column: int, max_rows: int) -> tuple[int, int, bool]:
    """Return (field count including id, kept rows, source ended before the cap)."""
    fields = 0
    kept = 0
    with path.open(encoding="utf-8", newline="") as handle:
        for line in handle:
            cols = line.split()
            if not cols:
                continue
            if fields == 0:
                fields = len(cols)
            elif len(cols) != fields:
                raise ProviderError(f"{path.name}: row {kept} has {len(cols)} fields, expected {fields}")
            if kept >= max_rows:
                return fields, kept, False
            running_index(cols[id_column], kept)
            kept += 1
    if kept < MIN_ROWS:
        raise ProviderError(f"{path.name}: source has only {kept} rows")
    return fields, kept, True


def open_sesame_body(path: Path, id_column: int, max_rows: int):
    written = 0
    with path.open(encoding="utf-8", newline="") as handle:
        for line in handle:
            if written >= max_rows:
                break
            cols = line.split()
            if not cols:
                continue
            written += 1
            yield [tok for i, tok in enumerate(cols) if i != id_column]


def iter_sesame_body_validated(path: Path, id_column: int, max_rows: int):
    """Yield feature tokens (id dropped) while validating the running index.

    Returns a tuple ``(iterator, state)`` where ``state`` is a dict filled
    during iteration with ``fields``, ``kept`` and ``exhausted``.
    The source is read exactly once.
    """
    state: dict = {"fields": 0, "kept": 0, "exhausted": False}

    def gen():
        with path.open(encoding="utf-8", newline="") as handle:
            for line in handle:
                if state["kept"] >= max_rows:
                    state["exhausted"] = True
                    return
                cols = line.split()
                if not cols:
                    continue
                if state["fields"] == 0:
                    state["fields"] = len(cols)
                elif len(cols) != state["fields"]:
                    raise ProviderError(
                        f"{path.name}: row {state['kept']} has {len(cols)} fields, expected {state['fields']}"
                    )
                if id_column < 0 or id_column >= len(cols) - 1:
                    raise ProviderError(f"id column {id_column} is not a feature column")
                running_index(cols[id_column], state["kept"])
                body = [tok for i, tok in enumerate(cols) if i != id_column]
                if len(body) < 2:
                    raise ProviderError(
                        f"sesame row {state['kept']}: nothing left after dropping the id"
                    )
                state["kept"] += 1
                yield body
            state["exhausted"] = True

    return gen(), state


def comment_int(table: ArffTable, key: str) -> int:
    try:
        return int(table.comments[key])
    except (KeyError, ValueError) as exc:
        raise ProviderError(f"{table.path}: missing numeric comment {key}") from exc


def assert_sesame_eval(table: ArffTable, cap: int) -> None:
    rows = comment_int(table, "rows")
    row_cap = comment_int(table, "row_cap")
    if row_cap != cap:
        raise ProviderError(f"{table.path}: row_cap {row_cap} != manifest {cap}")
    if table.n_rows != rows:
        raise ProviderError(f"{table.path}: {table.n_rows} data rows, comment says {rows}")
    exhausted = table.comments.get("source_exhausted")
    if exhausted not in ("true", "false"):
        raise ProviderError(f"{table.path}: source_exhausted comment missing")
    if exhausted == "false" and rows != cap:
        raise ProviderError(f"{table.path}: expected {cap} rows, found {rows}")
    if exhausted == "true" and rows > cap:
        raise ProviderError(f"{table.path}: {rows} rows exceed the cap {cap}")
    if table.comments.get("id_column_dropped") != "0":
        raise ProviderError(f"{table.path}: id column was not dropped")
    assert_id_not_written(table)
    if len(set(table.labels)) < 2:
        raise ProviderError(f"{table.path}: expected at least two classes")


def assert_bounds(table: ArffTable, spec: dict) -> None:
    if table.n_features != 3:
        raise ProviderError(f"{table.path}: expected 3 features, got {table.n_features}")
    if any(label != spec["class_value"] for label in table.labels):
        raise ProviderError(f"{table.path}: class is not {spec['class_value']} on every row")
    width = table.n_features
    lat = table.features[0::width]
    lon = table.features[1::width]
    hour = table.features[2::width]
    if any(value < spec["lat_min"] or value > spec["lat_max"] for value in lat):
        raise ProviderError(f"{table.path}: latitude outside {spec['lat_min']}..{spec['lat_max']}")
    if any(value < spec["lon_min"] or value > spec["lon_max"] for value in lon):
        raise ProviderError(f"{table.path}: longitude outside {spec['lon_min']}..{spec['lon_max']}")
    if any(value < 0 or value > 23 or abs(value - round(value)) > 1e-9 for value in hour):
        raise ProviderError(f"{table.path}: hour is not an integer in 0..23")


def skab_url(spec: dict, path: str) -> str:
    commit = spec["commit"]
    return f"https://raw.githubusercontent.com/waico/SKAB/{commit}/{path}"


def skab_output_name(source_path: str) -> str:
    rel = Path(source_path)
    parts = rel.parts[1:-1] + (rel.stem,)
    return "external/skab/" + "_".join(parts) + ".arff"


def raw_cache(provider_id: str, *parts: str) -> Path:
    return ROOT / "cache" / "raw" / provider_id / Path(*parts)


def probe_dir(provider_id: str) -> Path:
    path = ensure_inside(ROOT / "cache" / "smoke" / provider_id, ROOT / "cache" / "smoke")
    reset_dir(path)
    return path


def smoke_sesame(spec: dict) -> None:
    folder = probe_dir("sesame")
    limit = int(spec["smoke_bytes"])
    id_column = int(spec["id_column"])
    for entry in spec["files"]:
        blob = read_prefix(entry["url"], limit)
        if len(blob) > limit:
            raise ProviderError(f"{entry['source']}: prefix reader kept more than {limit} bytes")
        text = complete_text(blob)
        rows = list(sesame_rows(text.splitlines(), id_column, None))
        if not rows:
            raise ProviderError(f"{entry['source']}: prefix has no rows")
        classes = {row[-1] for row in rows}
        if len(classes) < 2:
            raise ProviderError(f"{entry['source']}: prefix has classes {sorted(classes)}")
        attributes = [f"f{i}" for i in range(len(rows[0]) - 1)]
        dest = ensure_inside(folder / f"{entry['id']}.arff", folder)
        write_arff(
            dest,
            entry["id"],
            attributes,
            rows,
            [
                ("provider", "sesame"),
                ("kind", "smoke"),
                ("source", entry["source"]),
                ("id_column_dropped", str(id_column)),
            ],
        )
        table = load_arff(dest)
        assert_id_not_written(table)
        print(f"smoke sesame: {entry['id']} {table.n_rows} rows, {len(set(table.labels))} classes", flush=True)


def iter_munich_rows(path: Path, spec: dict, limit: int | None):
    """startlat, startlon, local hour, class 0. File order is the stream."""
    import csv
    from datetime import datetime
    from zoneinfo import ZoneInfo

    zone = ZoneInfo(spec["hour_timezone"])
    class_value = str(int(spec["class_value"]))
    produced = 0
    with path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        fields = set(reader.fieldnames or [])
        if not {"startlat", "startlon", "starttime"} <= fields:
            raise ProviderError(f"{path.name}: missing startlat/startlon/starttime")
        for record in reader:
            if limit is not None and produced >= limit:
                break
            try:
                stamp = int(record["starttime"])
                lat = float(record["startlat"])
                lon = float(record["startlon"])
            except (TypeError, ValueError) as exc:
                raise ProviderError(f"{path.name}: bad row {produced + 1}") from exc
            if lat < spec["lat_min"] or lat > spec["lat_max"] or lon < spec["lon_min"] or lon > spec["lon_max"]:
                raise ProviderError(f"{path.name}: row {produced + 1} is outside the Munich box")
            hour = datetime.fromtimestamp(stamp, zone).hour
            produced += 1
            yield [record["startlat"].strip(), record["startlon"].strip(), str(hour), class_value]


def smoke_munich(spec: dict) -> None:
    folder = probe_dir("munich")
    entry = spec["files"][0]
    if len(spec["files"]) != 1:
        raise ProviderError("munich manifest must list exactly one file")
    src = download_file(
        entry["url"],
        raw_cache("munich", entry["source"]),
        size=int(entry["bytes"]),
        md5=entry["md5"],
    )
    limit = int(spec["smoke_rows"])
    rows = list(iter_munich_rows(src, spec, limit))
    dest = ensure_inside(folder / f"{entry['id']}.arff", folder)
    write_arff(
        dest,
        entry["id"],
        ["startlat", "startlon", "hour"],
        rows,
        [
            ("provider", "munich"),
            ("kind", "smoke"),
            ("source", entry["source"]),
            ("rows", str(len(rows))),
        ],
    )
    table = load_arff(dest)
    assert_bounds(table, spec)
    if table.times is not None:
        raise ProviderError(f"{dest.name}: munich has no time column")
    if table.n_rows != limit:
        raise ProviderError(f"munich probe has {table.n_rows} rows, expected {limit}")
    print(f"smoke munich: {table.n_rows} rows, class 0, lat/lon inside the city box", flush=True)


def parse_skab(path: Path, spec: dict) -> tuple[list[str], list[list[str]], str]:
    """Sensor columns, then `time` as seconds since the first datetime, then class.

    Returns attribute names, rows, and the first timestamp as text (`time_origin`).
    """
    import csv
    from datetime import datetime
    from zoneinfo import ZoneInfo

    drop = set(spec["drop_columns"])
    anomaly = spec["anomaly_column"]
    positive = float(spec["positive_value"])
    time_column = spec["time_column"]
    time_attribute = spec["time_attribute"]
    time_format = spec["time_format"]
    time_tz = spec.get("time_timezone")
    zone = ZoneInfo(time_tz) if time_tz else None
    drop.add(time_column)
    with path.open(newline="") as handle:
        reader = csv.reader(handle, delimiter=";")
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ProviderError(f"{path}: empty csv") from exc
        expected = spec.get("header")
        if expected is not None and header != list(expected):
            raise ProviderError(f"{path}: header {header} != manifest")
        if anomaly not in header:
            raise ProviderError(f"{path}: no {anomaly} column")
        if time_column not in header:
            raise ProviderError(f"{path}: no {time_column} column")
        anomaly_at = header.index(anomaly)
        time_at = header.index(time_column)
        keep = [i for i, name in enumerate(header) if name not in drop and i != anomaly_at]
        if not keep:
            raise ProviderError(f"{path}: no feature columns")
        parsed: list[tuple[list[str], datetime]] = []
        for record in reader:
            if not record or all(not cell.strip() for cell in record):
                continue
            if len(record) != len(header):
                raise ProviderError(f"{path}: ragged row {len(parsed) + 1}")
            try:
                stamp = datetime.strptime(record[time_at].strip(), time_format)
                if zone is not None:
                    stamp = stamp.replace(tzinfo=zone)
            except ValueError as exc:
                raise ProviderError(f"{path}: row {len(parsed) + 1} datetime {record[time_at]!r}") from exc
            parsed.append((record, stamp))
    if not parsed:
        raise ProviderError(f"{path}: no data rows")
    origin = parsed[0][1]
    names = [arff_name(header[i]) for i in keep] + [time_attribute]
    rows: list[list[str]] = []
    previous = 0
    for index, (record, stamp) in enumerate(parsed, start=1):
        delta = (stamp - origin).total_seconds()
        if abs(delta - round(delta)) > 1e-6:
            raise ProviderError(f"{path}: row {index} is not a whole number of seconds from t0")
        seconds = int(round(delta))
        if seconds < previous:
            raise ProviderError(f"{path}: row {index} time {seconds} is before {previous}")
        previous = seconds
        try:
            anomaly_value = float(record[anomaly_at])
        except ValueError as exc:
            raise ProviderError(f"{path}: row {index} anomaly {record[anomaly_at]!r} is not a number") from exc
        label = spec["positive_class"] if anomaly_value == positive else spec["negative_class"]
        rows.append([record[i].strip() for i in keep] + [str(seconds), str(int(label))])
    return names, rows, origin.strftime(time_format)


def arff_name(source: str) -> str:
    chars = []
    for char in source.strip():
        chars.append(char if char.isalnum() or char == "_" else "_")
    name = "".join(chars)
    while "__" in name:
        name = name.replace("__", "_")
    name = name.strip("_")
    if not name:
        raise ProviderError(f"cannot turn {source!r} into an ARFF attribute name")
    return name


def attribute_names(path: Path) -> list[str]:
    names: list[str] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if stripped.lower() == "@data":
                break
            if stripped.lower().startswith("@attribute "):
                names.append(stripped.split()[1])
    return names


def assert_time_attribute(table: ArffTable, attribute: str, *, monotonic: bool) -> None:
    names = attribute_names(table.path)
    if len(names) < 2 or names[-1] != "class" or names[-2] != attribute:
        raise ProviderError(f"{table.path}: expected attribute {attribute} immediately before class")
    if table.n_features != len(names) - 2:
        raise ProviderError(f"{table.path}: feature count does not match the attribute list")
    if table.times is None:
        raise ProviderError(f"{table.path}: missing time column")
    column = table.times
    if len(column) != table.n_rows:
        raise ProviderError(f"{table.path}: time column has {len(column)} values, expected {table.n_rows}")
    if column[0] != 0.0:
        raise ProviderError(f"{table.path}: time does not start at 0")
    if any(abs(value - round(value)) > 1e-9 for value in column):
        raise ProviderError(f"{table.path}: time is not a whole number of seconds")
    if monotonic and any(column[i] < column[i - 1] for i in range(1, len(column))):
        raise ProviderError(f"{table.path}: time goes backwards")
    if column[-1] <= 0:
        raise ProviderError(f"{table.path}: time does not advance")


def assert_skab_time(table: ArffTable, attribute: str) -> None:
    assert_time_attribute(table, attribute, monotonic=True)


def smoke_skab(spec: dict) -> None:
    folder = probe_dir("skab")
    source = spec["smoke_path"]
    entry = next((item for item in spec["files"] if item["path"] == source), None)
    if entry is None:
        raise ProviderError(f"skab smoke_path {source} is not in the manifest")
    src = download_file(
        skab_url(spec, source),
        raw_cache("skab", source),
        size=int(entry["bytes"]),
        blob=entry["blob"],
    )
    names, rows, origin = parse_skab(src, spec)
    dest = ensure_inside(folder / Path(skab_output_name(source)).name, folder)
    write_arff(
        dest,
        dest.stem,
        names,
        rows,
        [
            ("provider", "skab"),
            ("kind", "smoke"),
            ("source", source),
            ("time", "seconds since the first datetime of this file"),
            ("time_origin", origin),
        ],
    )
    table = load_arff(dest)
    labels = set(table.labels)
    if -1 not in labels or 0 not in labels:
        raise ProviderError(f"{dest.name}: classes are {sorted(labels)}, expected -1 and 0")
    if table.n_features != 8:
        raise ProviderError(f"{dest.name}: expected 8 sensor features, got {table.n_features}")
    assert_skab_time(table, spec["time_attribute"])
    print(
        f"smoke skab: {Path(source).name} {table.n_rows} rows, classes {sorted(labels)}, time 0..{int(table.times[-1])}",
        flush=True,
    )


def eval_sesame(spec: dict) -> None:
    cap = int(spec["max_rows"])
    for entry in spec["files"]:
        path = ensure_inside(ROOT / entry["output"], ROOT / "external")
        if not path.is_file():
            raise ProviderError(f"missing {entry['output']} (run providers/fetch.py sesame)")
        table = load_arff(path)
        assert_sesame_eval(table, cap)
        print(f"eval sesame: {path.name} {table.n_rows} rows, {table.n_features} features", flush=True)


def eval_munich(spec: dict) -> None:
    entry = spec["files"][0]
    path = ensure_inside(ROOT / entry["output"], ROOT / "external")
    if not path.is_file():
        raise ProviderError(f"missing {entry['output']} (run providers/fetch.py munich)")
    table = load_arff(path)
    expected = int(entry["rows"])
    if table.n_rows != expected or comment_int(table, "rows") != expected:
        raise ProviderError(f"{path.name}: expected {expected} sample rows, found {table.n_rows}")
    assert_bounds(table, spec)
    if table.times is not None:
        raise ProviderError(f"{path.name}: munich has no time column")
    print(f"eval munich: {path.name} {table.n_rows} rows", flush=True)


def eval_skab(spec: dict) -> None:
    folder = ensure_inside(ROOT / "external" / "skab", ROOT / "external")
    expected = {ensure_inside(ROOT / skab_output_name(item["path"]), ROOT / "external") for item in spec["files"]}
    if not folder.is_dir():
        raise ProviderError("missing external/skab (run providers/fetch.py skab)")
    found = {path.resolve() for path in folder.glob("*.arff")}
    if found != expected:
        missing = sorted(str(path.relative_to(ROOT)) for path in expected - found)
        extra = sorted(str(path.relative_to(ROOT)) for path in found - expected)
        raise ProviderError(f"skab files mismatch, missing={missing}, extra={extra}")
    for path in sorted(expected):
        table = load_arff(path)
        labels = set(table.labels)
        if -1 not in labels or 0 not in labels:
            raise ProviderError(f"{path.name}: classes are {sorted(labels)}, expected -1 and 0")
        if table.n_features != 8:
            raise ProviderError(f"{path.name}: expected 8 sensor features, got {table.n_features}")
        assert_skab_time(table, spec["time_attribute"])
        print(f"eval skab: {path.name} {table.n_rows} rows", flush=True)


def download_listed(provider_id: str, entry: dict, url: str | None = None) -> Path:
    source = entry.get("source") or entry["path"]
    return download_file(
        url or entry["url"],
        raw_cache(provider_id, source),
        size=int(entry["bytes"]),
        md5=entry.get("md5"),
        blob=entry.get("blob"),
    )


def rialto_parts(spec: dict) -> tuple[dict, dict]:
    data = next((entry for entry in spec["files"] if entry.get("role") == "data"), None)
    labels = next((entry for entry in spec["files"] if entry.get("role") == "labels"), None)
    if data is None or labels is None:
        raise ProviderError("rialto manifest must list role data and role labels")
    return data, labels


def iter_rialto_rows(data_path: Path, labels_path: Path, features: int, limit: int | None):
    """Space-separated features plus the matching label line. No id, no clock."""
    produced = 0
    with data_path.open(encoding="utf-8") as data, labels_path.open(encoding="utf-8") as labels:
        while True:
            if limit is not None and produced >= limit:
                return
            data_line = data.readline()
            label_line = labels.readline()
            if not data_line and not label_line:
                return
            if not data_line or not label_line:
                raise ProviderError("rialto data and labels have different lengths")
            cols = data_line.split()
            label = label_line.strip()
            if not cols and not label:
                continue
            if len(cols) != features:
                raise ProviderError(
                    f"{data_path.name}: row {produced + 1} has {len(cols)} fields, expected {features}"
                )
            if not label:
                raise ProviderError(f"{labels_path.name}: empty label on row {produced + 1}")
            try:
                for token in cols:
                    float(token)
                class_value = int(label)
            except ValueError as exc:
                raise ProviderError(f"rialto row {produced + 1} is not numeric") from exc
            produced += 1
            yield cols + [str(class_value)]


def smoke_rialto(spec: dict) -> None:
    folder = probe_dir("rialto")
    data_entry, labels_entry = rialto_parts(spec)
    data_src = download_listed("rialto", data_entry)
    labels_src = download_listed("rialto", labels_entry)
    limit = int(spec["smoke_rows"])
    rows = list(iter_rialto_rows(data_src, labels_src, int(spec["features"]), limit))
    dest = ensure_inside(folder / "rialto.arff", folder)
    write_arff(
        dest,
        "rialto",
        [f"f{i}" for i in range(int(spec["features"]))],
        rows,
        [
            ("provider", "rialto"),
            ("kind", "smoke"),
            ("source", data_entry["source"]),
            ("rows", str(len(rows))),
        ],
    )
    table = load_arff(dest)
    if table.n_features != int(spec["features"]):
        raise ProviderError(f"rialto probe has {table.n_features} features, expected {spec['features']}")
    if table.n_rows != limit:
        raise ProviderError(f"rialto probe has {table.n_rows} rows, expected {limit}")
    if len(set(table.labels)) < 2:
        raise ProviderError(f"rialto probe has classes {sorted(set(table.labels))}")
    print(f"smoke rialto: {table.n_rows} rows, {len(set(table.labels))} classes", flush=True)


def eval_rialto(spec: dict) -> None:
    data_entry, _labels_entry = rialto_parts(spec)
    path = ensure_inside(ROOT / data_entry["output"], ROOT / "external")
    if not path.is_file():
        raise ProviderError(f"missing {data_entry['output']} (run providers/fetch.py rialto)")
    table = load_arff(path)
    expected = int(spec["rows"])
    if table.n_rows != expected or comment_int(table, "rows") != expected:
        raise ProviderError(f"{path.name}: expected {expected} rows, found {table.n_rows}")
    if table.n_features != int(spec["features"]):
        raise ProviderError(f"{path.name}: expected {spec['features']} features, got {table.n_features}")
    if len(set(table.labels)) < 2:
        raise ProviderError(f"{path.name}: expected at least two classes")
    print(f"eval rialto: {path.name} {table.n_rows} rows, {table.n_features} features", flush=True)


def iter_powersupply_rows(path: Path, features: int, limit: int | None):
    """Source ARFF starts at @data. Two features, class 0-23."""
    produced = 0
    in_data = False
    with path.open(encoding="utf-8", newline="") as handle:
        for line_no, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not in_data:
                if stripped.lower() == "@data":
                    in_data = True
                continue
            if not stripped:
                continue
            if limit is not None and produced >= limit:
                return
            cols = [part.strip() for part in stripped.split(",")]
            if cols and cols[-1] == "":
                cols = cols[:-1]
            if len(cols) != features + 1:
                raise ProviderError(
                    f"{path.name}:{line_no}: expected {features + 1} columns, got {len(cols)}"
                )
            try:
                for token in cols:
                    float(token)
            except ValueError as exc:
                raise ProviderError(f"{path.name}:{line_no}: not a number") from exc
            produced += 1
            yield cols
    if not in_data:
        raise ProviderError(f"{path.name}: missing @data section")


def smoke_powersupply(spec: dict) -> None:
    folder = probe_dir("powersupply")
    if len(spec["files"]) != 1:
        raise ProviderError("powersupply manifest must list exactly one file")
    entry = spec["files"][0]
    src = download_listed("powersupply", entry)
    limit = int(spec["smoke_rows"])
    rows = list(iter_powersupply_rows(src, int(spec["features"]), limit))
    dest = ensure_inside(folder / "powersupply.arff", folder)
    write_arff(
        dest,
        "powersupply",
        [f"f{i}" for i in range(int(spec["features"]))],
        rows,
        [
            ("provider", "powersupply"),
            ("kind", "smoke"),
            ("source", entry["source"]),
            ("rows", str(len(rows))),
        ],
    )
    table = load_arff(dest)
    if table.n_features != int(spec["features"]):
        raise ProviderError(
            f"powersupply probe has {table.n_features} features, expected {spec['features']}"
        )
    if table.n_rows != limit:
        raise ProviderError(f"powersupply probe has {table.n_rows} rows, expected {limit}")
    if len(set(table.labels)) < 2:
        raise ProviderError(f"powersupply probe has classes {sorted(set(table.labels))}")
    print(f"smoke powersupply: {table.n_rows} rows, {len(set(table.labels))} classes", flush=True)


def eval_powersupply(spec: dict) -> None:
    entry = spec["files"][0]
    path = ensure_inside(ROOT / entry["output"], ROOT / "external")
    if not path.is_file():
        raise ProviderError(f"missing {entry['output']} (run providers/fetch.py powersupply)")
    table = load_arff(path)
    expected = int(spec["rows"])
    if table.n_rows != expected or comment_int(table, "rows") != expected:
        raise ProviderError(f"{path.name}: expected {expected} rows, found {table.n_rows}")
    if table.n_features != int(spec["features"]):
        raise ProviderError(f"{path.name}: expected {spec['features']} features, got {table.n_features}")
    if len(set(table.labels)) < 2:
        raise ProviderError(f"{path.name}: expected at least two classes")
    print(f"eval powersupply: {path.name} {table.n_rows} rows, {table.n_features} features", flush=True)


def missing_sensor(token: str) -> bool:
    return token.strip() in {"", "NA", "NaN", "nan", "?"}


def parse_gecco(path: Path, spec: dict) -> tuple[list[str], list[list[str]], str]:
    """Drop the running id and NA rows. Keep `time` as seconds from the first kept stamp."""
    import csv
    from datetime import datetime

    sensors = list(spec["sensor_columns"])
    time_column = spec["time_column"]
    time_attribute = spec["time_attribute"]
    time_format = spec["time_format"]
    event_column = spec["event_column"]
    positive = spec["positive_value"]
    id_origin = int(spec["id_origin"])
    with path.open(newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ProviderError(f"{path}: empty csv") from exc
        expected = spec.get("header")
        if expected is not None and header != list(expected):
            raise ProviderError(f"{path}: header {header} != manifest")
        if time_column not in header or event_column not in header:
            raise ProviderError(f"{path}: missing {time_column} or {event_column}")
        for name in sensors:
            if name not in header:
                raise ProviderError(f"{path}: missing sensor {name}")
        time_at = header.index(time_column)
        event_at = header.index(event_column)
        sensor_at = [header.index(name) for name in sensors]
        kept: list[tuple[list[str], datetime, str]] = []
        source_rows = 0
        dropped = 0
        for record in reader:
            if not record or all(not cell.strip() for cell in record):
                continue
            source_rows += 1
            if len(record) != len(header):
                raise ProviderError(f"{path}: ragged row {source_rows}")
            running_index(record[0].strip(), source_rows - 1 + id_origin)
            try:
                stamp = datetime.strptime(record[time_at].strip(), time_format)
            except ValueError as exc:
                raise ProviderError(f"{path}: row {source_rows} Time {record[time_at]!r}") from exc
            if any(missing_sensor(record[i]) for i in sensor_at):
                dropped += 1
                continue
            event = record[event_at].strip()
            if event not in {positive, "FALSE", "TRUE", "0", "1"}:
                raise ProviderError(f"{path}: row {source_rows} EVENT {event!r}")
            kept.append(([record[i].strip() for i in sensor_at], stamp, event))
    if not kept:
        raise ProviderError(f"{path}: no data rows after dropping missing sensors")
    expected_source = spec.get("source_rows")
    if expected_source is not None and source_rows != int(expected_source):
        raise ProviderError(f"{path}: {source_rows} source rows, manifest expects {expected_source}")
    expected_dropped = spec.get("dropped_missing")
    if expected_dropped is not None and dropped != int(expected_dropped):
        raise ProviderError(f"{path}: dropped {dropped} NA rows, manifest expects {expected_dropped}")
    origin = kept[0][1]
    names = [arff_name(name) for name in sensors] + [time_attribute]
    rows: list[list[str]] = []
    for index, (values, stamp, event) in enumerate(kept, start=1):
        delta = (stamp - origin).total_seconds()
        if abs(delta - round(delta)) > 1e-6:
            raise ProviderError(f"{path}: kept row {index} is not a whole number of seconds from t0")
        seconds = int(round(delta))
        label = spec["positive_class"] if event == positive else spec["negative_class"]
        rows.append(values + [str(seconds), str(int(label))])
    return names, rows, origin.strftime(time_format)


def smoke_gecco(spec: dict) -> None:
    folder = probe_dir("gecco")
    if len(spec["files"]) != 1:
        raise ProviderError("gecco manifest must list exactly one file")
    entry = spec["files"][0]
    src = download_listed("gecco", entry)
    names, rows, origin = parse_gecco(src, spec)
    dest = ensure_inside(folder / "gecco2018.arff", folder)
    write_arff(
        dest,
        dest.stem,
        names,
        rows,
        [
            ("provider", "gecco"),
            ("kind", "smoke"),
            ("source", entry["source"]),
            ("time", "seconds since the first kept Time of this file"),
            ("time_origin", origin),
            ("id_column_dropped", "0"),
        ],
    )
    table = load_arff(dest)
    labels = set(table.labels)
    if -1 not in labels or 0 not in labels:
        raise ProviderError(f"{dest.name}: classes are {sorted(labels)}, expected -1 and 0")
    if table.n_features != int(spec["features"]):
        raise ProviderError(
            f"{dest.name}: expected {spec['features']} sensor features, got {table.n_features}"
        )
    assert_time_attribute(table, spec["time_attribute"], monotonic=False)
    assert_id_not_written(table)
    print(
        f"smoke gecco: {table.n_rows} rows, classes {sorted(labels)}, time 0..{int(table.times[-1])}",
        flush=True,
    )


def eval_gecco(spec: dict) -> None:
    entry = spec["files"][0]
    path = ensure_inside(ROOT / entry["output"], ROOT / "external")
    if not path.is_file():
        raise ProviderError(f"missing {entry['output']} (run providers/fetch.py gecco)")
    table = load_arff(path)
    expected = int(spec["rows"])
    if table.n_rows != expected or comment_int(table, "rows") != expected:
        raise ProviderError(f"{path.name}: expected {expected} rows, found {table.n_rows}")
    if table.n_features != int(spec["features"]):
        raise ProviderError(
            f"{path.name}: expected {spec['features']} sensor features, got {table.n_features}"
        )
    labels = set(table.labels)
    if -1 not in labels or 0 not in labels:
        raise ProviderError(f"{path.name}: classes are {sorted(labels)}, expected -1 and 0")
    if table.comments.get("id_column_dropped") != "0":
        raise ProviderError(f"{path.name}: id column was not dropped")
    assert_id_not_written(table)
    assert_time_attribute(table, spec["time_attribute"], monotonic=False)
    print(f"eval gecco: {path.name} {table.n_rows} rows", flush=True)


def smd_url(spec: dict, path: str) -> str:
    commit = spec["commit"]
    return f"https://raw.githubusercontent.com/NetManAIOps/OmniAnomaly/{commit}/{path}"


def smd_machine_ids(spec: dict) -> list[str]:
    ids: list[str] = []
    for entry in spec["files"]:
        if entry["id"] not in ids:
            ids.append(entry["id"])
    return ids


def smd_parts(spec: dict, machine_id: str) -> dict[str, dict]:
    parts = {entry["role"]: entry for entry in spec["files"] if entry["id"] == machine_id}
    for role in ("train", "test", "test_label"):
        if role not in parts:
            raise ProviderError(f"smd {machine_id}: missing {role}")
    return parts


def read_smd_matrix(path: Path, features: int) -> list[list[str]]:
    rows: list[list[str]] = []
    with path.open(encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            cols = [part.strip() for part in stripped.split(",")]
            if len(cols) != features:
                raise ProviderError(
                    f"{path.name}:{line_no}: expected {features} features, got {len(cols)}"
                )
            try:
                for token in cols:
                    float(token)
            except ValueError as exc:
                raise ProviderError(f"{path.name}:{line_no}: not a number") from exc
            rows.append(cols)
    if not rows:
        raise ProviderError(f"{path.name}: no data rows")
    return rows


def read_smd_labels(path: Path) -> list[int]:
    labels: list[int] = []
    with path.open(encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                value = int(stripped)
            except ValueError as exc:
                raise ProviderError(f"{path.name}:{line_no}: label {stripped!r} is not an integer") from exc
            if value not in (0, 1):
                raise ProviderError(f"{path.name}:{line_no}: label {value} is not 0 or 1")
            labels.append(value)
    if not labels:
        raise ProviderError(f"{path.name}: no labels")
    return labels


def iter_smd_rows(train_path: Path, test_path: Path, label_path: Path, spec: dict):
    """Train rows are class 0. Test rows use test_label: 1 becomes -1, otherwise 0."""
    features = int(spec["features"])
    train = read_smd_matrix(train_path, features)
    test = read_smd_matrix(test_path, features)
    labels = read_smd_labels(label_path)
    if len(test) != len(labels):
        raise ProviderError(
            f"{test_path.name}: {len(test)} test rows, {label_path.name} has {len(labels)} labels"
        )
    negative = str(int(spec["negative_class"]))
    positive = str(int(spec["positive_class"]))
    positive_value = int(spec["positive_value"])
    for row in train:
        yield row + [negative]
    for row, value in zip(test, labels):
        yield row + [positive if value == positive_value else negative]


def download_smd_machine(spec: dict, machine_id: str) -> tuple[Path, Path, Path, dict]:
    parts = smd_parts(spec, machine_id)
    paths = []
    for role in ("train", "test", "test_label"):
        entry = parts[role]
        paths.append(download_listed("smd", entry, smd_url(spec, entry["path"])))
    return paths[0], paths[1], paths[2], parts


def write_smd_cut(dest: Path, spec: dict, machine_id: str, kind: str) -> int:
    train_path, test_path, label_path, parts = download_smd_machine(spec, machine_id)
    rows = list(iter_smd_rows(train_path, test_path, label_path, spec))
    expected = int(parts["train"]["rows"]) + int(parts["test"]["rows"])
    if len(rows) != expected:
        raise ProviderError(f"{machine_id}: parsed {len(rows)} rows, manifest expects {expected}")
    written = write_arff(
        dest,
        machine_id,
        [f"f{i}" for i in range(int(spec["features"]))],
        rows,
        [
            ("provider", "smd"),
            ("kind", kind),
            ("machine", parts["train"]["machine"]),
            ("source", parts["train"]["path"]),
            ("repo", spec["repo"]),
            ("commit", spec["commit"]),
            ("license", spec["license"]),
            ("rows", str(len(rows))),
            ("train_rows", str(parts["train"]["rows"])),
            ("test_rows", str(parts["test"]["rows"])),
            ("anomaly", "test_label 1 -> class -1, otherwise 0; train is class 0"),
        ],
    )
    return written


def smoke_smd(spec: dict) -> None:
    folder = probe_dir("smd")
    smoke_machine = spec["smoke_machine"]
    machine_id = next(
        (entry["id"] for entry in spec["files"] if entry.get("machine") == smoke_machine),
        None,
    )
    if machine_id is None:
        raise ProviderError(f"smd smoke_machine {smoke_machine} is not in the manifest")
    dest = ensure_inside(folder / f"{machine_id}.arff", folder)
    write_smd_cut(dest, spec, machine_id, "smoke")
    table = load_arff(dest)
    labels = set(table.labels)
    if -1 not in labels or 0 not in labels:
        raise ProviderError(f"{dest.name}: classes are {sorted(labels)}, expected -1 and 0")
    if table.n_features != int(spec["features"]):
        raise ProviderError(f"{dest.name}: expected {spec['features']} features, got {table.n_features}")
    print(f"smoke smd: {machine_id} {table.n_rows} rows, classes {sorted(labels)}", flush=True)


def eval_smd(spec: dict) -> None:
    folder = ensure_inside(ROOT / "external" / "smd", ROOT / "external")
    expected = {
        ensure_inside(ROOT / smd_parts(spec, machine_id)["train"]["output"], ROOT / "external")
        for machine_id in smd_machine_ids(spec)
    }
    if not folder.is_dir():
        raise ProviderError("missing external/smd (run providers/fetch.py smd)")
    found = {path.resolve() for path in folder.glob("*.arff")}
    if found != expected:
        missing = sorted(str(path.relative_to(ROOT)) for path in expected - found)
        extra = sorted(str(path.relative_to(ROOT)) for path in found - expected)
        raise ProviderError(f"smd files mismatch, missing={missing}, extra={extra}")
    for machine_id in smd_machine_ids(spec):
        parts = smd_parts(spec, machine_id)
        path = ensure_inside(ROOT / parts["train"]["output"], ROOT / "external")
        table = load_arff(path)
        expected_rows = int(parts["train"]["rows"]) + int(parts["test"]["rows"])
        if table.n_rows != expected_rows or comment_int(table, "rows") != expected_rows:
            raise ProviderError(f"{path.name}: expected {expected_rows} rows, found {table.n_rows}")
        if table.n_features != int(spec["features"]):
            raise ProviderError(f"{path.name}: expected {spec['features']} features, got {table.n_features}")
        labels = set(table.labels)
        if -1 not in labels or 0 not in labels:
            raise ProviderError(f"{path.name}: classes are {sorted(labels)}, expected -1 and 0")
        print(f"eval smd: {path.name} {table.n_rows} rows", flush=True)


SMOKE = {
    "sesame": smoke_sesame,
    "munich": smoke_munich,
    "skab": smoke_skab,
    "rialto": smoke_rialto,
    "powersupply": smoke_powersupply,
    "gecco": smoke_gecco,
    "smd": smoke_smd,
}
EVAL = {
    "sesame": eval_sesame,
    "munich": eval_munich,
    "skab": eval_skab,
    "rialto": eval_rialto,
    "powersupply": eval_powersupply,
    "gecco": eval_gecco,
    "smd": eval_smd,
}


def run_ids(manifest: dict, ids: list[str], evaluators: dict) -> None:
    failures: list[str] = []
    for provider_id in ids:
        spec = provider_spec(manifest, provider_id)
        try:
            check = evaluators[provider_id]
        except KeyError:
            failures.append(f"{provider_id}: no check implemented")
            continue
        try:
            check(spec)
        except ProviderError as exc:
            failures.append(f"{provider_id}: {exc}")
    if failures:
        for line in failures:
            print(line, file=sys.stderr)
        raise SystemExit(1)


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        description="Smoke checks for the sdo-data providers."
    )
    parser.add_argument(
        "--eval",
        action="store_true",
        help="check the files in external/ that the eval binary sees",
    )
    parser.add_argument(
        "providers",
        nargs="*",
        help="provider id(s) to check (default: all)",
    )
    args = parser.parse_args(argv[1:])
    manifest = load_manifest()
    validate_manifest(manifest)
    ids = args.providers or provider_ids(manifest)
    unknown = [item for item in ids if item not in manifest["providers"]]
    if unknown:
        raise ProviderError(f"unknown provider {unknown[0]!r}")
    run_ids(manifest, ids, EVAL if args.eval else SMOKE)


if __name__ == "__main__":
    try:
        main(sys.argv)
    except ProviderError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
    except Exception as exc:  # pragma: no cover - unexpected errors get a clean message
        print(f"unexpected error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
