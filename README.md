# sdo-data

ARFF streams for [sdostream-clust-eval](https://github.com/5imonk/sdo). The folder on disk stays `data` next to the `sdo` checkout. The GitHub remote name is `sdo-data`.

`--data-dir` points at this tree. A run reads numeric ARFF only: the last column is the class, then each feature is min-max scaled to `[0, 1]`. Time is the row number.

## Layout

| Path | In git | What it is |
| --- | --- | --- |
| `synthetic/`, `real/`, `example/` | yes | TU Wien streams shipped with the repo |
| `external/` | no | Cuts built by `providers/fetch.py` |
| `cache/` | no | Raw downloads and smoke probes |

Do not commit raw downloads or derived ARFF files. `external/` and `cache/` are gitignored.

## Providers

Python 3.11+ and the standard library. No packages to install, so a GitHub Actions `ubuntu-latest` runner can call the same commands.

```bash
python3 providers/smoke.py
python3 providers/fetch.py
python3 providers/fetch.py sesame
```

`smoke.py` checks that each source is reachable and writes a small probe under `cache/smoke/`. Exit code 0 means `sesame`, `munich`, and `skab` all passed. Probes are not written to `external/`.

`fetch.py` downloads the source, checks it against `providers/manifest.toml`, writes the eval cuts, and then runs `python3 providers/smoke.py --eval` for that provider.

### Cuts

| File | Rows | Task | Source | License |
| --- | --- | --- | --- | --- |
| `external/covertype.arff` | first 80,000 | cluster | `CoverType.txt`, [Zenodo 8210331](https://zenodo.org/records/8210331) | CC BY 4.0 |
| `external/insects.arff` | first 80,000 | cluster | `INSECTS.txt`, same record | CC BY 4.0 |
| `external/sensor.arff` | first 80,000 | cluster | `Sensor.txt`, same record | CC BY 4.0 |
| `external/munich_mvgrad_2023-06.arff` | 95,513 (full sample) | cluster, no ground truth | `sample_trips_mvgrad_june2023.csv`, [Zenodo 16947276](https://zenodo.org/records/16947276) | ODbL 1.0 |
| `external/skab/*.arff` | 34 files, each run in full | outlier | [waico/SKAB](https://github.com/waico/SKAB) `data/` at `b2c0d46` | GPL-3.0-only |

The Sesame files are whitespace-separated `[id features class]`. Column 0 is a running row index. It is dropped after that is checked; keeping it would become a time axis after min-max. `KDD99_F.txt`, `Dim-*.txt`, and `EDS*.txt` from the same record are not cuts.

Munich keeps `startlat`, `startlon`, and the hour of `starttime` in `Europe/Berlin`. The class is `0` on every row (a placeholder, not a label). Latitude stays in 47.9–48.4 and longitude in 11.15–11.9.

SKAB keeps the sensor columns and adds `time`: whole seconds since the first `datetime` of that file, starting at `0`. Gaps in the source clock stay. `changepoint` is dropped. Anomaly `1` becomes class `-1`, otherwise `0`. `data/anomaly-free/` has no anomaly column and is skipped. Use `--task outlier`. The eval binary still feeds row numbers into `learn`; `time` is there for a reader that keeps it out of the feature matrix. See [DATASETS.md](DATASETS.md#clocks).

Why these five, and what a later cut has to satisfy, is in [DATASETS.md](DATASETS.md).

## GitHub Actions

[`.github/workflows/provider.yml`](.github/workflows/provider.yml) runs `python3 providers/smoke.py` on every push and pull request. Building `external/` is a `workflow_dispatch` with **Fetch external cuts** enabled. The artifact is the ARFF cuts, not the raw cache.

An eval workflow that checks this repo out as `data` and needs one of the cuts runs fetch after checkout and before the binary:

```yaml
- uses: actions/checkout@v4
  with:
    repository: 5imonk/sdo-data
    path: data
- name: Build external ARFF cuts
  working-directory: data
  run: python3 providers/fetch.py
- name: Evaluate
  working-directory: sdo-eval
  run: cargo run --release -- --data-dir "$GITHUB_WORKSPACE/data" --file external/insects.arff
```

Committed streams under `synthetic/`, `real/`, and `example/` need no fetch step.
