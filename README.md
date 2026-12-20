# sdo-data

ARFF streams for [sdostream-clust-eval](https://github.com/5imonk/sdo). The folder on disk stays `data` next to the `sdo` checkout. The GitHub remote name is `sdo-data`.

`--data-dir` points at this tree. A run reads numeric ARFF only: the last column is the class. A column named `time` or `timestamp` is the clock passed to `learn`; it is not a feature. Without that column, time is `1…n`. Remaining features are min-max scaled to `[0, 1]`. `T` and `target-sampling-rate` use the unit of that clock (seconds for SKAB and GECCO).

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

`smoke.py` checks that each source is reachable and writes a small probe under `cache/smoke/`. Exit code 0 means `sesame`, `munich`, `skab`, `rialto`, `powersupply`, `gecco`, `smd`, `psm`, `telemanom`, and `calit2` all passed. Probes are not written to `external/`.

`fetch.py` downloads the source, checks it against `providers/manifest.toml`, writes the eval cuts, and then runs `python3 providers/smoke.py --eval` for that provider.

### Cuts

| File | Rows | Task | Source | License |
| --- | --- | --- | --- | --- |
| `external/covertype.arff` | first 80,000 | cluster | `CoverType.txt`, [Zenodo 8210331](https://zenodo.org/records/8210331) | CC BY 4.0 |
| `external/insects.arff` | first 80,000 | cluster | `INSECTS.txt`, same record | CC BY 4.0 |
| `external/sensor.arff` | first 80,000 | cluster | `Sensor.txt`, same record | CC BY 4.0 |
| `external/munich_mvgrad_2023-06.arff` | 95,513 (full sample) | cluster, no ground truth | `sample_trips_mvgrad_june2023.csv`, [Zenodo 16947276](https://zenodo.org/records/16947276) | ODbL 1.0 |
| `external/skab/*.arff` | 34 files, each run in full | outlier | [waico/SKAB](https://github.com/waico/SKAB) `data/` at `b2c0d46` | GPL-3.0-only |
| `external/rialto.arff` | 82,250 | cluster | `rialto.data` + `rialto.labels`, [vlosing/driftDatasets](https://github.com/vlosing/driftDatasets) at `01d08de` | unspecified (Losing et al. 2016) |
| `external/powersupply.arff` | 29,928 | cluster | `powersupply.arff`, [Harvard Dataverse](https://doi.org/10.7910/DVN/ELFPEM) | CC0 1.0 |
| `external/gecco2018.arff` | 138,521 after dropping NA rows | outlier | `1_gecco2018_water_quality.csv`, [Zenodo 3884398](https://zenodo.org/records/3884398) | CC BY 4.0 |
| `external/smd/machine_{1,2,3}_1.arff` | 3 machines, train then test | outlier | [OmniAnomaly](https://github.com/NetManAIOps/OmniAnomaly) `ServerMachineDataset/` at `7fb0e0a` | MIT |
| `external/psm.arff` | 217,624 after dropping empty train rows and the overlap | outlier | [RANSynCoders](https://github.com/eBay/RANSynCoders) `data/` at `948e61e` | CC BY 4.0 |
| `external/smap/A-1.arff` | 11,520 (train then test) | outlier | telemanom SMAP `A-1`, labels from [khundman/telemanom](https://github.com/khundman/telemanom) at `2e6c5b6` | BSD-3-Clause |
| `external/msl/F-7.arff` | 7,565 (train then test) | outlier | telemanom MSL `F-7`, same labels | BSD-3-Clause |
| `external/calit2.arff` | 5,040 half-hour slots | outlier | `CalIt2.data` + `CalIt2.events`, [UCI 156](https://archive.ics.uci.edu/dataset/156/calit2+building+people+counts) | CC BY 4.0 |

The Sesame files are whitespace-separated `[id features class]`. Column 0 is a running row index. It is dropped after that is checked; keeping it would become a time axis after min-max. `KDD99_F.txt`, `Dim-*.txt`, and `EDS*.txt` from the same record are not cuts.

Munich keeps `startlat`, `startlon`, and the hour of `starttime` in `Europe/Berlin`. The class is `0` on every row (a placeholder, not a label). Latitude stays in 47.9–48.4 and longitude in 11.15–11.9.

SKAB keeps the sensor columns and adds `time`: whole seconds since the first `datetime` of that file, starting at `0`. Gaps in the source clock stay. `changepoint` is dropped. Anomaly `1` becomes class `-1`, otherwise `0`. `data/anomaly-free/` has no anomaly column and is skipped. Use `--task outlier`. `sdo-eval` takes `time` out of the matrix and passes the seconds to `learn`. See [DATASETS.md](DATASETS.md#clocks).

Rialto is space-separated, 27 features, classes `0`–`9`. There is no id column and no clock. The GitHub dump has no SPDX license; the manifest cites Losing, Hammer, Wersing 2016.

Powersupply has two features and class `0`–`23`. The Harvard file starts at `@data`. Fetch rewrites a normal ARFF with 29,928 rows.

GECCO drops column 0 (a running id `1…n`) and every row with a missing sensor. The nine sensors stay. `Time` becomes attribute `time`: whole seconds since the first kept row, gaps included. `EVENT` `TRUE` is class `-1`, otherwise `0`. Use `--task outlier`.

SMD keeps one machine from each of the three groups: `machine-1-1`, `machine-2-1`, `machine-3-1`. Each cut writes the train half with class `0`, then the test half with `test_label` (`1` becomes `-1`). There are 38 features and no timestamps. `interpretation_label` is unused. The other 25 machines are not cuts. Use `--task outlier`.

PSM writes train then test. Train rows with an empty sensor are dropped. The last train minute and the first test minute are the same row; that test row is dropped. Train is class `0`. Test label `1` becomes `-1`. `timestamp_(min)` becomes attribute `time`: whole seconds since the first kept minute. Use `--task outlier`.

Telemanom keeps one SMAP channel (`A-1`) and one MSL channel (`F-7`). Each cut writes train with class `0`, then test. Inclusive anomaly windows from `labeled_anomalies.csv` become `-1`. SMAP has 25 features, MSL 55. The wall clock is anonymized, so there is no `time` column. The original S3 zip returns 403; fetch reads the original `.npy` arrays from the Hugging Face mirror `appleparan/telemanom` at `2d22e10`. Values are already in `[-1, 1]`; `sdo-eval` still min-maxes. Use `--task outlier`.

CalIt2 joins the two raw rows of each half hour into `in_count` and `out_count`. A slot inside a window from `CalIt2.events` is class `-1`. `date` and `time` become attribute `time`: whole seconds since the first slot. Use `--task outlier`.

Why these cuts, and what a later cut has to satisfy, is in [DATASETS.md](DATASETS.md).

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
