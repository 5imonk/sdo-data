# AGENTS.md — Notes for agents and contributors

This repo only provides ARFF data for `sdostream-clust-eval`. It is not the eval binary, the dashboard, or the library. The local folder is `data`, next to the `sdo` and `sdo-eval` checkouts. The GitHub remote is [`5imonk/sdo-data`](https://github.com/5imonk/sdo-data).

Do not modify `sdo-eval` from this workspace. Once a cut exists under `external/`, the eval binary sees it through `--data-dir` pointed at this tree. Listing `external/` in the dashboard is a change in `sdo-eval`, not here.

README, this file, and `DATASETS.md` stay English.

## What is committed

`synthetic/`, `real/`, and `example/` are the streams that ship in git.

`external/` and `cache/` are gitignored. Never commit raw downloads, Zenodo payloads, SKAB CSVs, or derived ARFF files. Licenses (ODbL, GPL-3.0, CC BY) and the size of the cuts both say the same thing: build them locally or in Actions, do not add them to the tree.

Do not commit secrets. Do not force-push `main`. Commit only when explicitly asked.

## Providers

`providers/manifest.toml` is the list of cuts: id, URL, license, checksum, task (`cluster` or `outlier`), row cap, and which column is an id.

```bash
python3 providers/smoke.py
python3 providers/fetch.py
python3 providers/fetch.py sesame
python3 providers/smoke.py --eval
```

`smoke.py` must exit 0 for `sesame`, `munich`, `skab`, `rialto`, `powersupply`, `gecco`, `smd`, `psm`, `telemanom`, and `calit2`. It writes only under `cache/smoke/`. `fetch.py` writes the eval cuts and then runs `smoke.py --eval` for the provider it just built.

Python 3.11+ standard library only. Do not add a dependency. `ubuntu-latest` has to run these commands with `python3` and nothing else.

The reader in `smoke.py` follows `sdo-eval` `src/arff.rs`: `@data`, comma-separated numbers, last column class, one feature column at least, same width on every row, at least 100 rows. An attribute named `time` or `timestamp` is the clock, not a feature. Class rounding matches Rust `f64::round`.

## Time

When a source has a per-row clock, keep it. `sdostream` and `sdostream-clust` take timestamps as their own `f64` slice next to the points. Write that clock as attribute `time` (the name `timestamp` is the other one `load_initial_arff` already recognizes): whole seconds since the first stamp of **that file**, so the first row is `0`. Leave gaps as they are. Do not drop the column, and do not rename it into an ordinary feature.

A running id is not a clock. A stamp that is not the stream order stays out of `time`; a derived hour or day can still be a feature. Record the decision in the manifest and in [DATASETS.md](DATASETS.md#clocks). SKAB, GECCO, PSM, and CalIt2 already have `time`. Sesame, Rialto, Powersupply, SMD, SMAP, and MSL have no clock. Munich keeps the hour and leaves `starttime` out. GECCO drops the running id and NA rows, then writes seconds from the first kept stamp. PSM drops empty train sensors and the overlapping first test minute, then writes seconds from the first kept stamp. CalIt2 joins two raw rows to one slot, then writes seconds from the first slot. SMAP and MSL keep row order and leave the anonymized clock out.

`sdo-eval` takes `time`/`timestamp` out of the matrix and passes the values to `learn`. Files without that column stay `1…n`. `T` and `target-sampling-rate` use the unit of that clock (seconds for SKAB and GECCO).

## GitHub Actions

[`.github/workflows/provider.yml`](.github/workflows/provider.yml) is the check for this repo: `python3 providers/smoke.py` on push and pull request. It does not upload raw data.

`workflow_dispatch` with **Fetch external cuts** runs `providers/fetch.py` and uploads `external/` as an artifact. That is how a runner produces the cuts without committing them.

The eval workflow in `sdo-eval` checks this repo out as `data` and passes `--data-dir`. Cuts under `synthetic/`, `real/`, and `example/` are already there. A scenario that names `external/…` needs `python3 providers/fetch.py` (or one provider id) after that checkout and before `cargo run`. Do not satisfy that by committing the ARFF.

Pass the provider id as one quoted argument. Do not interpolate an Actions input into a shell command unquoted.

## Adding a cut

Read [DATASETS.md](DATASETS.md) first. A new source is a new provider, or a new file on an existing one, only when it is numeric, one row is one point, the label is per row, and a release run can hold the matrix.

Then, in this repo only:

1. Manifest entry: URL, license, checksum, task, row cap, id column if the source has one. Record why an id column is dropped. If the source has a per-row clock, add `time` as above and say so in the manifest.
2. A smoke check that reaches the source and writes `cache/smoke/`, plus an `--eval` check for the file the app will see.
3. `fetch.py` builds that cut and calls `smoke.py --eval` for the provider.
4. Update the README table in the same session.

Leave the raw file and the ARFF gitignored. Do not add a download button or a new flag in `sdo-eval` as part of the data change.
