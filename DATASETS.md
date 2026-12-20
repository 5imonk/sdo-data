# Datasets

How this repo chooses a cut, what is already built, and which sources are waiting. The eval binary is unchanged by a new file here: it reads whatever numeric ARFF `--data-dir` points at.

## What a cut has to be

`sdostream-clust-eval` loads the whole stream as `Vec<f64>`. The feature matrix alone is `8 · n · d` bytes. About **one million rows** is one release run. A search wants **under a few hundred thousand**. A provider cannot stream a billion rows "on demand". The algorithm needs the matrix locally.

The file is numeric ARFF. The last column is the class. A column named `time` or `timestamp` is the clock: `sdo-eval` takes it out of the matrix and passes the values to `learn`. Files without that column stay `1…n`. Remaining features are min-max scaled to `[0, 1]`. `T` and `target-sampling-rate` use the unit of that clock (seconds for SKAB and GECCO). See [Clocks](#clocks).

Class `-1` is the outlier label. Outlier ROC uses it. ARI, NMI, and purity ignore it. A stream with no ground truth must use class `0`. Labeling every row `-1` would empty ARI and silhouette.

Two files are worth it when both readings are real: one with cluster ids for ARI, and the same geometry with attacks as `-1` for `--task outlier`. Do not invent the second file when the only labels are a class id.

Drop, before the file is written:

- A running id. After min-max it is a time axis in the feature space. Check the first rows, write the decision into `providers/manifest.toml`, and abort if a kept row does not match.
- Features that are almost only present on attacks. They make a distance method look strong.
- A raw timestamp string. When the stamp is a real per-row clock, write seconds since the first row of that file as attribute `time` (the first value is `0`). A clock that is not the stream order stays out; a derived hour or day can still be a feature.

Identical coordinates (repeated GPS fixes, duplicate flows) are a reason to pass the eval noise dimension `e`. That flag stays in the eval run. The provider does not add a noise column.

Anything derived stays out of git: `external/` and `cache/` are gitignored. CC BY 4.0 would allow a public slice; this repo still does not commit it. ODbL and CC BY-NC must not be committed. A local cache of those is fine.

## Cuts available now

Built by `python3 providers/fetch.py`. Details and commands: [README.md](README.md).

| Cut | Why it is here |
| --- | --- |
| `external/covertype.arff` | Sesame / Zenodo 8210331. Real cluster labels, row order is the stream. 581,012 points and many binary features; the cut is the first 80,000 so a search stays short. A full-file run can be a later cut of the same source. |
| `external/insects.arff` | Same record. Concept drift (abrupt, gradual, incremental). The useful partner to the MDCgen families in `synthetic/`. First 80,000 rows. |
| `external/sensor.arff` | Same record. Classic cluster labels. The full stream is on the order of two million rows; the cut is the first 80,000. |
| `external/munich_mvgrad_2023-06.arff` | Zenodo 16947276, ODbL. One mode (MVG Rad) and one month, the published June 2023 sample, 95,513 rows. Features are start latitude, start longitude, and local hour. Class `0`. Score it with temporal silhouette and the scatter, not ARI. |
| `external/skab/*.arff` | waico/SKAB. Short multivariate sensor runs with a point anomaly label. Anomaly `1` is class `-1`. Attribute `time` is seconds since the first `datetime` of that file. `--task outlier`. One folder, so the eval list can offer the files as one glob. |
| `external/rialto.arff` | Losing drift dump. 82,250 points, 27 features, ten classes, real concept drift. No id, no clock. The GitHub repo has no SPDX license. |
| `external/powersupply.arff` | MOA / Zhu via Harvard Dataverse, CC0. 29,928 points, 2 features, 24 hour classes. |
| `external/gecco2018.arff` | Zenodo 3884398, CC BY 4.0. Water-quality sensors. Running id dropped. NA rows dropped. Attribute `time` is seconds since the first kept stamp. `EVENT` `TRUE` is class `-1`. `--task outlier`. |
| `external/smd/*.arff` | OmniAnomaly Server Machine Dataset, MIT. Three machines, one per group. 38 features. Train is class `0`, test labels `1` become `-1`. `--task outlier`. Not all 28 machines. |

Same Zenodo record, not shipped: `KDD99_F.txt`, `Dim-*.txt`, `EDS*.txt`. KDD-99 is large, badly imbalanced, and a poor anomaly benchmark.

## Clocks

`sdostream` and `sdostream-clust` take timestamps as their own `f64` slice, next to the points. This repo puts that slice in the ARFF as `time`. `sdo-eval` `load_arff` takes an attribute named `time` or `timestamp` out of the matrix and passes the values to `learn`. Files without that column stay `1…n`. `T` and `target-sampling-rate` use the unit of that clock (seconds for SKAB and GECCO). `load_initial_arff` uses the first value of that column as `t0`.

| Cut | Clock in the source | In the ARFF |
| --- | --- | --- |
| Sesame (`covertype`, `insects`, `sensor`) | No clock. Column 0 is the running row index `0, 1, 2, …`. | Index dropped after it is checked. Row order is the stream. |
| Munich | `starttime` and `endtime`, Unix seconds. Rows are grouped by vehicle, so the stamp jumps and is not one stream clock. | Hour of `starttime` in `Europe/Berlin` as feature `hour` (`0`–`23`). The stamps themselves are absent. |
| SKAB | `datetime` on every row, `YYYY-MM-DD HH:MM:SS`. Each file is its own run of about 15–20 minutes. The step is usually one second. Every file also has gaps (often 2 seconds, sometimes tens or a few minutes). | Attribute `time`, whole seconds since the first stamp of **that file**, so row 0 is `0`. Gaps stay. `changepoint` stays dropped. Comment `time_origin` records the first stamp. |
| Rialto | No clock. Space-separated features and a separate labels file. | No `time` column. Row order is the stream. |
| Powersupply | No clock. Class `0`–`23` is the hour label, not a timestamp. | No `time` column. |
| GECCO 2018 | `Time` on every row, `YYYY-MM-DD HH:MM:SS`. The usual step is one minute. Column 0 is a running id `1…n`. Some rows have `NA` sensors. One DST fallback on 2016-10-30 makes the naive clock go backwards. | Id dropped. NA rows dropped. Attribute `time`, whole seconds since the first **kept** stamp, so the first kept row is `0`. Gaps stay, including the DST step. Comment `time_origin` records that stamp. |
| SMD | No timestamps. Train then test, in file order. | No `time` column. Train rows are class `0`; test uses `test_label`. |

`t0` is per file. Valve runs sit one after another on the clock, and a shared origin would make the later files start at thousands of seconds. Each ARFF is its own stream.

## Adding the next one

One provider in the manifest: source URL, license, checksum, task, row cap, id column. `smoke.py` proves the URL with a small probe under `cache/smoke/`. `fetch.py` writes the cut and runs `smoke.py --eval`. The README table moves in the same change. No new eval flag.

Prefer one stream that answers a question over a folder of every file the archive contains. A search should not grow by 26 files because a benchmark shipped 26.

## Candidates

Same test as above: numeric, one row one point, a label per row, small enough for a release run.

### Cluster labels, same provider shape

- **Poker-Hand**. About one million points, ten discrete features, ten classes. ARI is possible, the geometry is weak. Optional, after Insects and Rialto.

**CoverType full** (581,012) is a second Sesame file, not a new source. A release run can take it. A wide search will be slow. Ship it only when a run actually needs the tail of the stream.

### Spatial streams without labels

Munich is the one spatial cut. **NYC TLC** is the next if the stream has to cover years: one month of Parquet, not the archive. Trip features only, class `0`. TLC is the simpler license. **Citi Bike** is the same role with the source's use notice attached. Do not add both in one step.

**GeoLife** and **Porto taxi** are trajectories of many objects. As one stream they are weaker than Munich or a TLC month, and only after an explicit decision to flatten them.

### Anomalies, multivariate, point labels

- **SMD**, remaining machines. Three machines are already cuts. The other 25 have the same shape.
- **SMAP / MSL** (NASA telemetry). Same shape, widely used, middling size.

**APEX-IDS2026** is the interesting new attack stream, with two traps. 141 million flows do not fit: one day or a prefix. Drop features that show up almost only on attacks, and duplicate flows. For ROC, attacks are `-1` and normal flows are `0`. A second file with the attack type as the class only if those leaking features are already gone. CC BY 4.0.

**StrAD / TSB-drift**. 17 multivariate anomaly sets plus 75 drift series. Point labels fit `--task outlier`. The drift series are often classification only. The authors find static methods ahead; this is a comparison, not a showcase. Most files are small enough to ship whole. Univariate series are only a magnitude here. A shape anomaly needs a delay window (the last `w` values as features). That window is part of the cut, not of the algorithm.

**TSB-AD**. 1,070 cleaned series, the densest anomaly pool. Missing timestamps do not matter here. Most series are univariate, so the same limit as StrAD applies. Materialize the **multivariate subset**, not all 1,070 files.

**mTSBench**. 344 multivariate series with a timestamp. Close to what a distance in feature space can see. License **CC BY-NC**: local cache only, say so in the manifest, nothing in the public tree. Check point labels. A series-level label is not a per-row ROC.

### Long streams, only as a slice

**CESNET-TimeSeries26**. 5.46 billion rows, no labels, seasonality and drift. The slice that makes sense is a subnet at daily resolution, or a few IP series as a multivariate stream (time × about 12 counters). Clustering and outliers then have no ground truth. CC BY 4.0 allows a local cut. Not a baseline comparison.

**StreamArena**. 26 streams, each thinned to one million, with drift labels taken from classification. ARI against those classes is not the geometry this evaluation describes. Weather, water level, and load are more useful than Wikipedia or prices. One stream, shortened, as a long-running demo. Not 26 files in a search.

**KDD-99**. 4.9 million rows, strong imbalance. ARI is easy to misread. If it is ever cut, use a 10% slice, and do not treat it as an anomaly benchmark.

## Leave out

NAB, Yahoo, and KDD-99-as-anomaly. SWaT and WADI only if someone asks. Hyperplane and RandomRBF can be generated; the MDCgen families in `synthetic/` already cover that ground. `anomaly-free` from SKAB has no point label. Do not add a provider that only downloads an archive into the repo.
