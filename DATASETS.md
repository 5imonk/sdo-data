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
| `external/psm.arff` | eBay RANSynCoders, CC BY 4.0. 25 features. Train then test. Empty train sensors dropped. The overlapping first test minute dropped. Train is class `0`, test label `1` becomes `-1`. Attribute `time` is seconds since the first kept minute. `--task outlier`. |
| `external/smap/A-1.arff` | NASA SMAP channel A-1 via the telemanom arrays, BSD-3-Clause. 25 features, train then test. Inclusive test windows become `-1`. No `time`: the wall clock is anonymized. `--task outlier`. |
| `external/msl/F-7.arff` | NASA MSL channel F-7, same provider. 55 features. `--task outlier`. |
| `external/calit2.arff` | UCI 156, CC BY 4.0. Half-hour `in_count` and `out_count`. A slot inside a `CalIt2.events` window is `-1`. Attribute `time` is seconds since the first slot. `--task outlier`. |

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
| PSM | `timestamp_(min)` on every train, test, and label row. Train is minutes `0…132480`. Test and `test_label` are `132480…220320`. Every step is one minute. The last train row and the first test row are the same minute and the same 25 features. Train has 2,697 rows with an empty sensor. | Drop the duplicate test row and the empty train rows. Attribute `time`, whole seconds since the first **kept** stamp (minutes times 60). Gaps from dropped rows stay. Comment `time_origin_minute` records the first kept minute. |
| SMAP / MSL | The authors removed the wall clock. Channel ids are anonymized. Row order is the stream. | No `time` column. Train then test, in file order. |
| CalIt2 | `date` plus `time` on every raw row. Two rows per half hour. 5,040 slots, every step 30 minutes. | Join the pair to one point. Attribute `time`, whole seconds since the first slot, so row 0 is `0`. Comment `time_origin` records that stamp. |

`t0` is per file. Valve runs sit one after another on the clock, and a shared origin would make the later files start at thousands of seconds. Each ARFF is its own stream.

Candidate clocks, checked on the source files:

| Candidate | Clock in the source | Intended ARFF clock |
| --- | --- | --- |
| Daphnet FoG | First column is milliseconds. On `S01R01` the step is 15 or 16 ms. Annotation `0` is outside the experiment. | One recording. Drop annotation `0`. Whole seconds would collapse about 64 rows onto one stamp, so this cut needs an explicit decision before it is built: keep milliseconds, or accept the collapse. |
| BATADAL Training Dataset 2 | `DATETIME` as `DD/MM/YY HH`. 4,177 hourly rows, `04/07/16 00` through `25/12/16 00`, no missing hour. | Attribute `time`, whole seconds since the first hour. |
| HAI 21.03 | `time` as `yyyy-MM-dd hh:mm:ss` at 1 Hz. | One test file. Attribute `time`, whole seconds since the first stamp. |
| Credit Card Fraud | `Time` is seconds since the first transaction. 284,807 rows, first `0`, last `172792`. The clock never goes backwards. 160,215 steps stay on the same second. | Attribute `time` is that second count, first row `0`. Ties stay. |
| AIOps KPI 2018 | Unix `timestamp` on a univariate series. | Only if a univariate stream is wanted. One series, not 29 files. |
| MetroPT-3 | `timestamp` about every 10 seconds. An unnamed index runs `0, 10, 20, …`. | Drop the index. A month or a prefix under a few hundred thousand rows. |
| CATSv2 | Timestamp at 1 Hz, 5 million rows. | One slice that includes injected segments. |
| TAO | GMT stamp on the NOAA source. TSB-AD-M stores 13 curated series. | One series, after the curated labels and the license are checked. |

A reconstructed clock in a collection is not the source clock. mTSBench often writes a synthetic stamp onto SMD and onto MSL/SMAP. Those series stay without `time` unless the original file has a per-row clock. An anonymized clock or a bare index stays out of `time`.

## Adding the next one

One provider in the manifest: source URL, license, checksum, task, row cap, id column. `smoke.py` proves the URL with a small probe under `cache/smoke/`. `fetch.py` writes the cut and runs `smoke.py --eval`. The README table moves in the same change. No new eval flag.

Prefer one stream that answers a question over a folder of every file the archive contains. A search should not grow by 26 files because a benchmark shipped 26.

## Candidates

Same test as above: numeric, one row one point, a label per row, small enough for a release run. Rows stay in stream order, or a key restores that order. Chronology is enough. A real per-row clock is written as `time`. An anonymized clock or a bare index stays out. Download is HTTPS and Python 3.11+ standard library. One file answers one question. CC BY-NC, a request form, and a Kaggle login are not a provider while no open HTTPS source exists.

### Cluster labels, same provider shape

- **Poker-Hand**. About one million points, ten discrete features, ten classes. ARI is possible, the geometry is weak. Optional, after Insects and Rialto.

**CoverType full** (581,012) is a second Sesame file, not a new source. A release run can take it. A wide search will be slow. Ship it only when a run actually needs the tail of the stream. It stays a cluster cut.

### Spatial streams without labels

Munich is the one spatial cut. **NYC TLC** is the next if the stream has to cover years: one month of Parquet, not the archive. Trip features only, class `0`. TLC is the simpler license. **Citi Bike** is the same role with the source's use notice attached. Do not add both in one step. **NYC Bike / NYC Taxi** have no outlier point labels, so they stay cluster candidates.

**GeoLife** and **Porto taxi** are trajectories of many objects. As one stream they are weaker than Munich or a TLC month, and only after an explicit decision to flatten them.

### Anomalies ready to cut

Numeric, chronological, a point label, an open license, and a size a search can hold. PSM, SMAP `A-1`, MSL `F-7`, and CalIt2 are cuts. Later cuts follow the same shape.

- **PSM**, **SMAP / MSL**, and **CalIt2** are built. See [Cuts available now](#cuts-available-now) and [Clocks](#clocks). Remaining SMAP/MSL channels only when a later run needs them. `P-2` appears twice in `labeled_anomalies.csv`; skip it.
- **SMD**, remaining machines. Three machines are already cuts. The other 25 have the same shape, MIT, and still no clock. Only when a further SMD run answers a question.
- **Daphnet FoG** ([UCI 245](https://archive.ics.uci.edu/dataset/245/daphnet+freezing+of+gait), CC BY 4.0). Millisecond clock, nine accelerations, annotation `2` becomes `-1`. One recording. Drop annotation `0`. `S01R01` has 151,987 rows, 92,802 after that drop. Freeze is a shape event; the raw sensors are still a distance stream. TSB-AD-M uses one series.
- **BATADAL** ([batadal.net](https://www.batadal.net/data.html), CC BY 4.0). `DATETIME` hourly, 43 SCADA features. Only Training Dataset 2 plus the published attack list. `ATT_FLAG` is `-999` on 3,958 rows and `1` on 219 rows, with no `0`. Those 219 flags sit inside the seven published attack windows; 273 further hours inside those windows stay `-999`. Treat `-999` as unlabeled. The attack list on the site is a PNG; a provider carries the window table. Inclusive windows: 13/09/2016 23–16/09/2016 00, 26/09/2016 11–27/09/2016 10, 09/10/2016 09–11/10/2016 20, 29/10/2016 19–02/11/2016 16, 26/11/2016 17–29/11/2016 04, 06/12/2016 07–10/12/2016 04, 14/12/2016 15–19/12/2016 04. Training Dataset 1 has no attacks. The test zip has no labels.
- **HAI 21.03** ([icsdataset/hai](https://github.com/icsdataset/hai), CC BY-SA 4.0). `time` as `yyyy-MM-dd hh:mm:ss`, 78 SCADA points, label `attack`. One test file, not all five. `test1` is 12 hours at 1 Hz, about 43,000 rows. Gzip is in the standard library. Record share-alike in the manifest; the cut stays gitignored. Later HAI versions (20.07, 22.04, 23.05) are the same family. One version is enough.
- **Credit Card Fraud** (ULB / Worldline). `Time` in seconds, `V1`…`V28`, `Amount`, `Class` `1` on 492 of 284,807 rows. Login-free HTTPS copies exist (`https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv` and [Zenodo 7395559](https://zenodo.org/records/7395559)). The Kaggle source is ODbL / DbCL: cache locally, do not commit. A search of 284,807 rows is slower than PSM.

After those first cuts, the next domain is Daphnet, HAI `test1`, or BATADAL (gait, ICS, water). Then Credit Card. Then a MetroPT-3 or CATSv2 slice. KPI or Dodgers only if a univariate stream is wanted. A TSB-AD-M series only when the original source is unusable.

Comparisons, still without a new eval flag, `--data-dir` and `--task outlier`: clocked cuts (SKAB, GECCO, PSM, CalIt2) against SMD / SMAP / MSL; the same cut once with `time` and once with `1…n`; short versus long (SKAB, SMAP/MSL, CalIt2, GECCO, PSM); point versus interval (PSM and Credit Card against GECCO, SKAB, SMAP); train-then-test (PSM, SMD, SMAP, MSL). ROC on `-1` stays the metric here. External tables often use VUS-PR (TSB-AD-M), mTSBench, TimeEval, or SKAB. PA-F1 is not the main number.

### Chronological, but a slice, a label reading, or access

- **MetroPT-3** ([UCI 791](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset), CC BY 4.0). `timestamp`, 15 sensors, 1,516,948 rows. Labels are four published failure windows, and those windows need a reading before they become `-1`. Drop the running index. One month or a prefix under a few hundred thousand rows.
- **CATSv2** ([Zenodo 8338435](https://zenodo.org/records/8338435), CC BY 4.0). 5 million rows at 1 Hz, 17 features, 200 injected segments. Simulated, with a clear ground truth. One slice.
- **Pump sensor** (Kaggle / IEEE DataPort). Minute `timestamp`, 52 sensors, about 220,000 rows. Labels are `NORMAL`, `RECOVERING`, and `BROKEN`, with missing values. `RECOVERING` is not a clean point label. Clear the login and the license before a provider.
- **TAO** (NOAA; 13 series in TSB-AD-M, 3 features, about 10,000 rows). The raw source has a GMT stamp. Check the curated labels and the license of one series before a cut. One series, not 13.
- **GECCO full** is already a cut. No second GECCO.

### Benchmark pools, not a folder of cuts

- **TSB-AD-M**. 200 multivariate series from 17 sources, last value `Label`. Sources: GHL, Daphnet, Exathlon, Genesis, OPP, SMD, SWaT, PSM, SMAP, MSL, CreditCard, GECCO, MITDB, SVDB, LTDB, CATSv2, TAO. Many files carry only an index; chronology is enough. Materialize one series when the original source is unusable. Not 200 cuts.
- **TSB-AD-U**. 870 univariate series. Magnitude only, unless a delay window belongs in the cut.
- **TSB-AD**. 1,070 cleaned series, the densest anomaly pool. Materialize the multivariate subset, not all 1,070 files.
- **StrAD / TSB-drift**. The same 17 sources plus 75 drift series from TSB-AD-M. Point labels fit `--task outlier`. The drift series are often classification only. The authors find static methods ahead; this is a comparison. One drift series, not 75 files.
- **mTSBench** ([Hugging Face](https://huggingface.co/datasets/PLAN-Lab/mTSBench), CC BY-NC). 344 series, often with `timestamp` and `is_anomaly`. Fetch the original sources. Do not take a rebuilt clock as `time`. Contained names include CIC-IDS-2017, CalIt2, CreditCard, Daphnet, Exathlon, GECCO, GHL, Genesis, GutenTAG, MITDB, MSL, Metro, OPPORTUNITY, Occupancy, PSM, SMAP, SMD, SVDB, SWAN-SF. A series-level label is not a per-row ROC.
- **TimeEval**. 24 collections, canonical CSV with an index and `is_anomaly`. The index is a timestamp or an integer. Do not take derived labels (Metro Traffic).

### Univariate streams with a clock or an index

Distance then sees magnitude only. A delay window would be part of the cut.

- **AIOps KPI 2018** ([NetManAIOps/KPI-Anomaly-Detection](https://github.com/NetManAIOps/KPI-Anomaly-Detection), MIT). `timestamp`, `value`, `label`. One KPI, not 29.
- **IOPS / WSD**. KPI-like, often univariate, license often unclear.
- **Dodgers** ([UCI 157](https://archive.ics.uci.edu/dataset/157/dodgers+loop+sensor)). Five-minute counts, events, 2,903 missing values (`-1`).
- **NAB, Yahoo S5**. Leave out.
- **UCR Anomaly Archive**. Mostly univariate, many artificial anomalies.
- **MGAB, TODS, KDD-TSAD, NormA, NeurIPS-TS, GutenTAG**. Synthetic or univariate. GutenTAG could later be a controlled stream; MDCgen in `synthetic/` already covers synthetic drift.
- **Power Demand, SensorScope, Space Shuttle / NASA Valve**. Univariate, or a label per trace (TEK file normal/abnormal) rather than a point label on a stream. NASA Valve TEK has 1,000 samples per file; concatenating files would still not turn a file label into a point label.

### Further multivariate names from surveys, TimeEval, and industry

Each name stays on the list even if a later reading drops it.

- **SWaT / WADI** (iTrust). Chronological, often 1 Hz, 51 or about 123 features, attack labels. Access is a form, redistribution is restricted. Only if someone asks. Unofficial Hugging Face or Drive mirrors are not a provider URL.
- **Exathlon**. Spark traces, up to 2,283 metrics, data license CC BY-NC-SA. One trace after a feature choice and a slice.
- **Genesis**. 16,220 rows, Unix time, CC BY-NC-SA, download through Kaggle.
- **GHL**. Synthetic, about 200,000 rows, 16–19 features, integer index. License: contact the authors.
- **OPPORTUNITY**. HAR, up to 133–248 features, CC BY 4.0. The anomaly label here is often derived from rare activity classes. Only if the original annotation is a point label.
- **MITDB / SVDB / LTDB**. ECG, 2–3 channels, ODC-By. Rare beat classes as `-1` only under the same rule as TimeEval, and only one recording.
- **CIC-IDS-2017, Kitsune, UNSW, ToN_IoT, CICIDS2018**. Flows, often millions of rows, leak features, duplicates. One day or a prefix, leak columns dropped.
- **APEX-IDS2026** ([Zenodo 22013914](https://doi.org/10.5281/zenodo.22013914), CC BY 4.0). 141.6 million flows, `flow_start`, 5-tier labels. One day or a prefix. `Attack_Verified` as `-1`, `Benign_Verified` as `0`. Drop uncertain tiers, leak features, and duplicate flows.
- **KDD-99**. 4.9 million rows, strong imbalance. At most a 10% slice, and not as an anomaly benchmark.
- **SWaT-related ICS**. WADI, BATADAL, HAI, and GECCO already cover water / ICS. Not all four at once.
- **DMDS**. A survey lists 725,402 rows, 32 features, ICS. Check download and license before a cut.
- **Engine Dataset**. Survey, 12 features, size unclear. Inventory until source and labels are fixed.
- **MBD / MMS** (TopoMAD). Server metrics with `date` / `TimeStamp` and `label`, plus topology. Topology is not a feature. Check license and row count. MMS here is not IEC-61850 MMS.
- **SWAN-SF**. Solar flares, multivariate windows per active region, CC0. Often window classification, not one long point stream. Only if one region is a chronological stream with a point label.
- **ESA Anomaly Dataset** ([Zenodo 15237121](https://zenodo.org/records/15237121)). Three missions, real timestamps, labels per channel, about 750 million points per mission. One short channel slice.
- **CESNET-TimeSeries26**. 5.46 billion rows, no labels, seasonality and drift. A subnet at daily resolution, or a few IP series. Class `0`. CC BY 4.0 allows a local cut. Not a baseline comparison.
- **StreamArena**. 26 streams, each thinned to one million, with drift labels taken from classification. One stream, shortened, as a long-running demo. Class `0`.
- **CAP**. 921 million medical samples. Too large.
- **Metro Interstate Traffic**. Clock yes, UCI has no anomaly labels. Do not take TimeEval labels.
- **Occupancy UCI**. Timestamps and an occupancy class. TimeEval turns that into anomalies. This repo already has `real/occupancy.arff` as occupancy. No second outlier cut without its own label decision.
- **NAB-realAWSCloudwatch / realAdExchange**. Univariate or few channels, NAB family, leave out with NAB.
- **Ionosphere**. 351 rows, below a practical stream length, closer to classification.
- **SKAB v1.0** (announced 300+ files). Only when the files exist; then still a handful of runs, not 300.

### Long streams, only as a slice

**CESNET-TimeSeries26**, **StreamArena**, and **KDD-99** stay in the lists above. A slice is a demo or a prefix, not a folder of every series the archive contains.

## Leave out

NAB, Yahoo, and KDD-99-as-anomaly. NAB and Yahoo have timestamps and stay univariate. NAB-realAWSCloudwatch and realAdExchange leave with NAB. SWaT and WADI have a clock and labels, and access is a form; only if someone asks. Hyperplane and RandomRBF can be generated; the MDCgen families in `synthetic/` already cover that ground. `anomaly-free` from SKAB has no point label. **Metro Interstate Traffic** has a clock and no anomaly labels on UCI; do not take TimeEval labels in their place. `real/occupancy.arff` uses occupancy as the class and does not keep the original clock; Occupancy stays out as an outlier cut while the class is occupancy. CIC-IDS, Kitsune, and KDD-99 are flow tables, often huge, with leak features. The mTSBench bundle stays out because of CC BY-NC. A file-level label (NASA Valve TEK) is not a point label. Do not add a provider that only downloads an archive into the repo.
