# Zigong MEDS Extraction ETL

<!-- Placeholders until available: the PyPI badges resolve once Zigong-MEDS is published; replace
CODECOV_TOKEN_PLACEHOLDER with the repo's Codecov badge token and zenodo.XXXXXXX with its Zenodo DOI. -->

[![PyPI - Version](https://img.shields.io/pypi/v/Zigong-MEDS)](https://pypi.org/project/Zigong-MEDS/)
[![codecov](https://codecov.io/gh/rvandewater/ZIGONG_MEDS/graph/badge.svg?token=CODECOV_TOKEN_PLACEHOLDER)](https://codecov.io/gh/rvandewater/ZIGONG_MEDS)
[![tests](https://github.com/rvandewater/ZIGONG_MEDS/actions/workflows/synthetic-etl.yaml/badge.svg)](https://github.com/rvandewater/ZIGONG_MEDS/actions/workflows/synthetic-etl.yaml)
[![code-quality](https://github.com/rvandewater/ZIGONG_MEDS/actions/workflows/code-quality-main.yaml/badge.svg)](https://github.com/rvandewater/ZIGONG_MEDS/actions/workflows/code-quality-main.yaml)
![python](https://img.shields.io/badge/python-%3E%3D3.11.4%2C%20%3C3.14-blue?logo=python&logoColor=white)
![Static Badge](https://img.shields.io/badge/MEDS-0.4.1-blue)
[![license](https://img.shields.io/badge/License-MIT-green.svg?labelColor=gray)](https://github.com/rvandewater/ZIGONG_MEDS#license)
[![PRs](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/rvandewater/ZIGONG_MEDS/pulls)
[![contributors](https://img.shields.io/github/contributors/rvandewater/ZIGONG_MEDS.svg)](https://github.com/rvandewater/ZIGONG_MEDS/graphs/contributors)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.23676569.svg)](https://doi.org/10.5281/zenodo.23676569)

This pipeline extracts the
[Zigong Fourth People's Hospital ICU infection database v1.1](https://physionet.org/content/icu-infection-zigong-fourth/1.1/)
from PhysioNet into the [MEDS format](https://medical-event-data-standard.github.io/). The release holds
2,790 ICU patients with infection, one hospital admission each, from Zigong Fourth People's Hospital in
Sichuan, China. It was built from the
[ETL_MEDS_Template](https://github.com/Medical-Event-Data-Standard/ETL_MEDS_Template) and uses the
config-only layout introduced by [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) 0.7.

## Usage

Zigong is a credentialed dataset. You need a PhysioNet account that has signed the project's data use
agreement.

```bash
pip install git+https://github.com/rvandewater/ZIGONG_MEDS.git
export DATASET_DOWNLOAD_USERNAME=$PHYSIONET_USERNAME
export DATASET_DOWNLOAD_PASSWORD=$PHYSIONET_PASSWORD
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR
```

When you run this, the program will:

1. Download the release (seven `dt*.csv` tables, about 840 MB) from PhysioNet into
    `$MEDS_OUTPUT_DIR/.meds_extract_run/raw_input`. Pass `download_dest_dir=$RAW_INPUT_DIR` to keep the raw
    data somewhere durable and reuse it across runs.
2. Build the MEDS cohort from those files and write it to `$MEDS_OUTPUT_DIR` (`data/` and `metadata/`).
    All transformations and joins are declared in
    [`src/Zigong_MEDS/event_configs.yaml`](src/Zigong_MEDS/event_configs.yaml).
3. Link unit siblings (suMEDS's `sumeds_link_unit_siblings` stage) and write every `unit` as UCUM (suMEDS's
    `sumeds_normalize_units` stage; see [Units](#units)), then add vocabulary codes and same-dataset parents to
    `metadata/codes.parquet`, in place, with
    [suMEDS](https://github.com/rvandewater/SumMEDS) (installed with this package), as the spec's last
    stage, `sumeds_enrich`. If it cannot (no internet, say), the ETL still succeeds, unenriched, and
    `suMEDS-enrich $MEDS_OUTPUT_DIR` finishes it later (see
    [Enriching code metadata with suMEDS](#enriching-code-metadata-with-sumeds)).

For the plain ETL without the suMEDS enrichment, add `skip_stages=[sumeds_enrich]`.

If you already have the PhysioNet release on disk, skip the download and point `input_dir` at the
directory that contains `dtBaseline.csv`, `dtDrugs.csv`, `dtICD.csv`, `dtLab.csv`, `dtNursingChart.csv`,
`dtOutCome.csv` and `dtTransfer.csv`:

```bash
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR \
	do_download=false input_dir=/path/to/icu-infection-zigong-fourth-1.1
```

To parallelize the stages, pass a runner file:

```bash
printf 'parallelize:\n  n_workers: 8\n  launcher: joblib\n' >runner.yaml
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR stage_runner_fp=runner.yaml
```

Run `meds-extract-run --help` and `suMEDS-enrich --help` for every option.

Intermediate stage outputs are deleted after a successful run, by default: the spec sets
MEDS-Extract's `etl.cleanup_intermediates: true`, so a finished `$MEDS_OUTPUT_DIR` holds only `data/`,
`metadata/`, `.logs/` and `.meds_extract_run/`. A failed run keeps them, so the same command resumes
where it stopped, and the same command on a finished output still does nothing. To keep them (to look
at a stage's output; `$MEDS_OUTPUT_DIR/.logs/pipeline.log` keeps the stage logs either way), add
`"overrides=['cleanup_intermediates=false']"`. Cleanup never deletes raw data: a download into the
default `$MEDS_OUTPUT_DIR/.meds_extract_run/raw_input` stays, and `download_dest_dir=` elsewhere lets other
output directories reuse it.

## How this ETL is defined

The package contains no Python. The whole ETL is one MESSY (MEDS-Extract Specification Syntax YAML)
file, [`src/Zigong_MEDS/event_configs.yaml`](src/Zigong_MEDS/event_configs.yaml). It declares:

- **`sources:`**: where the raw data lives (the PhysioNet release).
- **`etl:`**: the dataset name and sharding options, what `metadata/dataset.json` says about the
    dataset, and the suMEDS enrichment stage that runs after the ETL.
- **One block per raw table**: how each row becomes one or more MEDS events.

`pyproject.toml` registers the file with MEDS-Extract's `MEDS_extract.pipelines` entry-point group under
the name `Zigong`. That registration is what makes `spec=Zigong` work. A second entry point registers
[`src/Zigong_MEDS/sumeds_rules.yaml`](src/Zigong_MEDS/sumeds_rules.yaml) with suMEDS under the same name,
which is how the spec's enrichment stage finds them. No pre-MEDS step is needed: tables without
`PATIENT_ID` (`dtLab`, `dtNursingChart`) are joined to `dtBaseline` on `INP_NO` inside the config.

`metadata/dataset.json` gives the release's `license` and PhysioNet page (`description_uri`), and lists
`hadm_id`, the inpatient number (`INP_NO`), under `raw_source_id_columns`. MEDS-Extract lists
every other extension column under `other_extension_columns`.

**`hadm_id` is the stay only because v1.1 has one stay per patient.** The release does not document
`INP_NO` as an admission id: PhysioNet calls both `INP_NO` and `PATIENT_ID` "unique patient keys", both
randomly reassigned, and `dtBaseline` has one row per patient. In v1.1 each patient has exactly one
admission, so `INP_NO` and `PATIENT_ID` match one to one and `INP_NO` identifies that patient's single
hospital stay; here `hadm_id` therefore groups the same events as `subject_id`. It carries the name the
MIMIC-IV ETL and the other MEDS ETLs give the hospital stay
([alignEHR#55](https://github.com/rvandewater/alignEHR/issues/55)). A hospital inpatient number can be a
per-patient number reused across readmissions, so if a later release adds readmissions, check whether
`INP_NO` still identifies one stay before relying on `hadm_id`.

**Times.** Every source time is an offset in hours from hospital admission. The ETL places them on a
shared pseudotime anchor, 1970-01-01 00:00 = admission, which preserves order and intervals without
claiming a real calendar date. Each patient has exactly one admission, so offsets never collide.

## Events

| Table            | Event codes                                                                                                                                             | Notes                                                                                                                                                                                                      |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dtBaseline`     | `HOSPITAL_ADMISSION`, `AGE_AT_ADMISSION`, `MEDS_BIRTH`, `SEX//…`, `ADMISSION_DEPARTMENT//…`, `INFECTION_SITE//…`, `ICU_DISCHARGE`, `HOSPITAL_DISCHARGE` | Age is the `numeric_value`; `MEDS_BIRTH` is admission minus age.                                                                                                                                           |
| `dtTransfer`     | `TRANSFER_TO//{dept}`, `TRANSFER_FROM//{dept}`                                                                                                          | The reason is kept in `transfer_reason`. See [#3](https://github.com/rvandewater/ZIGONG_MEDS/issues/3).                                                                                                    |
| `dtICD`          | `DIAGNOSIS//ICD//{code}`                                                                                                                                | Placed at hospital discharge. The clinician's description is the `text_value`; `diagnosis_sequence` and `discharge_diagnosis_status` are kept.                                                             |
| `dtLab`          | `LAB//{category}//{item}//{unit}`                                                                                                                       | A missing unit becomes `UNK`. `reference_range` is kept.                                                                                                                                                   |
| `dtDrugs`        | `MEDICATION//{drug}`                                                                                                                                    | Prescription time. `Formula` is the `text_value`.                                                                                                                                                          |
| `dtNursingChart` | `NURSING//{MEASUREMENT}` (vitals, ventilation, consciousness, GCS components, lines and tubes, risk and pain scores, intake and output, notes, …)       | One code per charted column. Vital signs have a unit in `codes.parquet` (see [Units](#units)). GCS components carry the score as the `numeric_value` and the charted label as text.                        |
| `dtOutCome`      | `MEDS_DEATH`, `FOLLOW_UP_VITAL_STATUS//…`, `SF36//{ITEM}//{answer}`, `DISCHARGE_DEPARTMENT//…`                                                          | Deaths before hospital discharge are moved to discharge with the `text_value` `MOVED_TO_HOSPITAL_DISCHARGE`. Follow-up events are placed at `Follow_Date`; the discharge department at hospital discharge. |

Every event linked to a stay carries `hadm_id` (`INP_NO`). The R-written CSVs encode missing
values as the string `NA` or a quoted empty string; both are treated as missing, as are text entries with
no letters or digits.

## Code metadata

`metadata/codes.parquet` gives every code a `description`. The release ships no code dictionary (its
`datDictionary.csv` describes table columns, not code values), so each event block in the config has a
`_metadata: _self:` template that states what the source column records and names it, for example
`Sex: Female (dtBaseline.SEX)` or `Heart rate, /min (dtNursingChart.heart_rate)`. Department, drug,
lab, infection-site and SF-36 answer names are inserted as the release records them. The column
meanings come from the column names and the
[PhysioNet documentation](https://physionet.org/content/icu-infection-zigong-fourth/1.1/) and its
descriptor paper (Xu et al. 2022, CC BY 4.0).

- **SF-36.** Descriptions name each item after its source column in our own words. They do not
    reproduce the questionnaire's item wording, which is licensed in some versions.
- **Fixed codes.** `HOSPITAL_ADMISSION`, `ICU_DISCHARGE`, `HOSPITAL_DISCHARGE` and `MEDS_DEATH` are plain
    literals: MEDS-Extract 0.8.1 and later attach `_self` metadata to literal codes
    ([MEDS_extract#166](https://github.com/mmcdermott/MEDS_extract/issues/166)).

### Units

**A code's unit is in `metadata/codes.parquet`, and only there: the events have no `unit` column.**
Every code has exactly one unit (or none), so an event's unit is its code's. To get it, join the
events to `codes.parquet` on `code`:

```python
import polars as pl

codes = pl.scan_parquet(f"{MEDS_DIR}/metadata/codes.parquet").select(
    "code", "unit", "unit_source_value"
)
events = pl.scan_parquet(f"{MEDS_DIR}/data/**/*.parquet").join(
    codes, on="code", how="left"
)
```

`codes.parquet` has two unit columns, both Strings, null for a code without a unit:

| Column              | What it holds                                                                                                                                                                                                                  |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `unit`              | the unit as a [UCUM](https://ucum.org/) code (`mmol/L`, `meq/L`, `Cel`, `mm[Hg]`, `/min`), written by suMEDS's `sumeds_normalize_units` post-stage from the unit as recorded; a spelling suMEDS does not know is kept as it is |
| `unit_source_value` | the unit as recorded: a lab row's `Unit` (`mEq/L`), or the UCUM literal this ETL states for a vital sign                                                                                                                       |

Lab codes take their unit from the row's `Unit` column, which is also the code's last part
(`LAB//Blood gas//K//mEq/L`, whose `unit` is `meq/L` and `unit_source_value` `mEq/L`). So
an item recorded in several units has one code per unit, and the code alone tells them apart. The
unit in a code is stripped of surrounding whitespace; missing or blank is `UNK`. MEDS-Extract
compares units the same way when it writes `unit`, so ` mmol/L` and `mmol/L` give one code. An
`UNK` code has no unit. Codes keep their names; only the `unit` column is UCUM. The six core vital
signs get a UCUM literal stated in the config (`Cel`, `/min`, `%`, `mm[Hg]`), and `AGE_AT_ADMISSION`
gets `a` (years), the unit the PhysioNet page states for the age variable (Methods,
Deidentification: "Patients older than 89 years were assigned a random number from 90 to 120 for
the age variable"). The other nursing
columns have no unit in the release, its PhysioNet page or the descriptor paper, so they carry none.
The release's own descriptions (`datDictionary.csv`, the lab `Item` names) state no units in a
parseable form, so no unit is taken from description text.

**Breaking change** ([#22](https://github.com/rvandewater/Zigong_MEDS/pull/22)): before, the six
vital signs also carried their unit per event, in an event `unit` column listed in
`metadata/dataset.json` under `other_extension_columns`; no other event had one. That column is gone.
It held the same literal as the code's `unit`, so nothing is lost: readers of the events' `unit` read
the code's instead, through the join above. A code's unit is now in one place, as in the sibling
MEDS ETLs (eICU, HiRID, AUMCdb, SICdb and others), none of which writes an event `unit`.

MEDS does not standardise these columns. MEDS-Extract 0.9 and later write `unit` as one String per
code and fail the build if a code has more than one unit
([MEDS_extract#336](https://github.com/mmcdermott/MEDS_extract/pull/336)). suMEDS's
`sumeds_normalize_units` then writes it as UCUM, after `sumeds_link_unit_siblings` and before the suMEDS
enrichment.

### Parents

The ETL writes no vocabulary `parent_codes`: the release documents no vocabulary mapping. Vocabulary
tags and same-dataset parents come from suMEDS (next section). The one exception is unit siblings,
codes for the same item that differ only in their last `//{unit}` part: the first post-stage, suMEDS's
[`sumeds_link_unit_siblings`](https://github.com/rvandewater/suMEDS/blob/main/docs/unit_siblings.md)
(it replaced this package's own `zigong_unit_metadata` in suMEDS 0.6.6), gives them
the code without it (`LAB//{category}//{item}`) as a parent and adds a row for that code, with the
siblings' description if they all share it, or else the one they share once each has its own unit
removed (lab descriptions name the unit; null if they still differ), the parents they all share, and
a null `unit`. A code of the same item whose unit was not recorded (`LAB//{category}//{item}//UNK`)
joins the siblings, but two `UNK`-style codes alone are never a group. With
`link_single_units: true`, a code ending in its unit gets its stem also when its item has a single
unit, so every `LAB//{category}//{item}//{unit}` code has `LAB//{category}//{item}` as a parent.

## Enriching code metadata with suMEDS

External-ontology work lives in [suMEDS](https://github.com/rvandewater/SumMEDS), not in this ETL. The
package ships the rules for it,
[`src/Zigong_MEDS/sumeds_rules.yaml`](src/Zigong_MEDS/sumeds_rules.yaml), registered in suMEDS's
`sumeds.rules` entry-point group under the same name as the MEDS-Extract spec, `Zigong`, so
`--rules Zigong` works for any suMEDS command. The spec runs them as its last stage:

```yaml
etl:
  post_stages:
    - sumeds_link_unit_siblings:
        link_single_units: true
    - sumeds_normalize_units
    - sumeds_enrich: {rules: Zigong}
```

The stage replaces `metadata/codes.parquet` only once the enriched table is complete, and it stays
valid MEDS code metadata. By default the LOINC pack and the vital-sign crosswalk come from
suMEDS's versioned ontology data, fetched from GitHub on first use and cached; no Athena download is
needed. An Athena download that includes ICD10CN (`athena_csv`, below) also validates the ICD10CN
tags.

`metadata/dataset.json` says whether a build is enriched: `sumeds_enrichment.enriched` is `true`
(with the rules, pack source and coverage) or `false` (with the error and the `retry` command).

```bash
jq .sumeds_enrichment.enriched $MEDS_OUTPUT_DIR/metadata/dataset.json
```

Enrichment soft-fails: if it cannot run (a server without internet, for example), the ETL still
succeeds with `metadata/codes.parquet` left exactly as MEDS-Extract writes it, and `dataset.json`
records `"enriched": false`. The warning, with the command that finishes the enrichment, is in
`$MEDS_OUTPUT_DIR/.logs/pipeline.log`, not on the console. MEDS-Extract marks the stage done either
way, so running `meds-extract-run` again does not retry it. Enrich the build afterwards, with the
rules and options of the failed run:

```bash
suMEDS-enrich $MEDS_OUTPUT_DIR
# Air-gapped: from a copy of the sumeds-ontologies packs directory
suMEDS-enrich $MEDS_OUTPUT_DIR --ontology-source /path/to/sumeds-ontologies/ontologies --offline
```

For the plain, unenriched ETL, leave the stage out with `skip_stages=[sumeds_enrich]`:

```bash
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR skip_stages=[sumeds_enrich]
```

The stage takes the `suMEDS-enrich` options, spelled with underscores. Set them for one run with
`overrides=`, as `++stage_cfg.<option>` (the override reaches every stage of the pipeline, and only
this one declares the option, hence the `++`):

```bash
# Make a failed enrichment fail the run (exit code 1):
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.strict=true']"
# Also look codes up in your own OHDSI Athena download:
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.athena_csv=/path/to/athena']"
# Read the packs from a local copy (or set SUMEDS_ONTOLOGY_SOURCE=/path/to/ontologies):
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.ontology_source=/path/to/ontologies']"
```

On a cluster whose compute nodes have no internet access, fill a cache on shared storage once from
a login node, then run with `offline`, so nothing tries the network:

```bash
# The same cache on the login node and the compute nodes:
export XDG_CACHE_HOME=/shared/project/cache
# On the login node, download the pinned pack release (about 30 MB):
suMEDS-enrich --prefetch --rules Zigong
# On a compute node:
meds-extract-run spec=Zigong output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.offline=true']"
```

Enrichment only adds: the ETL's descriptions are kept, and new codes are appended to `parent_codes`. The
rules add, as `VOCABULARY//CODE` parents and same-dataset codes:

- **ICD10CN tags** (`zigong-icd10cn-diagnoses`): a diagnosis code in one of the Chinese-edition shapes
    (`J18.900`, `A41.900x001`, `I10.x01`) or a morphology code (`M80000/3`) gets its OMOP ICD10CN code
    (`ICD10CN//J18.900`), the format built by
    [OHDSI Vocabulary-v5.0 `ICD10CN/load_stage.sql`](https://github.com/OHDSI/Vocabulary-v5.0/blob/6533b8f38f01d5e9982bdcb27aa08b021430b28e/ICD10CN/load_stage.sql)
    (Unlicense). Two spellings are normalized to OMOP's form, which is an inference from the format
    rather than a documented rule: an upper-case extension marker `X` becomes `x`, and a trailing dagger
    `+` is dropped. Dagger and asterisk pairs and other shapes get nothing. suMEDS's versioned ontology
    data (sumeds-ontologies, pinned release) has no ICD-10-CN pack, so these are tags, validated only
    when Athena is configured. Athena's ICD10CN is built from a 2016 release, so a code added later will
    not resolve there.
- **Vital-sign LOINC codes** (`zigong-nursing-vitals-loinc`): `NURSING//TEMPERATURE`, `HEART_RATE`,
    `RESPIRATORY_RATE`, `OXYGEN_SATURATION`, `SYSTOLIC_BLOOD_PRESSURE` and `DIASTOLIC_BLOOD_PRESSURE` get
    the LOINC code that the [HL7 FHIR R4 vital-signs profile](https://hl7.org/fhir/R4/observation-vitalsigns.html)
    (CC0) assigns, from the crosswalk `zigong/nursing_vitals_loinc` in suMEDS's versioned ontology data.
    Oxygen saturation is `59408-5` (by pulse oximetry). The codes are validated against the LOINC pack,
    which also sets the code's `vocabulary_id` and `concept_code`, and `parent_names` maps each LOINC code
    to its LOINC name, as the LOINC license asks.
- **Same-dataset parents** (`zigong-diagnosis-prefix`): a diagnosis code gets the nearest shorter
    diagnosis code that exists in the build, skipping dots, for example `DIAGNOSIS//ICD//A41.900x001`
    under `DIAGNOSIS//ICD//A41.900`. Morphology codes and dagger/asterisk pairs are not truncated.

The plain ETL (`skip_stages=[sumeds_enrich]`) writes none of these parents. The same rules work with `suMEDS … --rules Zigong`
to build a privacy-masked code catalog of the output.

## Data notes

- **Coarse nursing chart timestamps.** `dtNursingChart` has about 1 million rows with a usable
    `ChartTime` but only about 23,000 distinct (patient, `ChartTime`) pairs. A typical timestamp covers 26
    source rows, and the largest covers 266. This comes from the source release, not the ETL. In the MEDS
    output, one timestamp therefore holds many readings of the same measurement, on average about 15
    `NURSING//HEART_RATE` values, and similarly for blood pressure, SpO2 and other vitals. The order of events
    within a timestamp carries no clinical meaning. When defining tasks or features:
    - Do not rely on order within a timestamp, such as "last value before X", minute-level features, or
        sequence models that treat event order as real time order.
    - Choose prediction times that do not fall inside a timestamp's group of events, and aggregate values
        within a timestamp (for example mean, min, or max) rather than picking one.
- **Dropped nursing rows.** 313,974 nursing rows (23%) belong to 723 stays that are not in the cohort
    (`dtBaseline`), and all of them have `ChartTime = NA`; they are dropped. Rows charted more than 24 h before
    admission (9,011 rows, including some corrupt offsets) or after discharge (141) are dropped too.
- **Dropped labs.** Results timed after hospital discharge (4,415 rows, 0.3%) and placeholder values made
    only of dots or asterisks are dropped.
- **Death dates moved to discharge.** `Death_Date` has about day precision. 415 of the 1,274 recorded
    deaths fall before the recorded hospital discharge (median 12 h, 67 more than 24 h), so a stay's last
    events would follow `MEDS_DEATH`. These deaths are moved to hospital discharge and carry the
    `text_value` `MOVED_TO_HOSPITAL_DISCHARGE`. Deaths at or after discharge keep their source time and
    have no `text_value`. The source time of a moved death is not kept. See
    [#4](https://github.com/rvandewater/ZIGONG_MEDS/issues/4). When defining tasks:
    - A moved death has the same timestamp as `HOSPITAL_DISCHARGE`, so count a death at discharge as
        in-hospital.
    - Prescriptions are not bounded by discharge. 479 decedents still have prescriptions timed after
        `MEDS_DEATH`, typically about 2 h after and for 9 of them more than 24 h after.
- **Pseudo date of birth.** The release has no birth date, only `dtBaseline.Age` in whole years at
    admission. `MEDS_BIRTH` ([`meds.birth_code`](https://github.com/Medical-Event-Data-Standard/meds)) is
    placed `Age` years of 365.25 days before the admission anchor, as the HiRID ETL does, so the age at any
    event can be computed from it. Because `Age` is whole years, the true birth can be up to a year later.
    Ages above 89 were replaced by random values from 90 to 120 for deidentification
    ([PhysioNet page](https://physionet.org/content/icu-infection-zigong-fourth/1.1/), Methods), so those 130
    births are random too. That is 4.7% of the 2,788 subjects with an age, so **the top of any age
    statistic is made up**: in `AGE_AT_ADMISSION`, in ages computed from `MEDS_BIRTH`, and in
    `meds_summary_stats`'s `per_subject.age_years`, treat percentiles from about p95 up, the mean and the
    standard deviation as unreliable, and read 90 or older as only "over 89". The two subjects without an `Age` have no `MEDS_BIRTH`. On the 1970 pseudotime axis the
    births fall around 1900: only their distance to the other events is meaningful.
- **Line and tube columns** (`CVC`, `PICC`, `Gastric_tube`, …) hold the length in cm, used as the
    `numeric_value`, or a status such as "removed" kept as text. The numeric values of `Endotracheal_intubation`
    duplicate `Endotracheal_intubation_Depth`, so only its statuses are emitted.
- **Bounded scores.** RASS, NRS and CPOT values outside their scales (-5..+4, 0..10, 0..8) are dropped.
    Other vitals are not range-filtered; see [#7](https://github.com/rvandewater/ZIGONG_MEDS/issues/7).
- **Unmapped columns.** Five nursing columns are NA in every row. `MAP`, `PSIPAP`, `R` and `FIO2` hold only
    unit strings. `Invasive_SBP._1` is a documented technical duplicate, and `F` is documented as having no
    clinical relevance. See [#6](https://github.com/rvandewater/ZIGONG_MEDS/issues/6).
- **Local vocabularies.** Diagnoses use the release's Chinese national extension of ICD-10, and labs and
    drugs use local names. The ETL attaches no standard-terminology parents; suMEDS adds ICD10CN tags
    for diagnoses and LOINC codes for six vital signs (see
    [Enriching code metadata with suMEDS](#enriching-code-metadata-with-sumeds)). WHO ICD-10 parents
    ([#1](https://github.com/rvandewater/ZIGONG_MEDS/issues/1)) and LOINC or ATC parents for labs and
    drugs ([#8](https://github.com/rvandewater/ZIGONG_MEDS/issues/8)) are still open. SF-36 answers are
    inconsistently coded in the source; see [#5](https://github.com/rvandewater/ZIGONG_MEDS/issues/5).
- **No ICU admission event.** The release records ICU discharge but not ICU entry; see
    [#2](https://github.com/rvandewater/ZIGONG_MEDS/issues/2).

## Testing

Zigong has no open demo release, so there are two synthetic checks:

- `tests/e2e_synthetic_test.py` writes a few fully synthetic rows with the release's exact headers and R
    `write.csv` encoding, runs `meds-extract-run spec=Zigong` over them, and checks the events, times, values
    and missing-value handling it produces.
- The [Synthetic ETL workflow](.github/workflows/synthetic-etl.yaml) generates raw files straight from the
    config with [MESSY-synth](https://pypi.org/project/MESSY-synth/) and runs the ETL over them. It fails if
    any event block produces no events.

`tests/test_config.py` checks that every event block declares a description, and
`tests/test_sumeds_rules.py` loads `sumeds_rules.yaml` with suMEDS, which validates it, checks that it is
registered as `Zigong`, and applies each rule to synthetic codes built from the code templates in the event
config. `tests/test_run_with_enrichment.py` runs `meds-extract-run spec=Zigong` with its enrichment stage
over the synthetic release, offline against a tiny local LOINC pack and vital-sign crosswalk, and checks
that the enrichment only adds to the plain build's (`skip_stages=[sumeds_enrich]`) output and is recorded
in `dataset.json`. It also runs against an empty pack source, to check the soft failure and its
`suMEDS-enrich` retry, and with `strict`.

```bash
uv sync --group dev
uv run pytest tests/ -v
uv run pre-commit run --all-files

# MESSY-synth needs Python >= 3.12 and reads MEDS-Extract 0.8 and 0.9 configs, so it shares this
# environment (the workflow does the same) and keeps the locked 0.9.
uv pip install "MESSY_synth==0.1.1"
uv run --no-sync MESSY-synth ./src/Zigong_MEDS/event_configs.yaml -o raw_synthetic/
uv run meds-extract-run spec=Zigong output_dir=zigong_meds_synth/ \
	do_download=false input_dir=raw_synthetic/
```

For a reusable checklist on mapping a new dataset, see the
[dataset mapping checklist](https://github.com/rvandewater/ETL_MEDS_Template/blob/main/docs/MEDS_ETL_MAPPING.md)
in ETL_MEDS_Template.

## Summary statistics

[`tests/regression/full_summary_stats.json`](tests/regression/full_summary_stats.json) is a
[meds_summary_stats](https://github.com/Medical-Event-Data-Standard/meds_summary_stats) fingerprint of
the MEDS dataset this ETL builds from the full Zigong 1.1 release: subject, event and measurement
counts, digests of the code vocabulary, per-subject, value and time distributions, code-metadata
coverage, the splits and the schema. It names no code and reports no cell of fewer than 20 subjects and
no minimum or maximum, which is what makes it safe to publish. Because it is committed next to the ETL,
its diff shows what an ETL change did to the output, and two ETL versions can be compared without
access to the data.

Regenerate it in every pull request that changes the output, from a build of that branch:

```bash
# Build the release with this checkout, then summarize it
scripts/summary_stats.sh full --input-dir $RAW_INPUT_DIR
# Or summarize a build of this checkout you already have
scripts/summary_stats.sh full --meds-dir $MEDS_OUTPUT_DIR
```

The script builds with `meds-extract-run`, enrichment stage included, so the baseline covers the enriched
code metadata. Both print how the statistics changed against the committed baseline before overwriting
it, and refuse a build whose enrichment failed (finish it with `suMEDS-enrich` first). Add
`--compare` to check a build without writing anything; it exits 1 when
[`tests/regression/policy.yaml`](tests/regression/policy.yaml) flags an error. Rebuilding the same
commit reproduces the baseline exactly, so any finding is a change in the output. CI cannot rebuild the
credentialed release, so the [Summary stats workflow](.github/workflows/summary-stats.yaml) only warns
when a pull request changes `src/` (the config or the suMEDS rules) without regenerating the baseline. A
MEDS-Extract, suMEDS or polars upgrade can also move the output, so check it with `--compare`.

## Breaking changes

### 0.7.0 (2026-12-02)

- **New `MEDS_BIRTH` event per subject with an age, at the admission anchor minus `Age`** (see
    [Data notes](#data-notes)). No existing code, value or time changes. Each such subject now has an event
    decades before the admission, so anything that read a subject's first event, or the span from their first
    to their last, as the stay must use `HOSPITAL_ADMISSION` instead. It lets age-based statistics and tasks,
    such as `meds_summary_stats`'s `per_subject.age_years`, work on Zigong.

### 0.6.0 (2026-11-27)

- No breaking changes. `AGE_AT_ADMISSION` gains `unit` `a` (years) in `metadata/codes.parquet`,
    from the PhysioNet page (Methods, Deidentification). Codes, events and every other code's
    metadata are unchanged.

### 0.5.0 (2026-11-20)

- Rebuilt on the full release; `tests/regression/full_summary_stats.json` regenerated.

- **The events have no `unit` column; a code's unit is in `metadata/codes.parquet`**
    ([#21](https://github.com/rvandewater/Zigong_MEDS/pull/21), [#22](https://github.com/rvandewater/Zigong_MEDS/pull/22)). The six vital
    signs carried their unit per event, in an event `unit` column listed under
    `other_extension_columns` in `metadata/dataset.json`; that column is gone. `codes.parquet` has
    `unit` (UCUM, written by suMEDS's `sumeds_normalize_units`) and `unit_source_value` (the unit as
    recorded) for every code with a unit. Codes and event rows are otherwise unchanged. To migrate,
    join the events to `codes.parquet` on `code` and read its `unit` (see [Units](#units)).

- **`codes.parquet` gains unit-free stem rows and stem parents for single-unit codes**
    ([#28](https://github.com/rvandewater/Zigong_MEDS/pull/28)). suMEDS's `sumeds_link_unit_siblings` now runs with `link_single_units: true`:
    every code that ends in its unit gets the code without the unit (its stem) as its last
    `parent_codes` entry, and the stem gets a row of its own (no unit, no events), also when the
    item has a single unit (`LAB//{category}//{item}//{unit}` gets `LAB//{category}//{item}`). Before, only items recorded in two or more units did.
    Events are unchanged. On a synthetic (MESSY-synth) build, 26 `LAB` codes gain a stem parent and 26 stem rows are added. To migrate, nothing is needed unless a tool expects every
    `codes.parquet` row to have events: drop the stem rows (no `code_template`, no `unit`), or
    ignore a parent that is the code without its last `//` component.

- **The unit in a lab code is stripped of surrounding whitespace, and a blank one is `UNK`.**
    `LAB//{Category}//{Item}//{Unit}` took `Unit` as recorded and gave `UNK` only for an empty
    string, so a padded unit (` mmol/L`) gave a code of its own and a whitespace-only one a code
    ending in whitespace, with no `unit`. No output change on the synthetic data; codes change only
    where a unit was padded or blank. To migrate, strip the last part of an old lab code and write
    `UNK` for an empty one: `^(LAB//.*//)\s*(\S(?:.*\S)?)?\s*$` → `\1\2`, then `^(LAB//.*//)$` →
    `\1UNK`.

- **`inpatient_stay_id` is renamed `hadm_id`.** The column holds the same value as before, the
    inpatient number (`INP_NO`), on the same events, and is still the one `raw_source_id_columns`
    entry in `metadata/dataset.json`. Event rows and codes are otherwise unchanged. `hadm_id` is the
    name the MIMIC-IV ETL and the other MEDS ETLs give the hospital stay
    ([alignEHR#55](https://github.com/rvandewater/alignEHR/issues/55)); `INP_NO` is documented as a
    patient key and identifies the stay because v1.1 has one admission per patient (see above). To migrate, rename the
    column: `pl.col("inpatient_stay_id")` → `pl.col("hadm_id")`, or, for output written before the
    change, `df.rename({"inpatient_stay_id": "hadm_id"})`.

- **Intermediate stage outputs are no longer kept.** Up to 0.4.0, a run left each stage's output in
    `<output_dir>/<stage>/` (`convert_to_parquet/`, `convert_to_MEDS_events/`, `sumeds_enrich/`, …). The spec now sets MEDS-Extract's
    `etl.cleanup_intermediates: true`, so a successful run deletes those directories and keeps only
    `data/`, `metadata/`, `.logs/` and `.meds_extract_run/`. The MEDS data and metadata are
    unchanged. To migrate, add `"overrides=['cleanup_intermediates=false']"` to `meds-extract-run`
    wherever you read a stage directory after the run.

## Citation

If you use this ETL, please cite the Zigong database and its descriptor paper:

```bibtex
@article{PhysioNet-icu-infection-zigong-fourth-1.1,
  author = {Xu, Ping and Chen, Lin and Zhang, Zhongheng},
  title = {{Critical care database comprising patients with infection at Zigong Fourth People's Hospital}},
  journal = {{PhysioNet}},
  year = {2022},
  month = jun,
  note = {Version 1.1},
  doi = {10.13026/xpt9-z726},
  url = {https://doi.org/10.13026/xpt9-z726}
}
@article{xuCriticalCareDatabase2022a,
  title = {Critical {{Care Database Comprising Patients With Infection}}},
  author = {Xu, Ping and Chen, Lin and Zhu, Yuanfang and Yu, Shuai and Chen, Rangui and Huang, Wenbin and Wu, Fuli and Zhang, Zhongheng},
  year = 2022,
  month = mar,
  journal = {Frontiers in Public Health},
  volume = {10},
  publisher = {Frontiers},
  issn = {2296-2565},
  doi = {10.3389/fpubh.2022.852410},
  langid = {english},
  keywords = {big data & analytics,Critical Care,database,Infections,Open access},
}
```

See also [`CITATION.cff`](CITATION.cff).
