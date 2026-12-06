# Real data: MIMIC-IV Clinical Database Demo

HospitalLake ingests a public, real, de-identified clinical dataset through both
Lambda paths.

| | |
|---|---|
| Dataset | MIMIC-IV Clinical Database Demo v2.2 (PhysioNet) |
| Content | 100 real ICU patients of a Boston teaching hospital, 275 hospital admissions |
| Access | Open download, no credentials; Open Database License (ODbL 1.0) |
| De-identification | Names removed; every patient's dates shifted into 2110–2201 |
| Files used | `hosp/patients`, `admissions`, `transfers`, `labevents`, `prescriptions`; `icu/chartevents` |

The raw CSV files are downloaded to `data/raw/mimic-iv-demo/` and never committed.

## Commands

```bash
make mimic-download      # fetch the six CSV files and the licence
make mimic-convert       # map them onto the batch source contract (Parquet)
make mimic-batch         # Bronze -> Silver -> Gold on the MIMIC files (needs `make up`)

# Speed layer: replay the recorded admissions into Kafka (needs `make realtime-up stream`)
python -m generators.mimic_demo.replay --bootstrap-servers localhost:9092 \
    --speed 3600 --gap-seconds 20      # 1 hour of hospital time per second
```

## Mapping (`generators/mimic_demo/convert.py`)

| Our entity | MIMIC source | Rule |
|---|---|---|
| patients | `patients` | `birth_year = anchor_year - anchor_age`; first admission time as `created_at`; `full_name`, `national_id` are synthetic (derived from the patient ID, not from MIMIC, which has no names) |
| encounters | `admissions` | `EMER` admission types → `emergency`, others `inpatient`; department = first ward after the emergency department |
| bed_events | `transfers` | admit / transfer / discharge → assigned / transferred / released; care unit → department; `bed_id` identifies the care unit (MIMIC has no bed numbers), so 135 moves inside one unit have equal from/to IDs |
| lab_results | `labevents` | glucose, haemoglobin, WBC, sodium, potassium, creatinine, lactate; units equal ours (K/uL = 10^9/L, mEq/L = mmol/L for Na/K) |
| medications | `prescriptions` | numeric single dose only |
| vitals | `chartevents` | heart rate, SpO₂, systolic/diastolic BP, temperature (°F → °C) charted at the same time |

Care units map to departments: names with intensive care / MICU / SICU / CCU →
ICU; emergency → EMERGENCY; cardiac / coronary → CARDIOLOGY; surgery, trauma,
PACU, vascular, transplant → SURGERY; all other wards → INTERNAL_MEDICINE.

Rows that cannot be expressed in the contract are counted in `_manifest.json`,
not silently dropped:

| Exclusion | Rows |
|---|---|
| Lab results not attached to a hospital admission (outpatient labs) | 3,508 |
| Prescriptions without a numeric single dose or route (e.g. "1-10") | 1,010 |
| Vital timestamps missing one of the five measures | 18,398 |
| Bed movements without a care unit | 27 |

## Results (local Compose, 6 December 2026)

Batch (`make mimic-batch` on empty Bronze/Silver tables; it appends to existing tables, so start from a clean stack to reproduce these counts):

| Entity | Source rows | Silver | Quarantined (reason) |
|---|---|---|---|
| patients | 100 | 100 | 0 |
| encounters | 275 | 275 | 0 |
| lab_results | 14,540 | 14,534 | 6 (`INVALID_LAB_VALUE`) |
| medications | 17,077 | 15,939 | 1,138 (721 `END_BEFORE_START`, 428 `INVALID_DOSE`, 11 of them both) |
| vitals | 872 | 872 | 0 |
| bed_events | 927 | 927 | 0 |

Bronze row counts and ID checksums matched the converted files for all six
entities. Gold, with `GOLD_AS_OF=2202-01-01T00:00:00Z` (after the last shifted
discharge), gives for example:

| Department | Admissions | Mean stay (days) |
|---|---|---|
| ICU | 83 | 8.2 |
| Internal medicine | 68 | 7.9 |
| Surgery | 67 | 7.0 |
| Cardiology | 34 | 5.5 |
| Emergency | 23 | 0.8 |

Abnormal lab rates: haemoglobin 90.8 %, glucose 76.7 %, white cells 52.1 %,
creatinine 44.8 %, lactate 41.5 %, sodium 22.4 %, potassium 9.7 % — expected for
an ICU cohort. Because the shifted dates span 2110–2201, the dense hourly Gold
tables contain 804,034 hours.

Replay timing: each admission keeps its real internal order and spacing; admissions start `--gap-seconds` apart, so two admissions of one patient can overlap in replay time.

Speed layer (replay at 360,000× with 0.4 s between admissions, clean stack):
34,066 events sent with no send failures; Kafka end offsets summed to 34,066;
Bronze stored 33,632 valid events and quarantined 434 (428 `INVALID_MEDICATION`,
6 `INVALID_LAB_VALUE`) — the same defects the batch path found; Silver held all
275 encounters and the final ClickHouse census was 0, as every admission was
discharged.
