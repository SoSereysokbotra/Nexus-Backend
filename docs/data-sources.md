# Public datasets (spec §4.6.3, §13)

The generator's data is synthetic. Public datasets are used for **statistical calibration
only**: they fit a few numbers in a generator profile, so the generated data behaves like
real insurance data. They never enter the lake, and the raw files are never committed.

This page answers Q11 (which datasets) and records, for each dataset, its licence, origin,
checksum and the profile parameters it calibrates.

## Decision (Q11)

Two datasets, as recommended in §4.6.3 and accepted on 2026-12-13:

| Dataset | Role | Licence |
|---|---|---|
| Medical Cost Personal Datasets (`insurance.csv`) | HEALTH annual premium by age band | DbCL-1.0 (ODC) |
| Analytics Vidhya Nov'22 Insurance Claims Dataset | AUTO claim frequency per policy-year | CC0-1.0 |

Both meet every criterion in §4.6.3: a licence that permits reuse, no real personal data,
a documented origin, and at least one column that fits a profile parameter. Datasets with
an "Other" licence, no description, or an origin nobody states were rejected — for example
the many Kaggle "insurance claims" uploads that have no provenance at all, and the
`insurance_claims.csv` fraud-detection file, which exists only as a competition download
with competition terms rather than a reuse licence.

## Dataset 1: Medical Cost Personal Datasets

| | |
|---|---|
| Page | <https://www.kaggle.com/datasets/mirichoi0218/insurance> |
| File | `insurance.csv`, 1,337 rows, 55.6 kB |
| Licence | DbCL-1.0, <http://opendatacommons.org/licenses/dbcl/1.0/> |
| Origin | Uploaded by Miri Choi; the file is the `insurance.csv` of the GitHub repository [stedy/Machine-Learning-with-R-datasets](https://github.com/stedy/Machine-Learning-with-R-datasets), the datasets of *Machine Learning with R* (Brett Lantz). The uploader describes them as public domain; Kaggle labels the upload DbCL-1.0. |
| Download | `https://raw.githubusercontent.com/stedy/Machine-Learning-with-R-datasets/master/insurance.csv` |
| SHA-256 | `505c1cbc2e63d0363bac59501563df2530aadf4cdb9cfee226f4ef32f5468281` |
| Columns | `age`, `sex`, `bmi`, `children`, `smoker`, `region`, `charges` |

**What it calibrates.** `charges` is the annual amount billed by a US health insurer.
Fitting it gives the HEALTH line's reference-band premium
(`policies.annual_premium.HEALTH`) and, from each band's median, its age multipliers
(`policies.age_multiplier.HEALTH`).

**Decisions taken while fitting** (`generator/calibration/medical_cost.yaml`):

- **Non-smokers only.** Smoking multiplies these charges by roughly four, and the profile
  has no smoking parameter. Using the whole file would blend two populations into one
  premium. A smoking mix is future work.
- **Ages stop at 64.** Nobody in the file is 65 or older, so the 65+ band keeps the
  default profile's multiplier of 2.1, and the generated report says so in the header of
  the profile.
- **Charges are not premiums.** They are costs billed to the insurer and include the
  deductible and the plan design, so the fitted premiums are a proxy with a US bias.

Fitted result (`generator/profiles/health_medical_cost.yaml`): annual HEALTH premium
`p0 4,400`, `p10 5,517`, `p50 7,532`, `p90 10,232`, `p100 32,109` (USD, reference band
35-49), with age multipliers `[0.29, 0.58, 1.00, 1.60, 2.10]` for the bands starting at
18, 25, 35, 50 and 65.

**Assumed, not calibrated:** every other parameter — the other four product lines, the
product mix, payment behaviour (the file has no payment history), claim amounts, claim
types and approval rates, the customer country mix (the file has US regions only).

## Dataset 2: Analytics Vidhya Nov'22 Insurance Claims Dataset

| | |
|---|---|
| Page | <https://www.kaggle.com/datasets/avikumart/analytics-vidhya-nov22-insurance-claims-dataset> |
| Files | `train*.csv` (58,592 rows), `test*.csv`, `sample_submission*.csv` |
| Licence | CC0-1.0, <https://creativecommons.org/publicdomain/zero/1.0/> |
| Origin | The dataset of the Analytics Vidhya "Dataverse hack" hackathon of 14 November 2022, uploaded by Avikumar Talaviya. One row per Indian motor policy. |
| SHA-256 | Recorded in `data/external/auto_claims/manifest.json` on the first download, and in the profile's provenance block afterwards. Kaggle renames the files between versions, so no checksum can be pinned in the repository before the first download. |
| Columns used | `policy_tenure` (years), `is_claim` (a claim in the next six months) |

**What it calibrates.** `claims.frequency_per_policy_year.AUTO`. One row covers 0.5
policy-years, so the annual frequency is the share of claims divided by 0.5. Rows with
`policy_tenure` below 0.5 years are excluded: those policies did not have a full
observation window.

**Status: not fitted yet.** The download needs a Kaggle token, which the maintainer must
create (Kaggle → Settings → API → Create New Token). Until then this repository ships the
mapping and the registry entry, and no `auto_claims_av22` profile:

```bash
# Once ~/.kaggle/kaggle.json or KAGGLE_USERNAME/KAGGLE_KEY exists:
uv run scripts/download_public_data.py auto_claims
uv run python -m generator calibrate --dataset auto_claims
```

**Assumed:** claim amounts (the file has none), claim types, premiums (`age_of_car` and
`age_of_policyholder` are normalised to 0..1, so they carry no usable age signal), and
payment behaviour.

## How to reproduce a calibrated profile

```bash
uv sync
uv run scripts/download_public_data.py medical_cost        # needs no account
uv run python -m generator calibrate --dataset medical_cost
```

The downloader writes the files and `manifest.json` (licence, source, retrieval date,
SHA-256 of each file) to the git-ignored `data/external/<dataset>/`. The fitter reads that
manifest and writes `generator/profiles/<profile>.yaml` with a provenance block. The same
files and mapping always give a byte-identical profile (`tests/unit/generator/test_calibrate.py`).

A fresh clone needs **no Kaggle account** and no public data: `default.yaml` is complete
on its own, and the committed calibrated profile is a YAML file like any other.

## Realism check per profile (§4.6.7)

`generator report` proves that generated data matches its profile. The results belong
here, next to the dataset that produced the profile. Measured in memory on 5,000
customers (as `tests/unit/generator/test_report.py` does), so far:

| Profile | Result | Notes |
|---|---|---|
| `default` | passes | see the unit test above |
| `health_medical_cost` | passes | `annual_premium.HEALTH` p10 +1.0%, p50 +1.2%; p90 skipped at this size (needs n ≥ 148,116) |

To add a result from a running stack:

```bash
uv run python -m generator seed --size small --profile health_medical_cost
uv run python -m generator report --profile health_medical_cost --manifest data/generator/manifests/<file>.jsonl
```

## Licence and privacy rules (§13)

- The licence and the origin of every dataset used are recorded above, with the page URL.
- No real personal data is loaded. The medical-cost file has no names or identifiers; the
  claims file has a synthetic `policy_id` only.
- Raw downloads live in the git-ignored `data/external/`; `kaggle.json` is git-ignored too.
- Only the fitted profile is committed, and its provenance block names the dataset, the
  licence, the retrieval date and the checksum of the bytes it was fitted from.
