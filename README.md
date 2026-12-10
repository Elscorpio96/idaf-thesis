# IDAF: integrity threat detection and predictive data availability

Thesis code for an AI framework that detects data integrity threats in real time and predicts data
unavailability in distributed big data systems (HDFS). Target journal: Big Data Research (Elsevier).

## Current stage: datasets done (Task 3), testbed and engines next

| Path | What |
|---|---|
| `configs/datasets.yaml` | Every dataset setting: sources, checksums, periods, horizons, seeds |
| `idaf_data/` | Acquisition and preparation code (Loghub HDFS_v1, Backblaze, Alibaba v2018, CERT r4.2, IDAF-TB) |
| `idaf_data/idaf_tb/` | Testbed scenarios, seeded run plans (83 runs) and label building |
| `scripts/prepare_data.py` | One command per dataset |
| `docs/prep_procedure.md` | The documented preparation procedure |
| `docs/data_cards/` | One data card per dataset |
| `tests/` | Unit tests (`python -m pytest -q`) |
| `scripts/verify_stats.py` | Recomputes every published dataset figure from the processed files |
| `testbed/` | HDFS 3.4.3 Docker testbed (IDAF-TB) |
| `docs/implementation_plan.md` | Dataset roles and build steps |

Quick start:

```bash
pip install -r requirements.txt
python -m pytest -q
python scripts/prepare_data.py all      # Loghub, Backblaze, IDAF-TB plans
```

Downloaded and generated data go to `data/` (not committed). Rule for every number reported in
the thesis: it comes from a `stats.json`, a log or a script output in this repository, never typed
by hand.
