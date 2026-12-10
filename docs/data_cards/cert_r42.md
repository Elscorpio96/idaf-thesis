# Data card: CERT Insider Threat Test Dataset r4.2 (planned)

| Field | Value |
|---|---|
| Role in IDAF | Integrity engine, insider user behaviour (E1) |
| Source | Carnegie Mellon University CERT Division, KiltHub article 12841247 |
| URL | https://kilthub.cmu.edu/articles/dataset/Insider_Threat_Test_Dataset/12841247 |
| Files | `r4.2.tar.bz2` (logs) and `answers.tar.bz2` (answer key with malicious scenarios and users) |
| Licence | The KiltHub page shows a Licence heading but the text could not be read; must be checked before any derived file is released (methodology open item). |
| Nature | Fully synthetic users and activity; no real personal data |
| Acquisition | Manual: download both archives and place them in `data/raw/cert_r42/` |

## Labels
An event is malicious if its id appears in an r4.2 answer file. A user-day is malicious if it holds
at least one malicious logon, file or device event. Malicious activity seen only in email or web
logs is not covered, because those logs are not loaded.

## Splits
By calendar time over the dataset span, 60/20/20. User profiles are built from training months only.

## Preparation
Per user-day: events, after-hours events (before 07:00 or from 19:00), distinct PCs, logons, file
copies, USB connects. Full steps: `docs/prep_procedure.md`.

## Measured statistics
Not yet generated. Source: `data/processed/cert_r42/stats.json` (answer-key ids, matched malicious
events, user-days and malicious user-days per split).

## Known limits
Synthetic generator; malicious scenarios are scripted and rare; behaviour is office activity, not
storage-system access.
