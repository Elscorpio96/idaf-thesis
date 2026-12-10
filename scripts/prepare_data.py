#!/usr/bin/env python3
"""One command per dataset. Examples:

  python scripts/prepare_data.py loghub          # download + prepare Loghub HDFS_v1
  python scripts/prepare_data.py backblaze       # download quarters + prepare drive-days
  python scripts/prepare_data.py alibaba
  python scripts/prepare_data.py cert            # needs the two archives placed manually
  python scripts/prepare_data.py idaf-tb-plans   # write the 83 seeded run plans
  python scripts/prepare_data.py all             # loghub, backblaze, idaf-tb-plans
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from idaf_data.common import load_config, setup_logging  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dataset", choices=["loghub", "backblaze", "alibaba", "cert", "idaf-tb-plans", "all"])
    ap.add_argument("--config", default=None)
    ap.add_argument("--log-file", type=Path, help="loghub: prepare this local HDFS log instead of downloading")
    ap.add_argument("--label-file", type=Path, help="loghub: anomaly_label.csv for --log-file")
    ap.add_argument("--out", type=Path, help="output folder override")
    args = ap.parse_args()
    setup_logging()
    cfg = load_config(args.config)

    todo = ["loghub", "backblaze", "idaf-tb-plans"] if args.dataset == "all" else [args.dataset]
    for d in todo:
        if d == "loghub":
            from idaf_data import loghub_hdfs
            stats = loghub_hdfs.prepare(cfg, args.log_file, args.label_file, out_dir=args.out)
        elif d == "backblaze":
            from idaf_data import backblaze
            stats = backblaze.prepare(cfg, out_dir=args.out)
        elif d == "alibaba":
            from idaf_data import alibaba
            stats = alibaba.prepare(cfg, out_dir=args.out)
        elif d == "cert":
            from idaf_data import cert
            stats = cert.prepare(cfg, out_dir=args.out)
        else:
            from idaf_data.idaf_tb.schedule import check_plan, run_matrix, write_plans
            plans = run_matrix(cfg)
            errs = {p.run_id: e for p in plans if (e := check_plan(p, cfg["idaf_tb"]))}
            if errs:
                raise SystemExit(f"plan rule violations: {errs}")
            out = args.out or (cfg["_data_root"] / "idaf_tb" / "plans")
            idx = write_plans(plans, Path(out))
            stats = {"runs": len(plans), "index": str(idx)}
        print(json.dumps({d: stats}, indent=2, default=str))


if __name__ == "__main__":
    main()
