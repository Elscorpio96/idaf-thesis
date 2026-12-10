# Test fixtures

- `HDFS_2k.log`: the 2,000-line HDFS sample from Loghub (https://github.com/logpai/loghub, `HDFS/HDFS_2k.log`),
  CC BY 4.0. Cite Xu et al. (SOSP 2009) and Zhu et al. (ISSRE 2023) if reused. Used only to test the parser.
- Everything else used by the tests (Backblaze-shaped tables, label logs) is generated inside the tests
  as obviously artificial values. These fixtures test code paths only and are never results.
