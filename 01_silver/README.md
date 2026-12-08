# 01_silver: ingestion jobs

- `silver_partb_detail.py`: CMS Part B by Provider and Service (the 58.7M-line detail file). Each year read separately and unioned by name, numbers cast, pay and standardized pay added, rejects kept, Parquet partitioned by year and state.
- `silver_rest.py`: CMS Part B by Provider (reconciliation totals), NPPES (main file, other names, practice locations, deactivated NPIs), Medicare enrollment (PPEF), and the first Sunbiz and LEIE pass.
- `silver_sunbiz_leie.py`: rerun of the Sunbiz fixed-width parser (1,440-character rows, six officer blocks exploded) and LEIE, writing Sunbiz entities to Parquet and reading them back instead of caching, which ran out of memory on the 4 vCPU node.

Run times on 1 node, 4 vCPU, driver 2 GB, executor 3 GB: Part B detail 290.4 s (58,673,513 rows, 0 rejects), NPPES 107.1 s, PPEF 22.7 s, Sunbiz 2,010.8 s, LEIE 6.2 s.
