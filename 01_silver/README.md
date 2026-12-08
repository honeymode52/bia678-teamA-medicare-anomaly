# 01_silver: ingestion jobs

Copy the silver scripts here from the bucket (they are not in the starter bundle):

- `silver_rest.py`: NPPES, deactivated NPIs, Medicare enrollment (PPEF)
- `silver_sunbiz_leie.py`: Sunbiz fixed-width parser (1,440-character rows, six officer blocks exploded), LEIE
- the Part B detail step (if it lives in a notebook, export it as a .py file)

Run times on 1 node, 4 vCPU, driver 2 GB, executor 3 GB: Part B 290.4 s (58,673,513 rows, 0 rejects), NPPES 107.1 s, PPEF 22.7 s, Sunbiz 2,010.8 s, LEIE 6.2 s.
