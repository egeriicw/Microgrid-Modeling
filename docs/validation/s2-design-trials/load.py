import sys, time, pickle
from pathlib import Path
from microgrid.stock import build_stock_table
ROOT = Path("/home/user/microgrid-data")
OUT = Path("/tmp/claude-0/s/860392299053/scratchpad/s2-design")
for prod, rel in (("resstock","2025_release_1"),("comstock","2025_release_3")):
    for st in sys.argv[1:]:
        t=time.time()
        try:
            s = build_stock_table(prod, rel, "amy2018", st, ROOT)
        except Exception as e:
            print("ERR", prod, st, repr(e)[:600]); continue
        df = s.table
        df.to_parquet(OUT/f"{prod}_{st}.parquet")
        print(prod, st, df.shape, round(time.time()-t,1))
        if st=="DC":
            print([c for c in df.columns if not c.startswith("annual_energy")])
