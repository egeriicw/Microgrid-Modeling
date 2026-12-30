from pathlib import Path
from microgrid.stock import build_stock_table
O=Path("/tmp/claude-0/s/860392299053/scratchpad/qa-s2-design-2")
for p,r in (("resstock","2025_release_1"),("comstock","2025_release_3")):
    for s in ("DC","MD","PA","VA","OH"):
        d=build_stock_table(p,r,"amy2018",s,Path("/home/user/microgrid-data")).table; d.to_parquet(O/f"{p}_{s}.parquet"); print(p,s,d.shape,flush=True)
print(list(d.columns))
