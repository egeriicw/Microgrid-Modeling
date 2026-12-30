import time
from microgrid.stock import build_stock_table
import pandas as pd
Q="/tmp/claude-0/s/860392299053/scratchpad/qa-s2-design/"; D="/tmp/claude-0/s/860392299053/scratchpad/s2-design/"
for p,r in (("resstock","2025_release_1"),("comstock","2025_release_3")):
    for st in ("DC","MD","PA","VA","OH"):
        t=time.time(); s=build_stock_table(p,r,"amy2018",st,"/home/user/microgrid-data" if False else __import__("pathlib").Path("/home/user/microgrid-data"))
        d=s if isinstance(s,pd.DataFrame) else getattr(s,"table",None)
        keep=[c for c in d.columns if not c.endswith("__estimated")]
        d=d[keep]; d.to_parquet(Q+f"{p}_{st}.parquet")
        o=pd.read_parquet(D+f"{p}_{st}.parquet")
        e="annual_energy.electricity.total"
        print(p,st,d.shape,len(o),float((d[e]*d.weight).sum()),float((o[e]*o.weight).sum()),round(time.time()-t))
