import numpy as np, pandas as pd, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from loo import summary,D
pd.set_option("display.width",250); pd.set_option("display.max_columns",40)
res=pd.read_pickle(D+"loo.pkl")
keep=["score med","elec: one building, median err %","elec: one building, 9 in 10 within %","elec: expected value, median err %","elec: total of 10, median err %","elec: total of 100, median err %","elec: total of 100, 9 in 10 within %","all fuels: one building, median err %","all fuels: total of 100, median err %"]
for (place,prod,wn,K),r in res.items():
    if (wn,K) in (("data",5),("equal",20),("data",20),("data",1)) and not (place=="DC" and prod=="resstock" and wn=="data"):
        s=summary(r,np.random.default_rng(11))
        print(f"\n## {place} {prod} weights={wn} K={K}"); print(s[keep].round(2).T.to_string())
# error against score, pooled over scenarios, K=5 data weights
edges=[0,.02,.05,.1,.15,.2,.3,.4,.5,.6,1.01]
for prod in ("resstock","comstock"):
    for place in ("DC","Philadelphia"):
        r=res[place,prod,"data",5].copy(); r["bin"]=pd.cut(r.score,edges,right=False)
        s=summary(r,np.random.default_rng(11),by="bin")
        print(f"\n## error by score: {place} {prod} K=5"); print(s[["n"]+keep[1:]].round(1).to_string())
        print(r.groupby("scenario",sort=False).score.describe(percentiles=[.05,.5,.95]).round(3).to_string())
