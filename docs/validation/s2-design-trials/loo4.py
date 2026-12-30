"""Third trial: blank costs fixed from the five states; do the ranges hold the truth as often as they claim?"""
import numpy as np, pandas as pd, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from loo import dist_fns,prep,LMG,D,E,A
from loo3 import SC
pd.set_option("display.width",250); pd.set_option("display.max_columns",40)
S5=["DC","MD","PA","VA","OH"]
def wq(v,p,q):
    o=np.argsort(v); c=np.cumsum(p[o]); return v[o][min(np.searchsorted(c,q*c[-1]),len(v)-1)]
blank={}
for prod in ("resstock","comstock"):
    big=prep(prod,S5); wts=LMG["5 states",prod]["weight"]; attrs=list(wts.index)
    f=dist_fns(big,attrs); s1=big.sample(3000,weights="weight",replace=True,random_state=1); s2=big.sample(3000,weights="weight",replace=True,random_state=2)
    blank[prod]={a:float(f[a](s1,s2).mean()) for a in attrs}
    print(prod,"weights",wts.round(3).to_dict()); print(prod,"mean distance of two random buildings",{k:round(v,3) for k,v in blank[prod].items()})
    print(prod,"cost of a blank (weight x mean distance)",{k:round(v*wts[k],3) for k,v in blank[prod].items()}, "sum",round(sum(v*wts[k] for k,v in blank[prod].items()),3))
    sc={k:(attrs if v is None else v) for k,v in SC[prod].items()}
    print(prod,"score floor by scenario",{k:round(sum(blank[prod][a]*wts[a] for a in attrs if a not in v),3) for k,v in sc.items()})
pd.to_pickle(blank,D+"blank.pkl")
rng=np.random.default_rng(5)
for place,states,county in (("DC",["DC"],None),("Philadelphia",["PA"],"42101")):
    for prod in ("resstock","comstock"):
        df=prep(prod,states,county); wts=LMG["5 states",prod]["weight"]; attrs=list(wts.index); f=dist_fns(df,attrs)
        Dm={a:f[a](df,df).astype(np.float32) for a in attrs}; w=df.weight.to_numpy(float); n=len(df)
        y=df[E].to_numpy(float); area=df.floor_area.to_numpy(float)
        val=(y/area)[None,:]*area[:,None] if prod=="comstock" else np.broadcast_to(y[None,:],(n,n))
        for sc in ("all details","parcel record"):
            known=attrs if SC[prod][sc] is None else SC[prod][sc]
            S=sum(wts[a]*Dm[a] for a in known)+sum(wts[a]*blank[prod][a] for a in attrs if a not in known)
            S=np.array(S,np.float32); np.fill_diagonal(S,np.inf)
            for K in (5,20,50):
                kth=np.partition(S,K-1,axis=1)[:,K-1]; cand=S<=kth[:,None]+1e-7
                P=cand*w[None,:]; P/=P.sum(1,keepdims=True)
                inside=0; lo_=[]; 
                for i in range(n):
                    c=np.flatnonzero(cand[i]); lo=wq(val[i,c],P[i,c],.05); hi=wq(val[i,c],P[i,c],.95); inside+=(lo<=y[i]<=hi)
                # totals of 100: 200 groups, 200 redraws each
                cum=P.cumsum(1); cov=0; width=[]; G=200
                for g in range(G):
                    idx=rng.choice(n,100,replace=False); true=y[idx].sum()
                    u=rng.random((200,100)); tot=np.empty(200)
                    for r in range(200):
                        d=(cum[idx]<u[r][:,None]).sum(1).clip(max=n-1); tot[r]=val[idx,d].sum()
                    lo,hi=np.quantile(tot,[.05,.95]); cov+=(lo<=true<=hi); width.append((hi-lo)/2/np.median(tot))
                print(f"{place:12s} {prod} {sc:14s} K={K:2d}: one building's range holds its true electricity {100*inside/n:4.0f}% | total of 100: range holds truth {100*cov/G:4.0f}%, half-width {100*np.median(width):4.1f}%")
