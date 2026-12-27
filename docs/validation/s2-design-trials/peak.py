"""Leave-one-out on the hourly profiles (DC): how well does a match reproduce the peak hour of a building and of a group?"""
import numpy as np, pandas as pd, sys, time
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from loo import dist_fns,prep,LMG,D,E,A
from loo3 import SC
from microgrid.profiles import load_profiles
BL=pd.read_pickle(D+"blank.pkl"); COL="hourly_energy.electricity.total"
for prod in ("resstock","comstock"):
    df=prep(prod,["DC"]); ids=[str(m).replace("DC","",1) if prod=="comstock" else str(m) for m in df.model_id]
    H=load_profiles(ids,prod,"DC","/home/user/microgrid-data",columns=[COL]).values[COL].astype(np.float32)
    print(prod,H.shape,"annual check",float(np.median(H.sum(1)/df[E].to_numpy())))
    wts=LMG["5 states",prod]["weight"]; attrs=list(wts.index); f=dist_fns(df,attrs); m=BL[prod]
    Dm={a:f[a](df,df).astype(np.float32) for a in attrs}; w=df.weight.to_numpy(float); n=len(df); area=df.floor_area.to_numpy(float)
    rng=np.random.default_rng(3)
    for sc in ("all details","parcel record"):
        known=attrs if SC[prod][sc] is None else SC[prod][sc]
        S=np.array(sum(wts[a]*Dm[a] for a in known)+sum(wts[a]*m[a] for a in attrs if a not in known),np.float32); np.fill_diagonal(S,np.inf)
        kth=np.partition(S,19,axis=1)[:,19]; cand=S<=kth[:,None]+1e-7; P=cand*w[None,:]; P/=P.sum(1,keepdims=True); cum=P.cumsum(1)
        draw=(cum<rng.random(n)[:,None]).sum(1).clip(max=n-1); fz=area/area[draw] if prod=="comstock" else np.ones(n)
        pk_t=H.max(1); pk_d=H[draw].max(1)*fz
        e1=np.abs(pk_d/pk_t-1); hr=np.abs(((H[draw].argmax(1)%24)-(H.argmax(1)%24)+12)%24-12)
        eg=[];hg=[];cov=0;G=200
        for g in range(G):
            idx=rng.choice(n,100,replace=False); t=H[idx].sum(0); tp=t.max()
            pks=[]
            for r in range(40):
                d=(cum[idx]<rng.random(100)[:,None]).sum(1).clip(max=n-1); z=(area[idx]/area[d]) if prod=="comstock" else np.ones(100)
                p=(H[d]*z[:,None]).sum(0); pks.append(p.max())
                if r==0: eg.append(p.max()/tp-1); hg.append(abs(((p.argmax()%24)-(t.argmax()%24)+12)%24-12))
            lo,hi=np.quantile(pks,[.05,.95]); cov+=(lo<=tp<=hi)
        # expected-profile (blend) peak for groups: understatement check
        eb=[]
        for g in range(60):
            idx=rng.choice(n,10,replace=False); t=H[idx].sum(0).max()
            if prod=="comstock": blend=((P[idx]/area[None,:])@H)*area[idx][:,None]
            else: blend=P[idx]@H
            eb.append(blend.sum(0).max()/t-1)
        print(f"{prod} {sc}: one building peak kW median err {100*np.median(e1):.0f}%, 9 in 10 within {100*np.quantile(e1,.9):.0f}%, peak hour of day off by median {np.median(hr):.0f} h | 100 buildings: peak median err {100*np.median(np.abs(eg)):.1f}%, 9 in 10 within {100*np.quantile(np.abs(eg),.9):.1f}%, bias {100*np.mean(eg):+.1f}%, hour off median {np.median(hg):.0f} h, redraw range holds true peak {100*cov/G:.0f}% | 10 buildings: peak of blended profiles vs true {100*np.median(eb):+.0f}% (median)")
