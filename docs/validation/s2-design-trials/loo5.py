"""Final trial: fixed blank costs, 20 candidates, proposed grades, five places. Also vacancy figures and a speed test."""
import numpy as np, pandas as pd, sys, time
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
import loo
from loo import dist_fns,prep,LMG,D,E,A
from loo3 import SC
from weights import load
pd.set_option("display.width",250); pd.set_option("display.max_columns",40)
BL=pd.read_pickle(D+"blank.pkl")
GR={"resstock":(0.10,0.33),"comstock":(0.03,0.06)}
def run(prod,df,K,seed,randblank=4):
    rng=np.random.default_rng(seed); wts=LMG["5 states",prod]["weight"]; attrs=list(wts.index); f=dist_fns(df,attrs); m=BL[prod]
    Dm={a:f[a](df,df).astype(np.float32) for a in attrs}; w=df.weight.to_numpy(float); n=len(df)
    ye=df[E].to_numpy(float); ya=df[A].to_numpy(float); area=df.floor_area.to_numpy(float); rows=[]
    items=list(SC[prod].items())+[("random blanks",("rand",))]*randblank
    for sc,known in items:
        if known==("rand",): mask={a:rng.random(n)<0.5 for a in attrs}
        else:
            known=attrs if known is None else known; mask={a:np.full(n,a in known) for a in attrs}
        S=np.array(sum(wts[a]*np.where(mask[a][:,None],Dm[a],m[a]) for a in attrs),np.float32); np.fill_diagonal(S,np.inf)
        kth=np.partition(S,K-1,axis=1)[:,K-1]; cand=S<=kth[:,None]+1e-7
        P=cand*w[None,:]; P/=P.sum(1,keepdims=True); score=(P*np.where(cand,S,0)).sum(1)
        draw=(P.cumsum(1)<rng.random(n)[:,None]).sum(1).clip(max=n-1)
        ak=mask["floor_area"]; uk=mask["building_use"]
        if prod=="comstock":
            fz=np.where(ak,area/area[draw],1.0); de=ye[draw]*fz; da=ya[draw]*fz
            pe=np.where(ak,(P*(ye/area)[None,:]).sum(1)*area,P@ye); pa=np.where(ak,(P*(ya/area)[None,:]).sum(1)*area,P@ya)
        else: de=ye[draw]; da=ya[draw]; pe=P@ye; pa=P@ya
        lo,hi=GR[prod]; grade=np.where(score<lo,"1 close",np.where(score<hi,"2 fair","3 loose")).astype(object)
        if prod=="comstock": grade[~ak|~uk]="3 loose"
        rows.append(pd.DataFrame({"scenario":sc,"grade":grade,"score":score,"true_e":ye,"exp_e":pe,"draw_e":de,"true_a":ya,"exp_a":pa,"draw_a":da,"w":w}))
    return pd.concat(rows,ignore_index=True)
cols=["n","elec: one building, median err %","elec: one building, 9 in 10 within %","elec: total of 10, median err %","elec: total of 100, median err %","elec: total of 100, 9 in 10 within %","all fuels: one building, median err %","all fuels: total of 100, median err %"]
short=["n","elec 1: median","elec 1: 9 in 10","elec 10: median","elec 100: median","elec 100: 9 in 10","all fuels 1: median","all fuels 100: median"]
allr=[]
for place,st,county in (("DC","DC",None),("Philadelphia","PA","42101"),("Richmond","VA","51760"),("Alexandria","VA","51510"),("Cuyahoga","OH","39035")):
    for prod in ("resstock","comstock"):
        df=prep(prod,[st],county); r=run(prod,df,20,7); r["place"]=place; r["prod"]=prod; allr.append(r)
        s=loo.summary(r,np.random.default_rng(11),by="grade").sort_index()[cols]; s.columns=short
        print(f"\n## {place} {prod} ({len(df)} models), by grade"); print(s.round(1).to_string())
        if place in("DC","Philadelphia"):
            s=loo.summary(r[r.scenario!="random blanks"],np.random.default_rng(11),by="scenario")[["score med"]+cols]; s.columns=["score"]+short
            print(s.round(3).to_string())
            print(pd.crosstab(r.scenario,r.grade).to_string())
pd.to_pickle(pd.concat(allr),D+"loo5.pkl")
# vacancy
print("\n## vacant homes")
for place,st,county in (("DC","DC",None),("Philadelphia","PA","42101"),("Cuyahoga","OH","39035")):
    df=load("resstock",[st],county); v=df.tenure=="vacant"; w=df.weight
    for mf,g in (("all",df),("apartments 5+",df[df.building_use=="multifamily_5_plus"])):
        vv=g.tenure=="vacant"; avg=lambda c,k: np.average(g.loc[k,c],weights=g.loc[k,"weight"])
        print(place,mf,"share vacant %.1f%%"%(100*g.weight[vv].sum()/g.weight.sum()),"vacant/occupied elec %.2f"%(avg(E,vv)/avg(E,~vv)),"all fuels %.2f"%(avg(A,vv)/avg(A,~vv)))
# speed: 200,000 buildings against 2,416 models, 9 attributes, in chunks; and grouped by identical details
df=prep("resstock",["PA"],"42101"); wts=LMG["5 states","resstock"]["weight"]; attrs=list(wts.index)
big=df.sample(200_000,replace=True,random_state=3).reset_index(drop=True)
t=time.time(); f=dist_fns(df,attrs); n=0
for s in range(0,len(big),4000):
    ch=big.iloc[s:s+4000]; S=np.zeros((len(ch),len(df)),np.float32)
    for a in attrs: S+=np.float32(wts[a])*f[a](ch,df).astype(np.float32)
    idx=np.argpartition(S,20,axis=1)[:,:20]; n+=len(idx)
print("\nspeed: 200,000 buildings one by one: %.0f s"%(time.time()-t))
t=time.time(); g=big.groupby(attrs,observed=True).size(); print("distinct detail sets:",len(g),"grouping took %.1f s"%(time.time()-t))
