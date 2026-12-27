"""Leave-one-out matching trial: each model is a pretend real building with some attributes hidden."""
import numpy as np, pandas as pd, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from weights import load,RES,COM,E,A,D,NUM
VORD=["before_1960","1960s","1970s","1980s","1990s","2000_or_later"]
LMG=pd.read_pickle(D+"lmg.pkl")
SCEN={"resstock":{"all details":None,"parcel record":["building_use","floor_area","vintage","stories","dwelling_units"],
                   "footprint + use":["building_use","floor_area","stories"],"use only":["building_use"],"nothing":[]},
      "comstock":{"all details":None,"parcel record":["building_use","floor_area","vintage","stories"],
                   "footprint + use":["building_use","floor_area","stories"],"use only":["building_use"],"footprint, no use":["floor_area","stories"],"nothing":[]}}
def dist_fns(pool,attrs):
    """per attribute: function (targets df, pool df) -> matrix of distances in 0..1, and the mean pool distance."""
    f={}
    for a in attrs:
        if a in NUM:
            lp=np.log(pool[a].astype(float).clip(lower=1)); s=max(np.quantile(lp,.95)-np.quantile(lp,.05),1e-9)
            f[a]=(lambda t,p,a=a,s=s: np.minimum(1,np.abs(np.log(t[a].astype(float).clip(lower=1)).to_numpy()[:,None]-np.log(p[a].astype(float).clip(lower=1)).to_numpy()[None,:])/s))
        elif a=="vintage":
            f[a]=(lambda t,p: np.abs(t.vintage.map(VORD.index).to_numpy()[:,None]-p.vintage.map(VORD.index).to_numpy()[None,:])/5)
        else:
            f[a]=(lambda t,p,a=a: (t[a].to_numpy()[:,None]!=p[a].to_numpy()[None,:]).astype(float))
    return f
def trial(prod,targets,pool,wts,K,rng,same_frame):
    attrs=list(wts.index); f=dist_fns(pool,attrs); w=pool.weight.to_numpy(float)
    Dm={a:f[a](targets,pool).astype(np.float32) for a in attrs}
    # mean pool distance per attribute (what a blank costs)
    samp=pool.sample(min(len(pool),1500),weights="weight",replace=True,random_state=1)
    m={a:float(f[a](samp,samp).mean()) for a in attrs}
    ye=pool[E].to_numpy(float); ya=pool[A].to_numpy(float); area=pool.floor_area.to_numpy(float)
    te=targets[E].to_numpy(float); ta=targets[A].to_numpy(float); tarea=targets.floor_area.to_numpy(float)
    rows=[]
    for sc,known in SCEN[prod].items():
        known=attrs if known is None else known
        S=sum(wts[a]*Dm[a] for a in known) if known else np.zeros((len(targets),len(pool)),np.float32)
        S=S+sum(wts[a]*m[a] for a in attrs if a not in known)
        if same_frame: np.fill_diagonal(S,np.inf)
        kth=np.partition(S,K-1,axis=1)[:,K-1]
        cand=S<=kth[:,None]+1e-9
        P=cand*w[None,:]; P/=P.sum(1,keepdims=True)
        score=(P*np.where(cand,S,0)).sum(1)
        ncand=cand.sum(1)
        draw=np.array([rng.choice(len(pool),p=P[i]) for i in range(len(targets))])
        if prod=="comstock":
            pe=(P*(ye/area)[None,:]).sum(1)*tarea; pa=(P*(ya/area)[None,:]).sum(1)*tarea
            de=ye[draw]/area[draw]*tarea; da=ya[draw]/area[draw]*tarea
        else:
            pe=P@ye; pa=P@ya; de=ye[draw]; da=ya[draw]
        rows.append(pd.DataFrame({"scenario":sc,"score":score,"ncand":ncand,"true_e":te,"exp_e":pe,"draw_e":de,"true_a":ta,"exp_a":pa,"draw_a":da,"w":targets.weight.to_numpy(float)}))
    return pd.concat(rows,ignore_index=True)
def summary(r,rng,by="scenario"):
    out=[]
    for k,g in r.groupby(by,sort=False,observed=True):
        d={by:k,"n":len(g),"score med":g.score.median()}
        for t,nm in (("e","elec"),("a","all fuels")):
            tr=g["true_"+t].to_numpy(); ok=tr>0
            d[f"{nm}: one building, median err %"]=100*np.median(np.abs(g["draw_"+t].to_numpy()[ok]/tr[ok]-1))
            d[f"{nm}: one building, 9 in 10 within %"]=100*np.quantile(np.abs(g["draw_"+t].to_numpy()[ok]/tr[ok]-1),.9)
            d[f"{nm}: expected value, median err %"]=100*np.median(np.abs(g["exp_"+t].to_numpy()[ok]/tr[ok]-1))
            for n in (10,100):
                if len(g)>=n:
                    e=[]
                    for _ in range(300):
                        i=rng.choice(len(g),n,replace=False); e.append(g["draw_"+t].to_numpy()[i].sum()/tr[i].sum()-1)
                    d[f"{nm}: total of {n}, median err %"]=100*np.median(np.abs(e)); d[f"{nm}: total of {n}, 9 in 10 within %"]=100*np.quantile(np.abs(e),.9)
            d[f"{nm}: total of all, err %"]=100*(np.sum(g.w*g["exp_"+t])/np.sum(g.w*tr)-1)
        out.append(d)
    return pd.DataFrame(out).set_index(by)
def prep(prod,states,county=None):
    df=load(prod,states,county)
    if prod=="resstock": df=df[df.tenure!="vacant"]
    return df[(df[E]>0)&(df[A]>0)].reset_index(drop=True)
if __name__=="__main__":
    pd.set_option("display.width",250); pd.set_option("display.max_columns",40)
    res={}
    for place,states,county in (("DC",["DC"],None),("Philadelphia",["PA"],"42101")):
        for prod in ("resstock","comstock"):
            df=prep(prod,states,county)
            data=LMG["5 states",prod]["weight"]; equal=pd.Series(1/len(data),index=data.index)
            for wn,wts in (("data",data),("equal",equal)):
                for K in (1,5,20,50):
                    if wn=="equal" and K!=20: continue
                    rng=np.random.default_rng(7)
                    r=trial(prod,df,df,wts,K,rng,True); res[place,prod,wn,K]=r
                    s=summary(r,np.random.default_rng(11))
                    print(f"\n## {place} {prod} weights={wn} K={K} models={len(df)}"); print(s.round(1).T.to_string())
    pd.to_pickle(res,D+"loo.pkl")
