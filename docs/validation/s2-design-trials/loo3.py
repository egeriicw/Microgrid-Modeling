"""Second trial: fixed commercial scaling when area is unknown, more scenarios, random blanks, scaling options, wider pools."""
import numpy as np, pandas as pd, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
import loo
from loo import dist_fns,prep,LMG,D,E,A
pd.set_option("display.width",250); pd.set_option("display.max_columns",40)
HEAT=["heating_fuel","heating_system"]
SC={"resstock":{"all details":None,
  "parcel record + heating fuel":["building_use","floor_area","vintage","stories","dwelling_units","heating_fuel"],
  "parcel record":["building_use","floor_area","vintage","stories","dwelling_units"],
  "footprint + use":["building_use","floor_area","stories"],"use only":["building_use"],"nothing":[]},
 "comstock":{"all details":None,"parcel record":["building_use","floor_area","vintage","stories"],
  "footprint + use":["building_use","floor_area","stories"],"use only":["building_use"],"footprint, no use":["floor_area","stories"],"nothing":[]}}
def run(prod,targets,pool,wts,K,seed,same,scen,scale="auto",exclude_ids=None,randblank=0):
    rng=np.random.default_rng(seed)
    attrs=list(wts.index); f=dist_fns(pool,attrs); w=pool.weight.to_numpy(float)
    Dm={a:f[a](targets,pool).astype(np.float32) for a in attrs}
    samp=pool.sample(min(len(pool),1500),weights="weight",replace=True,random_state=1)
    m={a:float(f[a](samp,samp).mean()) for a in attrs}
    ye=pool[E].to_numpy(float); ya=pool[A].to_numpy(float); area=pool.floor_area.to_numpy(float)
    te=targets[E].to_numpy(float); ta=targets[A].to_numpy(float); tarea=targets.floor_area.to_numpy(float)
    rows=[]; n=len(targets)
    items=list(scen.items())+[(f"random blanks {i}",("rand",)) for i in range(randblank)]
    for sc,known in items:
        if known==("rand",):
            mask={a:rng.random(n)<0.5 for a in attrs}   # True = known
            S=sum(wts[a]*np.where(mask[a][:,None],Dm[a],m[a]) for a in attrs)
            area_known=mask["floor_area"]; sc="random blanks"
        else:
            known=attrs if known is None else known
            S=(sum(wts[a]*Dm[a] for a in known) if known else np.zeros((n,len(pool)),np.float32))+sum(wts[a]*m[a] for a in attrs if a not in known)
            area_known=np.full(n,"floor_area" in known)
        S=np.array(S,dtype=np.float32)
        if same: np.fill_diagonal(S,np.inf)
        kth=np.partition(S,K-1,axis=1)[:,K-1]
        cand=S<=kth[:,None]+1e-7
        P=cand*w[None,:]; P/=P.sum(1,keepdims=True)
        score=(P*np.where(cand,S,0)).sum(1); best=S.min(1)
        cum=P.cumsum(1); draw=(cum<rng.random(n)[:,None]).sum(1).clip(max=len(pool)-1)
        do_scale=(prod=="comstock") if scale=="auto" else scale
        if do_scale:
            sc_exp=np.where(area_known,(P*(ye/area)[None,:]).sum(1)*tarea,P@ye); sa_exp=np.where(area_known,(P*(ya/area)[None,:]).sum(1)*tarea,P@ya)
            f_=np.where(area_known,tarea/area[draw],1.0); de=ye[draw]*f_; da=ya[draw]*f_
        else:
            sc_exp=P@ye; sa_exp=P@ya; de=ye[draw]; da=ya[draw]
        rows.append(pd.DataFrame({"scenario":sc,"score":score,"best":best,"ncand":cand.sum(1),"true_e":te,"exp_e":sc_exp,"draw_e":de,"true_a":ta,"exp_a":sa_exp,"draw_a":da,"w":targets.weight.to_numpy(float)}))
    return pd.concat(rows,ignore_index=True)
keep=["n","score med","elec: one building, median err %","elec: one building, 9 in 10 within %","elec: expected value, median err %","elec: total of 10, median err %","elec: total of 100, median err %","elec: total of 100, 9 in 10 within %","elec: total of all, err %","all fuels: one building, median err %","all fuels: total of 100, median err %","all fuels: total of all, err %"]
def show(title,r,by="scenario",cols=keep):
    s=loo.summary(r,np.random.default_rng(11),by=by)
    print(f"\n## {title}"); print(s[[c for c in cols if c in s]].round(2).T.to_string() if by=="scenario" else s[[c for c in cols if c in s]].round(1).to_string())
if __name__=="__main__":
    res={}
    for place,states,county in (("DC",["DC"],None),("Philadelphia",["PA"],"42101")):
        for prod in ("resstock","comstock"):
            df=prep(prod,states,county); wts=LMG["5 states",prod]["weight"]
            r=run(prod,df,df,wts,5,7,True,SC[prod],randblank=4); res[place,prod]=r
            show(f"{place} {prod} K=5 data weights, {len(df)} models",r[r.scenario!="random blanks"])
            # error against score: all scenarios with random blanks pooled
            edges=[0,.01,.02,.03,.05,.075,.1,.15,.2,.25,.3,.35,.4,.5,.6,.7,1.01]
            r2=r.copy(); r2["score band"]=pd.cut(r2.score,edges,right=False)
            show(f"{place} {prod}: error by score (all scenarios and random blanks pooled)",r2,by="score band",cols=["n","elec: one building, median err %","elec: one building, 9 in 10 within %","elec: total of 100, median err %","elec: total of 100, 9 in 10 within %","all fuels: one building, median err %","all fuels: total of 100, median err %"])
            print(r.groupby("scenario",sort=False).score.describe(percentiles=[.05,.5,.95]).round(3)[["5%","50%","95%","max"]].to_string())
            # scaling option
            alt=run(prod,df,df,wts,5,7,True,{k:v for k,v in SC[prod].items() if k in("all details","parcel record")},scale=(prod!="comstock"))
            show(f"{place} {prod} OTHER scaling rule ({'scaled by floor area' if prod=='resstock' else 'not scaled'})",alt)
    pd.to_pickle(res,D+"loo3.pkl")
    # wider pools, Philadelphia targets
    for prod in ("resstock","comstock"):
        ph=prep(prod,["PA"],"42101"); pa=prep(prod,["PA"]); wts=LMG["5 states",prod]["weight"]
        rest=pa[~pa.model_id.isin(ph.model_id)] if prod=="resstock" else pa
        if prod=="comstock":
            # state pool holds the same models with state-wide weights; leave the target's own model out
            idx={m:i for i,m in enumerate(pa.model_id)}
        sc={k:v for k,v in SC[prod].items() if k in("all details","parcel record","use only")}
        if prod=="resstock":
            r=run(prod,ph,rest,wts,5,7,False,sc); show(f"Philadelphia homes matched to the REST of Pennsylvania ({len(rest)} models)",r)
            both=pd.concat([ph,rest],ignore_index=True)
            r=run(prod,ph,both,wts,5,7,True,sc); show(f"Philadelphia homes matched to ALL of Pennsylvania ({len(both)} models)",r)
        else:
            order=pd.concat([ph[["model_id"]].merge(pa,on="model_id",how="left"),pa[~pa.model_id.isin(ph.model_id)]],ignore_index=True)
            r=run(prod,ph,order,wts,5,7,True,sc); show(f"Philadelphia commercial matched to ALL of Pennsylvania ({len(order)} models)",r)
