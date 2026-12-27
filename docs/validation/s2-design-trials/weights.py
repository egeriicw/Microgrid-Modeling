"""How much each attribute explains of annual energy (log), per sector. Weighted least squares on dummies."""
import numpy as np, pandas as pd, sys
D="/tmp/claude-0/s/860392299053/scratchpad/s2-design/"
E="annual_energy.electricity.total"; A="annual_energy.all_fuels.total"
RES=["building_use","floor_area","vintage","stories","dwelling_units","heating_fuel","heating_system","cooling_system","water_heating_fuel","tenure"]
COM=["building_use","floor_area","vintage","stories","heating_fuel","heating_system","cooling_system","water_heating_fuel"]
NUM={"floor_area","stories","dwelling_units"}
def load(prod, states, county=None):
    fs=[]
    for s in states:
        df=pd.read_parquet(D+f"{prod}_{s}.parquet")
        if county: df=df[df.location_county==county]
        if prod=="comstock":
            w=df.groupby("model_id")["weight"].sum()
            df=df.drop_duplicates("model_id").copy(); df["weight"]=df.model_id.map(w).values
            df["model_id"]=s+df.model_id.astype(str)
        fs.append(df)
    df=pd.concat(fs,ignore_index=True)
    for c in df.columns:
        if str(df[c].dtype)=="category": df[c]=df[c].astype(str)
    return df
def bins(df,a):
    if a in NUM:
        x=np.log(df[a].astype(float).clip(lower=1))
        q=np.unique(np.quantile(x,np.linspace(0,1,9)))
        if len(q)<3: return x.round(2).astype(str)
        return pd.cut(x,q,include_lowest=True,duplicates="drop").astype(str)
    return df[a].astype(str)
def r2(df,attrs,y,w):
    if not attrs: return 0.0
    X=pd.get_dummies(pd.DataFrame({a:bins(df,a) for a in attrs}),drop_first=True).to_numpy(float)
    X=np.column_stack([np.ones(len(df)),X]); sw=np.sqrt(w)
    b,*_=np.linalg.lstsq(X*sw[:,None],y*sw,rcond=None)
    res=y-X@b; ybar=np.average(y,weights=w)
    return 1-np.sum(w*res**2)/np.sum(w*(y-ybar)**2)
def run(label,prod,states,county=None):
    df=load(prod,states,county); attrs=RES if prod=="resstock" else COM
    if prod=="resstock":
        df=df[df.tenure!="vacant"] if "--occupied" in sys.argv else df
        targets={"elec per home":df[E],"all fuels per home":df[A]}
    else:
        targets={"elec per ft2":df[E]/df.floor_area,"all fuels per ft2":df[A]/df.floor_area}
    w=df.weight.to_numpy(float)
    rows=[]
    for tn,t in targets.items():
        ok=(t>0).to_numpy(); d=df[ok]; y=np.log(t[ok].to_numpy(float)); ww=w[ok]
        full=r2(d,attrs,y,ww)
        for a in attrs:
            rows.append((tn,a,r2(d,[a],y,ww),full-r2(d,[x for x in attrs if x!=a],y,ww)))
        rows.append((tn,"ALL",full,np.nan))
    out=pd.DataFrame(rows,columns=["target","attr","alone","drop_one"])
    t=out.pivot(index="attr",columns="target",values=["alone","drop_one"]).round(3)
    print(f"\n## {label}: {len(df)} models"); print(t.to_string())
    return out
if __name__=="__main__":
    S=["DC","MD","PA","VA","OH"]
    res={}
    for prod in ("resstock","comstock"):
        res[prod,"5 states"]=run(f"{prod} five states",prod,S)
        res[prod,"DC"]=run(f"{prod} DC",prod,["DC"])
        res[prod,"Phila"]=run(f"{prod} Philadelphia",prod,["PA"],"42101")
    pd.to_pickle(res,D+"weights.pkl")
    # joint heating (fuel+system) drop, occupied homes
    for label,states,county in (("5 states",S,None),("DC",["DC"],None),("Phila",["PA"],"42101")):
        for prod in ("resstock","comstock"):
            df=load(prod,states,county); attrs=RES if prod=="resstock" else COM
            if prod=="resstock": df=df[df.tenure!="vacant"]
            for tn,t in (("elec",df[E]),("all",df[A])):
                if prod=="comstock": t=t/df.floor_area
                ok=(t>0).to_numpy(); d=df[ok]; y=np.log(t[ok].to_numpy(float)); w=d.weight.to_numpy(float)
                full=r2(d,attrs,y,w); noheat=r2(d,[a for a in attrs if not a.startswith("heating")],y,w)
                print(label,prod,tn,"full",round(full,3),"drop both heating",round(full-noheat,3))
