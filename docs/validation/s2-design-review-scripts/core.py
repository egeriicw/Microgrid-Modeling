"""Own implementation, written from the design text (sections 5.1-5.6), not from the author's scripts."""
import numpy as np, pandas as pd
Q="/tmp/claude-0/s/860392299053/scratchpad/qa-s2-design/"
E="annual_energy.electricity.total";G="annual_energy.natural_gas.total";A="annual_energy.all_fuels.total"
RW=dict(floor_area=.241,building_use=.174,heating_fuel=.151,heating_system=.121,dwelling_units=.082,water_heating_fuel=.08,cooling_system=.072,vintage=.039,stories=.039)
CW=dict(building_use=.80,floor_area=.097,heating_system=.032,heating_fuel=.025,water_heating_fuel=.013,cooling_system=.013,vintage=.012,stories=.010)
W={"resstock":RW,"comstock":CW}
VORD=["before_1960","1960s","1970s","1980s","1990s","2000_or_later"];NUM=("floor_area","stories","dwelling_units")
PL={"DC":("DC",None),"Phila":("PA","42101"),"Richmond":("VA","51760"),"Alexandria":("VA","51510"),"Cuyahoga":("OH","39035"),"MD":("MD",None)}
def raw(p,st,county=None):
    d=pd.read_parquet(Q+f"{p}_{st}.parquet")
    for c in d.columns:
        if str(d[c].dtype) in("category","string","str","object"): d[c]=d[c].astype(object).where(d[c].notna(),"none")
    d["weight"]=d.weight.astype(float)
    return d if county is None else d[d.location_county==county].copy()
def models(p,st,county=None,vacant=False):
    d=raw(p,st,county)
    if p=="comstock":
        w=d.groupby("model_id").weight.sum(); d=d.drop_duplicates("model_id").copy(); d["weight"]=d.model_id.map(w)
    elif not vacant: d=d[d.tenure!="vacant"]
    return d[(d[E]>0)&(d[A]>0)].reset_index(drop=True)
_five={}
def five(p):
    if p not in _five: _five[p]=pd.concat([models(p,s) for s in("DC","MD","PA","VA","OH")],ignore_index=True)
    return _five[p]
def lg(d,a): return np.log(d[a].astype(float).clip(lower=1).to_numpy())
def spreads(p):
    f=five(p); return {a:np.quantile(lg(f,a),.95)-np.quantile(lg(f,a),.05) for a in W[p] if a in NUM}
def dist(t,p,a,sp):
    if a in NUM: return np.minimum(1,np.abs(lg(t,a)[:,None]-lg(p,a)[None,:])/sp[a]).astype(np.float32)
    if a=="vintage":
        i={v:k for k,v in enumerate(VORD)}; return (np.abs(t[a].map(i).to_numpy()[:,None]-p[a].map(i).to_numpy()[None,:])/5).astype(np.float32)
    return (t[a].to_numpy()[:,None]!=p[a].to_numpy()[None,:]).astype(np.float32)
def blanks(p,sp,seed=0,n=3000):
    f=five(p); r=np.random.default_rng(seed); q=f.weight.to_numpy()/f.weight.sum()
    a_=f.iloc[r.choice(len(f),n,p=q)]; b_=f.iloc[r.choice(len(f),n,p=q)]
    return {a:float(dist(a_,b_,a,sp).mean()) for a in W[p]}
PARC=["building_use","floor_area","vintage","stories","dwelling_units"]
SC={"resstock":{"all":list(RW),"parcel+fuel":PARC+["heating_fuel"],"parcel":PARC,"footprint+use":["building_use","floor_area","stories"],"use only":["building_use"],"nothing":[]},
    "comstock":{"all":list(CW),"parcel":PARC[:4],"footprint+use":["building_use","floor_area","stories"],"use only":["building_use"],"footprint no use":["floor_area","stories"],"nothing":[]}}
def match(S,w,K):
    """S score matrix -> chances. ties with the Kth all kept."""
    K=min(K,int(np.isfinite(S).sum(1).min())); kth=np.partition(S,K-1,axis=1)[:,K-1]
    c=S<=kth[:,None]+1e-6; P=c*w[None,:]; P=P/P.sum(1,keepdims=True); return P,c
def drawn(P,rng): 
    c=P.cumsum(1); return np.minimum((c<rng.random(len(P))[:,None]).sum(1),P.shape[1]-1)
class Trial:
    def __init__(s,p,df,wts=None,sp=None):
        s.p=p;s.df=df;s.w=df.weight.to_numpy(float);s.wt=wts or W[p];s.sp=sp or spreads(p);s.bl=blanks(p,s.sp)
        s.D={a:dist(df,df,a,s.sp) for a in s.wt}; s.area=df.floor_area.to_numpy(float)
    def score(s,known):
        S=np.zeros((len(s.df),)*2,np.float32)
        for a in s.wt: S+=np.float32(s.wt[a])*(s.D[a] if a in known else np.float32(s.bl[a]))
        np.fill_diagonal(S,np.inf); return S
    def size(s,known): return s.p=="comstock" and "floor_area" in known
    def val(s,y,known):
        """value of model j used for building i"""
        return (y/s.area)[None,:]*s.area[:,None] if s.size(known) else np.broadcast_to(y,(len(y),)*2)
def grp(true,est,rng,n,reps=600,q=None):
    e=np.array([(lambda i:est[i].sum()/true[i].sum()-1)(rng.choice(len(true),n,replace=q is not None,p=q)) for _ in range(reps)])
    return e
