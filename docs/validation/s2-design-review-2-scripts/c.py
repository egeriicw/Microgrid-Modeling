"""Second review: own implementation from sections 5.1 to 5.6 of the revised text."""
import numpy as np, pandas as pd, warnings; warnings.filterwarnings("ignore")
Q="/tmp/claude-0/s/860392299053/scratchpad/qa-s2-design-2/"
E="annual_energy.electricity.total";G="annual_energy.natural_gas.total";A="annual_energy.all_fuels.total"
W={"resstock":dict(floor_area=.24,building_use=.17,heating_fuel=.15,heating_system=.12,dwelling_units=.08,water_heating_fuel=.08,cooling_system=.07,vintage=.04,stories=.04),
"comstock":dict(floor_area=.10,building_use=.80,heating_fuel=.025,heating_system=.03,water_heating_fuel=.013,cooling_system=.013,vintage=.012,stories=.010)}
B={"resstock":dict(floor_area=.085,building_use=.102,heating_fuel=.091,heating_system=.074,dwelling_units=.026,water_heating_fuel=.045,cooling_system=.046,vintage=.016,stories=.016),
"comstock":dict(floor_area=.027,building_use=.630,heating_fuel=.012,heating_system=.018,water_heating_fuel=.007,cooling_system=.004,vintage=.005,stories=.002)}
PL={"DC":("DC",None),"Phila":("PA","42101"),"Rich":("VA","51760"),"Alex":("VA","51510"),"Cuy":("OH","39035"),"MD":("MD",None)}
P4=["building_use","floor_area","vintage","stories","dwelling_units"]
SC={"all":None,"parcel+fuel":P4+["heating_fuel"],"parcel":P4,"fp+use":["building_use","floor_area","stories"],"use":["building_use"],"fp":["floor_area","stories"],"none":[]}
V=["before_1960","1960s","1970s","1980s","1990s","2000_or_later"]; NUM=("floor_area","stories","dwelling_units")
def mods(p,st,co=None,vac=False):
    d=pd.read_parquet(Q+f"{p}_{st}.parquet")
    if co: d=d[d.location_county.astype(str)==co]
    d=d.copy(); d["weight"]=d.weight.astype(float)
    for c in W[p]:
        if c not in NUM: d[c]=d[c].astype(object).where(d[c].notna(),"none").astype(str)
    if p=="comstock": d["weight"]=d.groupby("model_id").weight.transform("sum"); d=d.drop_duplicates("model_id")
    elif not vac: d=d[d.tenure.astype(str)!="vacant"]
    return d[(d[E]>0)&(d[A]>0)].reset_index(drop=True)
L=lambda d,a:np.log(np.maximum(d[a].to_numpy(float),1))
_s={}
def spread(p):
    if p not in _s:
        f=pd.concat([mods(p,s) for s in("DC","MD","PA","VA","OH")]); _s[p]={a:np.subtract(*np.quantile(L(f,a),[.95,.05])) for a in W[p] if a in NUM}
    return _s[p]
def d1(p,t,m,a):
    if a in NUM: return np.minimum(1,abs(L(t,a)[:,None]-L(m,a)[None])/spread(p)[a]).astype("f4")
    if a=="vintage": f=lambda d:d[a].map(V.index).to_numpy(); return (abs(f(t)[:,None]-f(m)[None])/5).astype("f4")
    return (t[a].to_numpy()[:,None]!=m[a].to_numpy()[None]).astype("f4")
def score(p,t,m,known,loo=False):
    k=list(W[p]) if known is None else known
    S=np.zeros((len(t),len(m)),"f4")
    for a,w in W[p].items(): S+=np.float32(w)*d1(p,t,m,a) if a in k else np.float32(B[p][a])
    if loo: np.fill_diagonal(S,np.inf)
    return S
def cand(S,w,K=20):
    c=S<=np.partition(S,K-1,1)[:,K-1:K]+1e-6; P=c*w; return P/P.sum(1,keepdims=True),c
def vals(p,t,m,y,known):
    if p=="comstock" and (known is None or "floor_area" in known): return (y/m.floor_area.to_numpy(float))[None]*t.floor_area.to_numpy(float)[:,None]
    return np.broadcast_to(y,(len(t),len(m)))
def wq(v,p,q): o=np.argsort(v);c=np.cumsum(p[o]);return v[o][min(np.searchsorted(c,q*c[-1]),len(v)-1)]
