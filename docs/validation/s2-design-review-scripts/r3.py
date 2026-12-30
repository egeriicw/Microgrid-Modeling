from core import *; import itertools, math, warnings; warnings.filterwarnings("ignore")
from microgrid.profiles import load_profiles
def bins(d,a,k):
    if a in NUM:
        x=lg(d,a); q=np.unique(np.quantile(x,np.linspace(0,1,k+1)))
        return np.searchsorted(q[1:-1],x,side="left") if len(q)>2 else np.zeros(len(d),int)
    return pd.factorize(d[a])[0]
def shap(p,d,y,w,k=8):
    at=list(W[p]); B=[]
    for a in at:
        z=pd.get_dummies(bins(d,a,k),drop_first=True).to_numpy(float); B.append(z)
    X=np.column_stack([np.ones(len(d))]+B); ix=[];s=1
    for b in B: ix.append(list(range(s,s+b.shape[1]))); s+=b.shape[1]
    Gm=(X*w[:,None]).T@X; g=(X*w[:,None]).T@y; yy=(w*y*y).sum(); tot=(w*(y-np.average(y,weights=w))**2).sum(); n=len(at); v={}
    for m in range(2**n):
        c=[0]+sum((ix[i] for i in range(n) if m>>i&1),[]); b=np.linalg.lstsq(Gm[np.ix_(c,c)],g[c],rcond=None)[0]; v[m]=1-(yy-b@g[c])/tot
    sh=np.zeros(n)
    for i in range(n):
        for m in range(2**n):
            if not m>>i&1: z=bin(m).count("1"); sh[i]+=math.factorial(z)*math.factorial(n-z-1)/math.factorial(n)*(v[m|1<<i]-v[m])
    return pd.Series(sh/sh.sum(),at),v[2**n-1]
def tgt(p,d,c):
    t=d[c].to_numpy(float); return t/d.floor_area.to_numpy(float) if p=="comstock" else t
def one(p,d,c,k=8,unw=False):
    t=tgt(p,d,c); ok=t>0; return shap(p,d[ok],np.log(t[ok]),np.ones(ok.sum()) if unw else d.weight.to_numpy(float)[ok],k)
for p in W:
    res={};f=five(p)
    s=[one(p,f,c)[0] for c in(E,A)]; res["design(avg E,A)"]=sum(s)/2; res["elec"]=s[0]; res["all"]=s[1]; res["gas"],r=one(p,f,G); print(p,"gas R2",round(r,2))
    res["unwtd"]=(one(p,f,E,unw=True)[0]+one(p,f,A,unw=True)[0])/2
    for k in(4,20): res[f"{k} bands"]=(one(p,f,E,k)[0]+one(p,f,A,k)[0])/2
    for st in("DC","MD","PA","VA","OH"):
        d=models(p,st); res[st]=(one(p,d,E)[0]+one(p,d,A)[0])/2
    d=models(p,"DC"); H=load_profiles([str(m) for m in d.model_id],p,"DC",__import__("pathlib").Path("/home/user/microgrid-data"),columns=["hourly_energy.electricity.total"]).values["hourly_energy.electricity.total"]
    np.save(Q+f"H_{p}.npy",H.astype(np.float32)); d["pk"]=H.max(1); res["DC peak"],r=one(p,d,"pk"); print("peak R2",round(r,2),"annual check",np.median(H.sum(1)/d[E]))
    rng=np.random.default_rng(0); bs=[]
    for b in range(30):
        i=rng.choice(len(f),len(f)); x=f.iloc[i]; bs.append((one(p,x,E)[0]+one(p,x,A)[0])/2)
    res["boot sd"]=pd.concat(bs,axis=1).std(axis=1)
    if p=="comstock":
        # intensity target vs total target
        g=f.copy(); t=g[E].to_numpy(float); res["elec TOTAL kWh"]=shap(p,g,np.log(t),g.weight.to_numpy(float))[0]
    print(p);print(pd.DataFrame(res).round(3).to_string(),flush=True)
