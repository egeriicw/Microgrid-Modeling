"""How much higher is the peak of one unit model x N than of N different unit models? DC apartments (5+ units), lived in."""
import numpy as np, pandas as pd, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from loo import prep
from microgrid.profiles import load_profiles
COL="hourly_energy.electricity.total"
df=prep("resstock",["DC"]); df=df[df.building_use=="multifamily_5_plus"].reset_index(drop=True)
H=load_profiles([str(m) for m in df.model_id],"resstock","DC","/home/user/microgrid-data",columns=[COL]).values[COL]
w=df.weight.to_numpy(float); p=w/w.sum(); rng=np.random.default_rng(1); print("apartment models",len(df))
for n in (10,50,200):
    r=[]
    for _ in range(400):
        one=rng.choice(len(df),p=p); many=rng.choice(len(df),n,p=p)
        r.append((n*H[one].max())/H[many].sum(0).max())
    print(n,"units: peak of one model x N over peak of N different models: median %.2f, 5th-95th %.2f to %.2f"%(np.median(r),*np.quantile(r,[.05,.95])))
for nb in (1,5,20,100):
    r=[];a=[]
    for _ in range(200):
        ones=rng.choice(len(df),nb,p=p); many=rng.choice(len(df),nb*50,p=p)
        r.append((50*H[ones].sum(0)).max()/H[many].sum(0).max()); a.append(50*H[ones].sum()/H[many].sum())
    print(nb,"buildings of 50 units: peak ratio median %.2f (5th-95th %.2f to %.2f); annual ratio median %.2f (%.2f to %.2f)"%(np.median(r),*np.quantile(r,[.05,.95]),np.median(a),*np.quantile(a,[.05,.95])))
