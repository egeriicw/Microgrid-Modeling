"""Shapley (LMG) share of explained variance per attribute: average gain in R2 over all orders of adding attributes."""
import numpy as np, pandas as pd, itertools, math, sys
sys.path.insert(0,"/tmp/claude-0/s/860392299053/scratchpad/s2-design")
from weights import load,bins,RES,COM,E,A,D
def lmg(d,attrs,y,w):
    blocks=[pd.get_dummies(bins(d,a),drop_first=True).to_numpy(float) for a in attrs]
    X=np.column_stack([np.ones(len(d))]+blocks); idx=[]; p=1
    for b in blocks: idx.append(np.arange(p,p+b.shape[1])); p+=b.shape[1]
    G=(X*w[:,None]).T@X; g=(X*w[:,None]).T@y; tot=np.sum(w*(y-np.average(y,weights=w))**2); yy=np.sum(w*y*y)
    def R(sub):
        cols=np.concatenate([[0]]+[idx[i] for i in sub]).astype(int)
        b=np.linalg.lstsq(G[np.ix_(cols,cols)],g[cols],rcond=None)[0]
        return 1-(yy-b@g[cols])/tot
    n=len(attrs); val={}
    for k in range(n+1):
        for sub in itertools.combinations(range(n),k): val[sub]=R(sub)
    sh=np.zeros(n)
    for i in range(n):
        others=[j for j in range(n) if j!=i]
        for k in range(n):
            c=math.factorial(k)*math.factorial(n-k-1)/math.factorial(n)
            for sub in itertools.combinations(others,k):
                sh[i]+=c*(val[tuple(sorted(sub+(i,)))]-val[sub])
    return sh,val[tuple(range(n))]
S=["DC","MD","PA","VA","OH"]; out={}
for label,states,county in (("5 states",S,None),("DC",["DC"],None),("Phila",["PA"],"42101")):
    for prod in ("resstock","comstock"):
        df=load(prod,states,county); attrs=[a for a in (RES if prod=="resstock" else COM) if a!="tenure"]
        if prod=="resstock": df=df[df.tenure!="vacant"]
        cols={}
        for tn,t in (("elec",df[E]),("all",df[A])):
            if prod=="comstock": t=t/df.floor_area
            ok=(t>0).to_numpy(); d=df[ok]; y=np.log(t[ok].to_numpy(float)); w=d.weight.to_numpy(float)
            sh,full=lmg(d,attrs,y,w); cols[tn+" share"]=sh/sh.sum(); cols[tn+" R2"]=sh
            print(label,prod,tn,"R2 all",round(full,3),"n",len(d))
        t=pd.DataFrame(cols,index=attrs); t["weight"]=(t["elec share"]+t["all share"])/2
        out[label,prod]=t; print(t.round(3).to_string())
pd.to_pickle(out,D+"lmg.pkl")
