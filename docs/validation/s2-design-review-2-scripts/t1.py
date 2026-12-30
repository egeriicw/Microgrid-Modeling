from c import *
print({p:{a:round(float(np.exp(v)),1) for a,v in spread(p).items()} for p in W})
med=lambda x:100*np.median(x)
for pl in ("DC","Phila"):
  for p in W:
    d=mods(p,*PL[pl]);w=d.weight.to_numpy();q=w/w.sum();n=len(d);r=np.random.default_rng(77)
    if p=="comstock":  # simple benchmark
        pass
    for sc,k in SC.items():
        if p=="comstock" and sc=="parcel+fuel": continue
        if p=="resstock" and sc=="fp": continue
        P,c=cand(score(p,d,d,k,True),w); out=[]
        for f in (E,G):
            y=d[f].to_numpy(float);Vv=vals(p,d,d,y,k);ex=(P*Vv).sum(1);u=y>0;e=abs(ex[u]/y[u]-1)
            ii=r.choice(n,(3000,100),p=q);g=abs(ex[ii].sum(1)/y[ii].sum(1)-1)
            qq=q[u]/q[u].sum(); 
            cv=np.array([(lambda j:(wq(Vv[i,j],P[i,j],.05)<=y[i]<=wq(Vv[i,j],P[i,j],.95),Vv[i,j].min()<=y[i]<=Vv[i,j].max()))(np.flatnonzero(c[i])) for i in np.flatnonzero(u)])
            out.append(f"one {med(e):.0f}/{100*np.quantile(e,.9):.0f} byweight {100*wq(e,qq,.5):.0f}/{100*wq(e,qq,.9):.0f}; T100 {med(g):.0f}/{100*np.quantile(g,.9):.0f}; cover {100*cv[:,0].mean():.0f}/{100*cv[:,1].mean():.0f} byw {100*(cv[:,0]*qq).sum():.0f}/{100*(cv[:,1]*qq).sum():.0f}")
        nc=c.sum(1); print(pl,p,n,sc,"| E",out[0],"| G",out[1],"| ncand med/75/90/max",*np.quantile(nc,[.5,.75,.9,1]).astype(int),"share>30 %.0f%%"%(100*(nc>30).mean()),flush=True)
