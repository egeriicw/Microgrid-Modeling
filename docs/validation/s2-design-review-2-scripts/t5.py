from c import *
# simple benchmarks for pass marks; stress for coverage under larger real errors; concentration of weights; cut-off for 3(d)
for pl in("DC","Phila","Cuy"):
  for p in W:
    d=mods(p,*PL[pl]);w=d.weight.to_numpy();q=w/w.sum();n=len(d);y=d[E].to_numpy(float);fa=d.floor_area.to_numpy(float);r=np.random.default_rng(4);k=P4 if p=="resstock" else P4[:4]
    same=(d.building_use.to_numpy()[:,None]==d.building_use.to_numpy()[None])&~np.eye(n,dtype=bool)
    if p=="comstock": b=(same@(w*y))/(same@(w*fa))*fa; b2=np.array([np.median((y/fa)[same[i]]) for i in range(n)])*fa
    else: b=(same@(w*y))/(same@w); b2=np.array([np.median(y[same[i]]) for i in range(n)])
    P,c=cand(score(p,d,d,k,True),w);Vv=vals(p,d,d,y,k);ex=(P*Vv).sum(1)
    def rep(x):
        e=abs(x/y-1);ii=r.choice(n,(2000,100),p=q);return "one %.0f%% (by weight %.0f%%) T100 %.0f%%"%(100*np.median(e),100*wq(e,q,.5),100*np.median(abs(x[ii].sum(1)/y[ii].sum(1)-1)))
    print(pl,p,"matching, parcel:",rep(ex),"| type average (by weight):",rep(b),"| type median:",rep(b2),"| no skill: overall average",rep(np.full(n,(w*y).sum()/w.sum()) if p=="resstock" else fa*(w*y).sum()/(w*fa).sum()),"| effective number of models by weight %.0f of %d; top 10 hold %.0f%% of buildings"%(1/(q**2).sum(),n,100*np.sort(q)[-10:].sum()),flush=True)
    nk=[np.flatnonzero(c[i]) for i in range(n)];lo5=np.array([wq(Vv[i,j],P[i,j],.05) for i,j in enumerate(nk)]);hi5=np.array([wq(Vv[i,j],P[i,j],.95) for i,j in enumerate(nk)]);mn=np.array([Vv[i,j].min() for i,j in enumerate(nk)]);mx=np.array([Vv[i,j].max() for i,j in enumerate(nk)])
    o=[]
    for s in(0,.2,.4,.6,.8,1.0):
        t=y*np.exp(r.normal(0,s,n));o.append("typ %.0f%%: %.0f/%.0f"%(100*np.median(abs(ex/t-1)),100*np.mean((lo5<=t)&(t<=hi5)),100*np.mean((mn<=t)&(t<=mx))))
    print("   extra real-world scatter -> typical error: coverage 5-95/lowest-highest:","; ".join(o))
# uniform wide quantile rule, all knowledge levels
print("one rule for every case: 2.5-97.5 of candidates: coverage and width")
for pl in("DC","Phila"):
  for p in W:
    d=mods(p,*PL[pl]);w=d.weight.to_numpy();n=len(d);y=d[E].to_numpy(float)
    for sc in("all","parcel","fp+use","use","none"):
        P,c=cand(score(p,d,d,SC[sc],True),w);Vv=vals(p,d,d,y,SC[sc]);ex=(P*Vv).sum(1);R=[]
        for i in range(n):
            j=np.flatnonzero(c[i]);v,pp=Vv[i,j],P[i,j];R.append([f(x) for x in((wq(v,pp,.05),wq(v,pp,.95)),(wq(v,pp,.025),wq(v,pp,.975)),(v.min(),v.max())) for f in(lambda x:x[0]<=y[i]<=x[1],lambda x:x[0]/ex[i]-1,lambda x:x[1]/ex[i]-1)]+[len(j)])
        R=np.array(R,float);nc=R[:,-1];print(pl,p,sc,*["%s %.0f%% (%+.0f..%+.0f)"%(l,100*R[:,3*a].mean(),100*np.median(R[:,3*a+1]),100*np.median(R[:,3*a+2])) for a,l in enumerate(("5-95","2.5-97.5","min-max"))],"| share with <=30 cands %.0f%%, <=40 %.0f%%"%(100*np.mean(nc<=30),100*np.mean(nc<=40)),flush=True)
