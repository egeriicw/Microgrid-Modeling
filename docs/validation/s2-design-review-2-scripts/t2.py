from c import *
# labels, six places
TH={"resstock":(.10,.33),"comstock":(.03,.06)}
for p in W:
  for pl in PL:
    d=mods(p,*PL[pl]); 
    if len(d)>3000: d=d.sample(3000,random_state=11).reset_index(drop=True)
    w=d.weight.to_numpy();r=np.random.default_rng(5);n=len(d);y=d[E].to_numpy(float);g=d[G].to_numpy(float);R=[]
    for sc,k in SC.items():
        if (p=="comstock" and sc=="parcel+fuel") or (p=="resstock" and sc=="fp"): continue
        S=score(p,d,d,k,True);P,c=cand(S,w);s=np.where(c,P*np.where(c,S,0),0).sum(1);l=np.digitize(s,TH[p])
        if p=="comstock" and k is not None and not {"building_use","floor_area"}<=set(k): l[:]=2
        if sc=="all": share=(l==0).mean()
        R.append((l,abs((P*vals(p,d,d,y,k)).sum(1)/y-1),np.where(g>0,abs((P*vals(p,d,d,g,k)).sum(1)/np.where(g>0,g,1)-1),np.nan)))
    l,e,eg=map(np.concatenate,zip(*R))
    print(p,pl,n,"close share %.0f%%"%(100*share),[(x,round(100*np.median(e[l==i])),round(100*np.nanmedian(eg[l==i]))) for i,x in enumerate(("close","fair","loose")) if (l==i).any()],flush=True)
