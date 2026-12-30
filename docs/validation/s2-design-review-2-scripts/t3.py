from c import *
# split-half: small-community range, own implementation; whole-model and (commercial) within-stratum resampling; breakdowns by use with one shared z
import sys
def boot(r,m,mode):
    n=len(m)
    if mode=="whole": return r.multinomial(n,np.full(n,1/n)).astype(float)
    g=m["_g"].to_numpy(); fa=(m.weight*m.floor_area).to_numpy(); b=np.zeros(n)
    for ix in IDX: 
        k=np.bincount(r.integers(0,len(ix),len(ix)),minlength=len(ix)); s=(k*fa[ix]).sum(); b[ix]=k*(fa[ix].sum()/s if s>0 else 0)
    return b
for p in W:
  for pl in("DC","Phila"):
    d=mods(p,*PL[pl]); k=P4 
    if p=="comstock": d["_g"]=d["in.sampling_region_id"].astype(str)+"|"+d["in.comstock_building_type"].astype(str)+"|"+d["in.size_bin_id"].astype(str)
    for mode in (["whole"] if p=="resstock" else ["whole","strata"]):
     for N in (40,100,300):
      T=80;cv=np.zeros(3);hw=[];brk=[];bcov=[];gap=[]
      for t in range(T):
        r=np.random.default_rng(1000+t);h=r.permutation(len(d))<len(d)//2;a=d[h].reset_index(drop=True);b=d[~h].reset_index(drop=True)
        if mode=="strata": IDX=[np.array(x) for x in b.groupby("_g").indices.values()]
        P,c=cand(score(p,a,b,k),b.weight.to_numpy());yb=b[E].to_numpy(float);Vv=vals(p,a,b,yb,k)
        cnt=r.multinomial(N,(a.weight/a.weight.sum()).to_numpy());use=np.flatnonzero(cnt);cn=cnt[use];Pu=P[use];Vu=Vv[use];tr=(cnt*a[E].to_numpy(float)).sum()
        us=a.building_use.to_numpy()[use];x=[];parts=[]
        for _ in range(150):
            Pb=Pu*boot(r,b,mode);s=Pb.sum(1,keepdims=True);Pb=np.where(s>0,Pb/np.where(s>0,s,1),Pu)
            m=(Pb*Vu).sum(1);v=np.maximum((Pb*Vu**2).sum(1)-m*m,0);z=r.normal();tot=(cn*m).sum()+z*np.sqrt((cn*v).sum())
            pt=[(cn*m)[us==u].sum()+z*np.sqrt((cn*v)[us==u].sum()) for u in np.unique(us)];x.append((( cn*m).sum(),tot));parts.append(pt);gap.append(sum(pt)/tot-1)
        x=np.array(x)
        for j in range(2):
            lo,hi=np.quantile(x[:,j],[.05,.95]);cv[j]+=lo<=tr<=hi
        hw.append((hi-lo)/2/tot); parts=np.array(parts); brk.append((parts<0).any())
        ps=parts.sum(1); 
      print(p,pl,mode,N,"drafted %.0f%% corrected %.0f%% (+-%.1f%%)"%(100*cv[0]/T,100*cv[1]/T,100*np.median(hw)),"| breakdown by use, one shared z: parts minus total 5-95: %.1f%%..%.1f%%; splits with a negative part %.0f%%"%(*100*np.quantile(gap,[.05,.95]),100*np.mean(brk)),flush=True)
