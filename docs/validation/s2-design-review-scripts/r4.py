"""labels by place; ranges"""
from core import *; import warnings; warnings.filterwarnings("ignore")
def wq(v,p,q): o=np.argsort(v); c=np.cumsum(p[o]); return v[o][min(np.searchsorted(c,q*c[-1]),len(v)-1)]
TH={"resstock":(.10,.33),"comstock":(.03,.06)}
print("LABELS pooled over scenarios (no random blanks) : share close with all details, median err draw close/fair/loose; T100 weighted")
for p in W:
    for pl in PL:
        d=models(p,*PL[pl])
        if len(d)>3000: d=d.sample(3000,random_state=0).reset_index(drop=True)
        T=Trial(p,d); ye=d[E].to_numpy(); L=[];er=[];tr=[];de_=[];sig=[]
        rng=np.random.default_rng(1)
        items=[(k,None) for k in SC[p]]+[("rand",None)]*4
        for sc,_ in items:
            if sc=="rand":
                M={a:rng.random(len(d))<.5 for a in T.wt}; S=np.zeros((len(d),)*2,np.float32)
                for a in T.wt: S+=np.float32(T.wt[a])*np.where(M[a][:,None],T.D[a],np.float32(T.bl[a]))
                np.fill_diagonal(S,np.inf); ak,uk=M["floor_area"],M["building_use"]
            else: S=T.score(SC[p][sc]); ak=np.full(len(d),"floor_area" in SC[p][sc]);uk=np.full(len(d),"building_use" in SC[p][sc])
            P,c=match(S,T.w,20); s=(P*np.where(c,S,0)).sum(1); j=drawn(P,rng)
            de=ye[j]*(np.where(ak,T.area/T.area[j],1) if p=="comstock" else 1)
            l=np.where(s<TH[p][0],0,np.where(s<TH[p][1],1,2)); 
            if p=="comstock": l[~ak|~uk]=2
            if sc=="all": sh=(l==0).mean()
            if p=="comstock" and sc=="all": pass
            L.append(l);er.append(np.abs(de/ye-1))
        L=np.concatenate(L);er=np.concatenate(er)
        print(p,pl,len(d),f"close|all details {100*sh:.0f}% ;",[round(100*np.median(er[L==k]),1) if (L==k).any() else None for k in(0,1,2)],"n",[int((L==k).sum()) for k in(0,1,2)],flush=True)
print("\nRANGES")
for p in W:
    for pl in("DC","Phila","Cuyahoga"):
        d=models(p,*PL[pl]);T=Trial(p,d);ye=d[E].to_numpy();n=len(d)
        for sc in("all","parcel"):
            kn=SC[p][sc];P,c=match(T.score(kn),T.w,20);V=T.val(ye,kn);ins=np.zeros(3);lowmiss=0
            hw=[]
            for i in range(n):
                k=np.flatnonzero(c[i]);v,q=V[i,k],P[i,k]; lo,hi=wq(v,q,.05),wq(v,q,.95);ins[0]+=lo<=ye[i]<=hi; ins[1]+=v.min()<=ye[i]<=v.max(); lowmiss+=ye[i]>hi
            # totals of 100: draws only vs draws + resampled models (design 7.2), groups with common fate
            rng=np.random.default_rng(3);cv=np.zeros(4);wd=[[],[]];below=0
            Gn=300;R=200;B=rng.multinomial(n,np.full(n,1/n),R).astype(np.float32)  # simple whole-model bootstrap
            for g in range(Gn):
                ix=rng.choice(n,100,replace=False);t=ye[ix].sum();cu=P[ix].cumsum(1);t1=np.empty(R);t2=np.empty(R)
                for r in range(R):
                    u=rng.random(100)[:,None];j=np.minimum((cu<u).sum(1),n-1);t1[r]=V[ix,j].sum()
                    Pb=P[ix]*B[r];z=Pb.sum(1,keepdims=True);Pb=np.where(z>0,Pb/np.where(z>0,z,1),P[ix]);j=np.minimum((Pb.cumsum(1)<u).sum(1),n-1);t2[r]=V[ix,j].sum()
                for m,x in enumerate((t1,t2)):
                    lo,hi=np.quantile(x,[.05,.95]);cv[m]+=lo<=t<=hi;wd[m].append((hi-lo)/2/np.median(x))
            print(p,pl,sc,f"one bldg 5-95 {100*ins[0]/n:.0f}% (truth above {100*lowmiss/n:.0f}%), min-max {100*ins[1]/n:.0f}% | T100 draws only {100*cv[0]/Gn:.0f}% hw {100*np.median(wd[0]):.1f} ; draws+resample {100*cv[1]/Gn:.0f}% hw {100*np.median(wd[1]):.1f}",flush=True)
