from core import *; import warnings; warnings.filterwarnings("ignore")
for p in W:
    f=five(p); print(p,"five-state models",len(f),"unique ids",f.model_id.nunique(),"spreads",{k:round(v,2) for k,v in spreads(p).items()},"blank mean",{k:round(v,2) for k,v in blanks(p,spreads(p)).items()})
# overlap of models between places, duplicates
S={k:set(models("comstock",*v).model_id) for k,v in PL.items()}
print("ComStock overlap with DC:",{k:f"{len(S[k]&S['DC'])}/{len(S[k])}" for k in S},"with Phila",{k:f"{len(S[k]&S['Phila'])}/{len(S[k])}" for k in S})
for p in W:
    for pl in("DC","Phila"):
        d=models(p,*PL[pl]); v=models(p,*PL[pl]); y=d[E].round(4); print(p,pl,len(d),"identical electricity pairs",int(y.duplicated(keep=False).sum()),"identical all details",int(d.duplicated(list(W[p]),keep=False).sum()))
for p in W:
    for pl in("DC","Phila"):
        d=models(p,*PL[pl]); T=Trial(p,d); ye=d[E].to_numpy(); ya=d[A].to_numpy()
        print(f"\n## {p} {pl} n={len(d)}  (seeds: 5)"); q=d.weight.to_numpy()/d.weight.sum()
        print("known | score | draw med | draw p90 | EXPECTED med | p90 | T10 | T100 med | p90 | signed T100 | T100 expected | T100 groups drawn BY WEIGHT med,p90,signed | allfuel draw med| total-all%")
        for sc,kn in SC[p].items():
            P,c=match(T.score(kn),T.w,20); S=T.score(kn); s0=np.median((P*np.where(c,S,0)).sum(1)); Ve=T.val(ye,kn);Va=T.val(ya,kn)
            ex=(P*Ve).sum(1); out=[]
            for sd in range(5):
                r=np.random.default_rng(100+sd); j=drawn(P,r); i=np.arange(len(d)); de=Ve[i,j]; da=Va[i,j]
                e=np.abs(de/ye-1); g10=grp(ye,de,r,10); g=grp(ye,de,r,100); gx=grp(ye,ex,r,100); gw=grp(ye,de,r,100,q=q)
                out.append([np.median(e),np.quantile(e,.9),np.median(np.abs(ex/ye-1)),np.quantile(np.abs(ex/ye-1),.9),np.median(np.abs(g10)),np.median(np.abs(g)),np.quantile(np.abs(g),.9),np.median(g),np.median(np.abs(gx)),np.median(np.abs(gw)),np.quantile(np.abs(gw),.9),np.median(gw),np.median(np.abs(da/ya-1))])
            m=100*np.mean(out,0); print(f"{sc:16s} {s0:.3f} "+" ".join(f"{x:6.1f}" for x in m)+f" | {100*((T.w*ex).sum()/(T.w*ye).sum()-1):+.1f}"+f"  sd(T100 med) {100*np.std(np.array(out)[:,5]):.1f}")
