from core import *; import warnings, itertools, math; warnings.filterwarnings("ignore")
# duplicates
for pl in("DC","Phila"):
    d=models("resstock",*PL[pl]); cols=[c for c in d if c.startswith("annual_energy")]
    k=d[d.duplicated([E,A,G],keep=False)]; full=d.duplicated([E,A,G]+list(RW),keep=False)
    print(pl,"models sharing elec+gas+all:",len(k),"also all details:",int(full.sum()))
    ye=d[E].to_numpy()
    for lab,x in(("all models",d),("twins removed",d[~d.duplicated([E,A,G])].reset_index(drop=True))):
        T=Trial("resstock",x); kn=list(RW); P,c=match(T.score(kn),T.w,20); y=x[E].to_numpy(); e=[]
        for s in range(5):
            j=drawn(P,np.random.default_rng(s)); e.append([np.median(abs(y[j]/y-1)),np.median(np.abs(grp(y,y[j],np.random.default_rng(s),100)))])
        print("  ",lab,len(x),"one/T100 median err",(100*np.mean(e,0)).round(1))
# alternative match rules
def evalrule(p,pl,wts,K=20,known=("all","parcel"),simple=False):
    d=models(p,*PL[pl]); T=Trial(p,d,wts); ye=d[E].to_numpy(); q=d.weight.to_numpy()/d.weight.sum(); out=[]
    for sc in known:
        kn=SC[p][sc]; P,c=match(T.score(kn),T.w,K); Ve=T.val(ye,kn); ex=(P*Ve).sum(1); r_=[]
        for s in range(6):
            r=np.random.default_rng(s); j=drawn(P,r); de=Ve[np.arange(len(d)),j]
            r_.append([np.median(abs(de/ye-1)),np.median(np.abs(grp(ye,de,r,100))),np.median(np.abs(grp(ye,de,r,100,q=q)))])
        out.append(tuple((100*np.mean(r_,0)).round(1))+(round(100*np.median(abs(ex/ye-1)),1),))
    return out
eq=lambda p:{a:1/len(W[p]) for a in W[p]}
print("\nrule: (one, T100, T100 by weight, one expected) for all details; parcel")
R={"comstock":{"design":CW,"equal":eq("comstock"),"use then area (1000:1)":dict(building_use=.999,floor_area=.001),"use .7 area .3":dict(building_use=.7,floor_area=.3),
   "use .95, rest equal":{**{a:.05/7 for a in CW},"building_use":.95},"use .5 rest equal":{**{a:.5/7 for a in CW},"building_use":.5},"use .999 rest equal":{**{a:.001/7 for a in CW},"building_use":.999}},
   "resstock":{"design":RW,"equal":eq("resstock"),"area,fuel,use thirds":dict(floor_area=1/3,building_use=1/3,heating_fuel=1/3),"area .5":{**{a:.5/8 for a in RW},"floor_area":.5}}}
for p in R:
    for n,w in R[p].items():
        full={**{a:0. for a in W[p]},**w}
        for pl in("DC","Phila","Cuyahoga"): print(p,n,pl,evalrule(p,pl,full),flush=True)
# single-building equality of use under equal weights
