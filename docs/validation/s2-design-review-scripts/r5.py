from core import *; import warnings; warnings.filterwarnings("ignore")
from pathlib import Path
from microgrid.profiles import load_profiles
R_=Path("/home/user/microgrid-data"); C="hourly_energy.electricity.total"
print("## VACANCY")
for pl,(st,ct) in PL.items():
    d=raw("resstock",st,ct); v=(d.tenure=="vacant").to_numpy(); w=d.weight.to_numpy()
    o=[f"{pl}: vacant {100*w[v].sum()/w.sum():.1f}%"]
    for n,c in(("elec",E),("gas",G),("all",A)):
        y=d[c].to_numpy(float); mv,ml=np.average(y[v],weights=w[v]),np.average(y[~v],weights=w[~v]); V=w[v].sum()/w.sum()
        tot=(w*y).sum(); s2=w.sum()*ml*(1-V*(1-mv/ml)); b=w.sum()*ml
        o.append(f"{n}: r={mv/ml:.2f}, stage1 {tot/1e9:.3f}, rule {s2/1e9:.3f}, ignoring vacancy {100*(b/tot-1):+.1f}%, factor {1-V*(1-mv/ml):.3f}")
    print(" | ".join(o))
d=raw("resstock","DC"); v=(d.tenure=="vacant").to_numpy(); w=d.weight.to_numpy()
H=load_profiles([str(m) for m in d.model_id],"resstock","DC",R_,columns=[C]).values[C]; allh=w@H; lv=w[~v]@H[~v]; f=allh.sum()/lv.sum(); r=lv*f/allh-1
print(f"DC hour by hour: lived-in shape x factor vs stage 1 total: worst hour {100*r.min():.1f}%..{100*r.max():.1f}%, mean abs {100*abs(r).mean():.1f}%, peak {100*((lv*f).max()/allh.max()-1):+.1f}%")
print("\n## ONE MODEL x N (DC apartments 5+)")
L=models("resstock","DC"); HL=np.load(Q+"H_resstock.npy"); T=Trial("resstock",L); kn=SC["resstock"]["all"]; P,c=match(T.score(kn),T.w,20); Pp,cp=match(T.score(SC["resstock"]["parcel"]),T.w,20)
mf=np.flatnonzero((L.building_use=="multifamily_5_plus").to_numpy()); pw=T.w[mf]/T.w[mf].sum(); rng=np.random.default_rng(5); print("models",len(mf)); ye=L[E].to_numpy()
for nb in(1,5,20,100):
    a=[];b=[];b1=[];an=[];sim=[]
    for _ in range(300):
        t=rng.choice(mf,nb,p=pw); ran=HL[rng.choice(mf,nb*50,p=pw)].sum(0)
        # truth here: every home drawn from the building's own candidates (homes alike on paper), 50 per building
        cnt=np.zeros(len(L)); one=np.zeros(8760); mix=np.zeros(8760); mixn=np.zeros(8760); annd=0
        for i in t:
            cnt+=rng.multinomial(50,Pp[i]/Pp[i].sum()); j=rng.choice(len(L),p=Pp[i]/Pp[i].sum()); one+=50*HL[j]
            bl=Pp[i]@HL; mix+=50*bl; mixn+=50*bl*ye[j]/bl.sum()
        tr=cnt@HL; a.append(one.max()/ran.max()); sim.append(one.max()/tr.max()); b.append(mix.max()/tr.max()); b1.append(mixn.max()/tr.max()); an.append((one.sum()/tr.sum(),mix.sum()/tr.sum()))
    q=lambda x:"%.2f (%.2f-%.2f)"%(np.median(x),*np.quantile(x,[.05,.95])); an=np.array(an)
    print(f"{nb} bldg x50: one model vs random mix {q(a)} | one model vs homes alike on paper {q(sim)} | option b, annual expected {q(b)} | option b, annual from drawn model {q(b1)} | annual one-model {q(an[:,0])} annual expected {q(an[:,1])}",flush=True)
print("\n## BLEND vs draws, groups of 10/100, peak bias (median est/true -1)")
for p in W:
    x=models(p,"DC"); h=np.load(Q+f"H_{p}.npy"); T=Trial(p,x); ar=T.area
    for sc in("all","parcel"):
        k=SC[p][sc]; P2,_=match(T.score(k),T.w,20)
        for n in(1,10,100):
            bb=[];dd=[];lo=[]
            for _ in range(80):
                ix=rng.choice(len(x),n,replace=False); t=h[ix].sum(0).max(); wt=P2[ix]*((ar[ix][:,None]/ar[None,:]) if p=="comstock" else 1); bb.append((wt.sum(0)@h).max()/t-1)
                cu=P2[ix].cumsum(1); pk=[]
                for r in range(30):
                    j=np.minimum((cu<rng.random(n)[:,None]).sum(1),len(x)-1); z=ar[ix]/ar[j] if p=="comstock" else np.ones(n); pk.append((z@h[j]).max())
                dd.append(np.median(pk)/t-1)
            print(p,sc,n,f"blend {100*np.median(bb):+.0f}% (mean {100*np.mean(bb):+.0f}) | middle of draws {100*np.median(dd):+.1f}% (mean {100*np.mean(dd):+.1f}), typical |err| {100*np.median(np.abs(dd)):.0f}%",flush=True)
