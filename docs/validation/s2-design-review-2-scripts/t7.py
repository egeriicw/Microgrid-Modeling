from c import *
from microgrid.profiles import load_profiles
for pl in("DC","Phila","Cuy","MD"):
    d=mods("comstock",*PL[pl]);w=d.weight.to_numpy();q=w/w.sum();n=len(d);y=d[E].to_numpy(float)
    for sc in("all","parcel","use"):
        P,c=cand(score("comstock",d,d,SC[sc],True),w);Vv=vals("comstock",d,d,y,SC[sc]);e=abs((P*Vv).sum(1)/y-1)
        j=[np.flatnonzero(c[i]) for i in range(n)];mm=np.array([Vv[i,k].min()<=y[i]<=Vv[i,k].max() for i,k in enumerate(j)],float);a=np.array([wq(Vv[i,k],P[i,k],.05)<=y[i]<=wq(Vv[i,k],P[i,k],.95) for i,k in enumerate(j)],float)
        r=np.random.default_rng(0);B=[]
        for _ in range(500):
            qb=q*np.bincount(r.integers(0,n,n),minlength=n);qb/=qb.sum();B.append((wq(e,qb,.5),(mm*qb).sum(),(a*qb).sum()))
        B=100*np.array(B);print(pl,sc,"one building by weight %.0f%% (%.0f-%.0f), equal chance %.0f%%"%(100*wq(e,q,.5),*np.quantile(B[:,0],[.05,.95]),100*np.median(e)),"| min-max holds by weight %.0f%% (%.0f-%.0f) equal %.0f%%"%(100*(mm*q).sum(),*np.quantile(B[:,1],[.05,.95]),100*mm.mean()),"| 5-95 by weight %.0f%% (%.0f-%.0f) equal %.0f%%"%(100*(a*q).sum(),*np.quantile(B[:,2],[.05,.95]),100*a.mean()),flush=True)
d=mods("resstock","DC",vac=True);v=(d.tenure.astype(str)=="vacant").to_numpy();w=d.weight.to_numpy();C="hourly_energy.electricity.total"
H=load_profiles([str(m) for m in d.model_id],"resstock","DC","/home/user/microgrid-data",columns=[C]).values[C];a=w@H;b=w[~v]@H[~v];r=b*a.sum()/b.sum()/a-1;print("homes hourly %.1f..%.1f avg %.1f"%(100*r.min(),100*r.max(),100*abs(r).mean()))
# edge cases through the design's own reference function
import re;s=open("/home/user/microgrid-modeling/docs/validation/s2-design-trials/rev5.py").read();exec(s[s.index("class Refused"):s.index('print("## A.')])
def go(n,*a):
    try: o,aa,k=calibrate(*a);print(n,"a",aa,"k",k,"total el",tot(o,a[0],"el"),"gas",tot(o,a[0],"gas"))
    except Exception as e: print(n,type(e).__name__,e)
b=lambda i,s,e,g,U={}:dict(id=i,use=s,sector=s,n=1,E=dict(el=e,gas=g),U=U)
R=[b(f"h{i}","res",10.,0.) for i in range(100)]
S=[b(f"s{i}","com",50.,5.,{"el":60.}) for i in range(20)]
go("all shops uploaded 1,200; community 2,200, homes 1,000",R+S,{},{("el","community"):2200.,("el","res"):1000.})
go("only homes present; community 1,300, homes 1,000",R,{},{("el","community"):1300.,("el","res"):1000.})
go("gas total 500 for homes modelled with no gas",R,{},{("gas","res"):500.})
go("sector totals 1,000+1,203.. vs community 2,200 (within .5%)",R+[b(f"t{i}","com",50.,5.) for i in range(20)],{},{("el","community"):2200.,("el","res"):1000.,("el","com"):1208.})
go("count = uploads (20 shops known, 20 uploaded of 40) plus com total",R+S+[b(f"t{i}","com",50.,5.) for i in range(20)],{"com":20},{("el","com"):1500.})
go("zero uploads, total 0",R,{},{("el","res"):0.})
