from c import *
from microgrid.profiles import load_profiles
def H(p,d,f): 
    c=f"hourly_energy.{f}.total"; return load_profiles([str(m) for m in d.model_id],p,"DC","/home/user/microgrid-data",columns=[c]).values[c].astype("f4")
q3=lambda x:"%.2f (%.2f-%.2f)"%tuple(np.quantile(x,[.5,.05,.95]))
D={}
for p in W:
    d=mods(p,"DC");w=d.weight.to_numpy();n=len(d);Hh=H(p,d,"electricity");pk=Hh.max(1);D[p]=(d,Hh,pk)
    for sc in("all","parcel"):
        k=SC[sc];P,c=cand(score(p,d,d,k,True),w);r=np.random.default_rng(3);j=np.array([r.choice(n,p=P[i]/P[i].sum()) for i in range(n)]);i=np.arange(n)
        for f in(E,G):
            y=d[f].to_numpy(float);Vv=vals(p,d,d,y,k);ex=(P*Vv).sum(1);dr=Vv[i,j];ok=dr>0;s=ex[ok]/dr[ok]
            print(p,sc,f.split(".")[1],"scale factor expected/drawn",q3(s),"outside 0.5-2: %.0f%%, >3: %.0f%%, >10: %.0f%%; drawn has none though expected>0: %.0f%%; of buildings that really have it: %.0f%%"%(100*np.mean((s<.5)|(s>2)),100*np.mean(s>3),100*np.mean(s>10),100*np.mean((~ok)&(ex>0)),100*np.mean(((~ok)&(ex>0))[y>0])),flush=True)
        y=d[E].to_numpy(float);sz=vals(p,d,d,np.ones(n),k) if p!="comstock" else (d.floor_area.to_numpy(float)[:,None]/d.floor_area.to_numpy(float)[None]);ex=(P*y*sz).sum(1)
        a=pk[j]*sz[i,j];b=pk[j]*ex/y[j];mid=np.array([wq((pk*sz[t])[c[t]],P[t,c[t]],.5) for t in range(n)]);bl=((P*sz)@Hh).max(1)
        print("  peak err typical(signed):",*[f"{nm} {100*np.median(abs(v/pk-1)):.0f}({100*np.median(v/pk-1):+.0f})" for nm,v in(("as is",a),("scaled",b),("avg",bl),("mid",mid))],"| example's highest hour vs peak shown (b/mid)",q3(b/mid),flush=True)
# apartments
d,Hh,pk=D["resstock"];w=d.weight.to_numpy();n=len(d);y=d[E].to_numpy(float);P,_=cand(score("resstock",d,d,P4,True),w);PA,_=cand(score("resstock",d,d,None,True),w)
P/=P.sum(1,keepdims=True);PA/=PA.sum(1,keepdims=True)
mf=np.flatnonzero((d.building_use=="multifamily_5_plus").to_numpy());pm=w[mf]/w[mf].sum();r=np.random.default_rng(9)
for truth,PT in(("homes from the building's own candidates (the design's test)",P),("homes sharing the building's real fuel, systems etc. (all-detail twins of one real home)",PA)):
  for nh in(10,50,200):
    R={k:[] for k in("a*","a","c","cblend","an_a","an_c")};cov=[];cva=[]
    for i in r.choice(mf,300,p=pm):
        t=r.multinomial(nh,PT[i]).astype("f4")@Hh;tp,ta=t.max(),t.sum();m=min(nh,20)
        js=r.choice(n,60,p=P[i]);one=pk[js]*nh; C=(r.multinomial(m,P[i],60)*(nh/m)).astype("f4")@Hh; ca=C.sum(1)
        R["a*"].append(one[0]/tp);R["a"].append(np.median(one)/tp);R["c"].append(np.median(C.max(1))/tp);R["cblend"].append(nh*(P[i]@Hh).max()/tp)
        R["an_a"].append(nh*y[js[0]]/ta);R["an_c"].append(nh*(P[i]@y)/ta)
        lo,hi=np.quantile(ca,[.05,.95]);cov.append(lo<=ta<=hi);k=np.flatnonzero(P[i]);cva.append(wq(y[k],P[i,k],.05)*nh<=ta<=wq(y[k],P[i,k],.95)*nh)
    print(truth,nh,{k:q3(v) for k,v in R.items()},"annual range holds truth: (c) %.0f%%, (a) %.0f%%"%(100*np.mean(cov),100*np.mean(cva)),flush=True)
# calibrated peak: per repeat vs uncalibrated x k
for N,up in((100,0),(100,20),(100,50)):
    o=[];o2=[]
    for _ in range(60):
        t=r.choice(n,N,p=w/w.sum());u=t[:up];m=t[up:];U=Hh[u].sum(0);T=y[t].sum()*.88;EX=(P[m]@y).sum();k=(T-y[u].sum())/EX;a=[];b=[]
        for _ in range(60):
            h=Hh[np.array([r.choice(n,p=P[i]) for i in m])].sum(0);kr=(T-y[u].sum())/h.sum();a.append((U+kr*h).max());b.append((U+h).max())
        o.append(np.median(b)*k/np.median(a));o2.append(np.median(b)*(T/(y[u].sum()+EX))/np.median(a))
    print("calibrated peak: N",N,"uploads",up,"middle uncalibrated peak x k / middle of repeats' calibrated peaks",q3(o),"| x overall T/total",q3(o2),flush=True)
