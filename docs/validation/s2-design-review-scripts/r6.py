from core import *; import warnings; warnings.filterwarnings("ignore")
print("## GAS error, not in the design's tables"); 
for p in W:
    for pl in("DC","Phila"):
        d=models(p,*PL[pl]);T=Trial(p,d);y=d[G].to_numpy(float);q=T.w/T.w.sum()
        for sc in("all","parcel"):
            k=SC[p][sc];P,_=match(T.score(k),T.w,20);V=T.val(y,k);o=[]
            for s in range(5):
                r=np.random.default_rng(s);j=drawn(P,r);e=V[np.arange(len(d)),j];pos=y>0
                o.append([np.median(np.abs(e[pos]/y[pos]-1)),np.median(np.abs(grp(y,e,r,100))),np.quantile(np.abs(grp(y,e,r,100)),.9),((e>0)!=(y>0)).mean()])
            print(p,pl,sc,"one(gas users) %.0f%%, T100 %.0f%%, 9in10 %.0f%%, gas/no-gas wrong %.0f%%"%tuple(100*np.mean(o,0)))
print("\n## models per use"); 
for pl in PL:
    m=models("comstock",*PL[pl]).building_use.value_counts(); print(pl,"uses with <30:",m[m<30].to_dict(),"n uses",len(m))
    m=models("resstock",*PL[pl]).building_use.value_counts(); print("   homes",m.to_dict())
print("\n## chance element for realistic N buildings (weighted sampling), half-width 5-95 of total from draws only")
for p in W:
    d=models(p,"DC");T=Trial(p,d);ye=d[E].to_numpy();q=T.w/T.w.sum()
    for sc in("all","parcel"):
        k=SC[p][sc];P,_=match(T.score(k),T.w,20);V=T.val(ye,k);mu=(P*V).sum(1);va=(P*V**2).sum(1)-mu**2;r=np.random.default_rng(0)
        for N in(100,500,2000,5000):
            x=[]
            for _ in range(200): i=r.choice(len(d),N,p=q);x.append(1.645*np.sqrt(va[i].sum())/mu[i].sum())
            print(p,sc,N,"+-%.1f%% (90th pct community %.1f%%)"%(100*np.median(x),100*np.quantile(x,.9)))
print("\n## split-half: community of N real buildings from half A, pool = half B; range method below / above switch")
for p in W:
    for pl in("DC","Phila"):
        d=models(p,*PL[pl]);sp=spreads(p);bl=blanks(p,sp);wt=W[p]
        for N in(100,2000):
            cb=ca=0;bias=[];hb=[];ha=[];REP=60
            for t in range(REP):
                r=np.random.default_rng(t);z=r.random(len(d))<.5;a=d[z].reset_index(drop=True);b=d[~z].reset_index(drop=True)
                qa=a.weight/a.weight.sum();kn=SC[p]["parcel"];S=sum(np.float32(wt[k])*dist(a,b,k,sp) for k in kn)+0.
                w=b.weight.to_numpy();P,_=match(S,w,20);n=r.multinomial(N,qa)
                yb=b[E].to_numpy();ya=a[E].to_numpy();V=(yb/b.floor_area.to_numpy())[None]*a.floor_area.to_numpy()[:,None] if p=="comstock" else np.broadcast_to(yb,P.shape)
                tr=(n*ya).sum();x1=[];x2=[]
                for _ in range(100):
                    B=r.multinomial(len(b),np.full(len(b),1/len(b)));Pb=P*B;s=Pb.sum(1,keepdims=True);Pb=np.where(s>0,Pb/np.where(s>0,s,1),P)
                    m=(Pb*V).sum(1);x2.append((n*m).sum());tot=0
                    vv=(Pb*V**2).sum(1)-m**2;x1.append((n*m).sum()+r.normal()*np.sqrt(max((n*vv).sum(),0)))
                l1,h1=np.quantile(x1,[.05,.95]);l2,h2=np.quantile(x2,[.05,.95]);cb+=l1<=tr<=h1;ca+=l2<=tr<=h2;hb.append((h1-l1)/2/np.median(x1));ha.append((h2-l2)/2/np.median(x2));bias.append((n*(P*V).sum(1)).sum()/tr-1)
            print(p,pl,"N",N,f"below-switch range holds truth {100*cb/REP:.0f}% hw {100*np.median(hb):.1f} ; above-switch {100*ca/REP:.0f}% hw {100*np.median(ha):.1f}; typical |err| {100*np.median(np.abs(bias)):.1f} mean bias {100*np.mean(bias):+.1f}",flush=True)
print("\n## floor area of a home misjudged (0.85 rule): parcel record, DC/Phila apartments")
for pl in("DC","Phila"):
    d=models("resstock",*PL[pl]);sp=spreads("resstock");m=np.flatnonzero(d.building_use=="multifamily_5_plus");ye=d[E].to_numpy();T=Trial("resstock",d)
    for fac in(.8,.85/1,1,1/.85,1.3):
        t=d.iloc[m].copy();t["floor_area"]=t.floor_area.astype(float)*fac;S=sum(np.float32(RW[k])*dist(t,d,k,sp) for k in SC["resstock"]["parcel"]);S[np.arange(len(m)),m]=np.inf;P,_=match(S,T.w,20)
        print(pl,"area x%.2f: apartments' electricity total %+.1f%%"%(fac,100*(((P@ye)*T.w[m]).sum()/(ye[m]*T.w[m]).sum()-1)))
print("\n## calibration arithmetic: counts with uploads");M,U,N=100,20,120;a=N/M;print("a=N/M gives",U+a*(M-U),"buildings, wanted",N,"; (N-U)/(M-U) gives",U+(N-U)/(M-U)*(M-U))
T_,Us=1000,1100;print("known total 1000 with uploads 1100: k =",(T_-Us)/500)
