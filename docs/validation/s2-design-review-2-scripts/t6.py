# calibration arithmetic, worked from the text of 9.2, own function; vacancy reproduced
from c import *
def a_(N,M,MU): return (N-MU)/(M-MU)
print("1",a_(120,100,20),20+80*a_(120,100,20)); print("2",(5000-1200)/4000); print("3",(5000-1200)/(80*1.25*50))
print("gas-only upload: shop with gas upload counts as itself: N=120,M=100,MU=20 -> elec rest = 20*50 + 80*1.25*50 =",20*50+80*1.25*50,"k for T=5000:",5000/(20*50+80*1.25*50))
print("range test: 100 modelled 5,200 MWh (20 uploads); N=120 -> 6,200; user total 6,200: k =",(6200-1200)/5000,"but total is",6200/5200-1,"above the uncalibrated total")
print("vacancy: 100 homes x 8 MWh lived-in, v=.10,e=.30 ->",100*8*(1-.1*.7),"; user counts 90 OCCUPIED homes -> a=.9 ->",.9*100*8*.93,"true 90*8+10*2.4=",90*8+10*2.4, "; true for occupied only", 720)
ratio=.88
for up in(0,30): 
    E_=10.;U=12.;n=100; print("switch with uploads",up,": reading A k=0.88 on the rest -> total",up*U+(n-up)*E_*ratio,"; reading B total = .88 x modelled",n*E_*ratio,"-> k=",(n*E_*ratio-up*U)/((n-up)*E_))
print("1.12..1.22 above sales means sales are",1-1/1.12,"to",1-1/1.22,"below the model")
print("N = M_U: a =",a_(20,100,20),"-> others count zero, k denominator zero")
print("two factors each inside limits: 1.9 x 1.9 =",1.9**2," .55*.55=",.55**2)
for nm,(s,c) in PL.items():
    d=pd.read_parquet(Q+f"resstock_{s}.parquet"); d=d if not c else d[d.location_county.astype(str)==c]; v=(d.tenure.astype(str)=="vacant").to_numpy();w=d.weight.to_numpy(float);o=[nm,"empty %.1f%%"%(100*w[v].sum()/w.sum())]
    for f in(E,G):
        y=d[f].to_numpy(float);l=np.average(y[~v],weights=w[~v]);e=np.average(y[v],weights=w[v])/l;o.append("e=%.2f nofactor %+.1f%%"%(e,100*(w.sum()*l/(w*y).sum()-1)))
    print(*o)
