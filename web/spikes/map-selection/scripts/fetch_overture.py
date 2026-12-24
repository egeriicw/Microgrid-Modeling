# Extract Overture building footprints in a bounding box to GeoJSON: pyarrow over HTTPS range reads.
# Usage: python fetch_overture.py <release> <out.geojson> <minLon,minLat,maxLon,maxLat>
import sys,re,json,time,urllib.request,concurrent.futures as cf
import pyarrow.parquet as pq, fsspec, shapely
base='https://overturemaps-us-west-2.s3.amazonaws.com/'
rel,out=sys.argv[1],sys.argv[2]; X0,Y0,X1,Y1=map(float,sys.argv[3].split(','))
xml=urllib.request.urlopen(base+f'?list-type=2&prefix=release/{rel}/theme=buildings/type=building/').read().decode()
keys=re.findall('<Key>([^<]*)',xml); fs=fsspec.filesystem('https',client_kwargs={'trust_env':True})
t=time.time()
def scan(k):
    for a in range(4):
        try:
            f=fs.open(base+k,block_size=1<<20,cache_type='readahead')
            m=pq.ParquetFile(f).metadata
            break
        except Exception as e:
            err=e
    else: return k,None,repr(err)
    hit=[]
    g=m.row_group(0); idx={g.column(i).path_in_schema:i for i in range(g.num_columns)}
    for r in range(m.num_row_groups):
        g=m.row_group(r); s=lambda n:g.column(idx['bbox.'+n]).statistics
        if s('xmin').min<=X1 and s('xmax').max>=X0 and s('ymin').min<=Y1 and s('ymax').max>=Y0: hit.append(r)
    return k,hit,None
hits=[]
with cf.ThreadPoolExecutor(16) as ex:
    for n,(k,h,e) in enumerate(ex.map(scan,keys)):
        if e: sys.exit(f'Could not read {k}: {e}')
        if h: hits.append((k,h)); print(k,h,flush=True)
        if n%64==0: print(n,round(time.time()-t),flush=True)
cols=['id','geometry','bbox','names','class','subtype','height','num_floors','level','is_underground']
def rd(a):
    k,r=a; f=fs.open(base+k,block_size=4<<20)
    return pq.ParquetFile(f).read_row_group(r,columns=cols).to_pylist()
n=0
with open(out,'w') as o, cf.ThreadPoolExecutor(6) as ex:
    o.write('{"type":"FeatureCollection","features":[')
    for rows in ex.map(rd,[(k,r) for k,h in hits for r in h]):
        for d in rows:
            b=d['bbox']
            if b['xmin']>X1 or b['xmax']<X0 or b['ymin']>Y1 or b['ymax']<Y0: continue
            g=shapely.geometry.mapping(shapely.set_precision(shapely.from_wkb(d['geometry']),1e-7,mode='pointwise'))
            p={'id':d['id'],'name':(d['names'] or {}).get('primary'),'class':d['class'],'subtype':d['subtype'],'height':d['height'],'num_floors':d['num_floors'],'is_underground':d['is_underground']}
            o.write((',' if n else '')+'\n'+json.dumps({'type':'Feature','properties':p,'geometry':g},separators=(',',':'))); n+=1
    o.write('\n]}')
print('done',n,round(time.time()-t))
