import sys,time
sys.path.insert(0,'/home/lk3591/Documents/code/blobhoard/benchmarks')
from pathlib import Path
from data import prepare
from systems import Blobhoard
W=Path('/scratch/lk3591/blobhoard-weakspots')
if __name__=='__main__':
    name,scale=sys.argv[1],float(sys.argv[2])
    t=time.time(); src=prepare(name,W/'sources',scale=scale); print(name,len(src),'source %.0fs'%(time.time()-t),flush=True)
    t=time.time(); out=Path(__import__('os').environ.get('STORE',W))/f'{name}.blobhoard'
    if not out.exists(): Blobhoard().ingest(src,out,workers=8,shard_size=1<<30)
    print(name,'store %.0fs'%(time.time()-t))
