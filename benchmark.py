import json,statistics
from app.pipeline import ingest
from app.analytics import analyse
from main import cfg,paths
c=cfg();p=paths();ingest(p,c);out=[];base=None
for w in (1,4):
    runs=[analyse(p,c,w) for _ in range(3)];sec=statistics.median(r["stats"]["analytics_seconds"] for r in runs)
    base=base or runs[0]["kpis"];assert runs[0]["kpis"]==base
    out.append({"workers":w,"median_seconds":sec,"readings_per_second":round(base["A1_clean_readings"]/sec)})
json.dump(out,open("benchmark.json","w"));print(out)
