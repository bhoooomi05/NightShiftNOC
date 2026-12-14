from fastapi.testclient import TestClient
from app.pipeline import ingest,epoch,COLS
from app.analytics import analyse,runs,merge,classify
from main import app,cfg
def make(tmp,rows,status="active"):
    f={"kpi_5min.csv":",".join(COLS)+"\n"+"".join(rows),"cells.csv":f"cell_id,site_id,cluster,vendor,status,decommissioned_at\nC,S,K,ALPHA,{status},\n","maintenance.csv":"ticket,site_id,start_ist,end_ist\n"}
    for n,t in f.items(): (tmp/n).write_text(t)
    return {n:str(tmp/n) for n in f},{**cfg(),"database":str(tmp/"t.db"),"workers":1}
def row(seq,day,i,b): return f"{seq},2026-12-0{day}T{i//12:02}:{i%12*5:02}:00Z,C,{b},10,1,0,1,300\n"
def test_dedup_late_reset_traffic(tmp_path):
    p,c=make(tmp_path,[row(1,7,0,0),row(3,7,2,5_000_000_000),row(2,7,1,3_000_000_000),row(1,7,2,9),row(4,7,3,1_000_000_000)])
    s=ingest(p,c);r=analyse(p,c)
    assert (s["duplicates"],s["late_arrivals"],r["stats"]["counter_resets"],r["kpis"]["A2_total_traffic_gb"])==(1,1,1,6)
def test_sleeping_and_decommissioned(tmp_path):
    rows=[row(i,7,i,i*10**9) for i in range(24)]+[row(100+i,8,i,23*10**9) for i in range(24)]
    for status,n in (("active",1),("decommissioned",0)):
        p,c=make(tmp_path,rows,status);ingest(p,c);assert analyse(p,c)["kpis"]["A5_sleeping_cells"]==n
def test_gaps_overlap_timezone():
    assert [x[2] for x in runs([(0,True),(300,True),(900,True)])]==[2,1]
    assert len(merge([(0,600,"a"),(300,900,"b")]))==1
    assert epoch("2026-12-08 03:00")-19800==epoch("2026-12-07T21:30")
    assert classify(10,20,[(10,20)])=="planned" and classify(9,20,[(10,20)])=="unplanned"
def test_handover():
    c=TestClient(app)
    for u in ("/health","/nope","/openapi.json"): assert c.get(u).json()["handover_ref"]=="NOC-2870"
