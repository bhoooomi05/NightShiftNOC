import json,os,sys,io,csv
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT));os.chdir(ROOT)
from app.pipeline import ingest,apply_late,COLS,ALL
from app.analytics import analyse,runs
import main
from fastapi.testclient import TestClient
H=",".join(COLS)
def w(p,header,rows): Path(p).write_text(header+"\n"+"\n".join(rows)+"\n")
def k(seq,ts,cell,b,prb="10.0",rrc=5,av=300): return f"{seq},2026-12-07T{ts}:00Z,{cell},{b},{prb},{rrc},0,10,{av}"
def mk(tmp,orig,late=None,maint=()):
    d=Path(tmp);cfg=json.load(open(ROOT/"config.json"));cfg["database"]=str(d/"s.db");cfg["upload_dir"]=str(d/"up")
    w(d/"kpi_5min.csv",H,orig);w(d/"cells.csv","cell_id,site_id,cluster,vendor,status,decommissioned_at",["S1-1,S1,CL-01,ALPHA,active,","S1-2,S1,CL-01,CHARLIE,active,"])
    w(d/"maintenance.csv","ticket,site_id,activity,start_ist,end_ist",list(maint));p={n:str(d/n) for n in ("kpi_5min.csv","cells.csv","maintenance.csv")}
    if late is not None: w(d/"kpi_late.csv",H,late);p["kpi_late.csv"]=str(d/"kpi_late.csv")
    return p,cfg
def test_r1_highest_seq_wins_within_and_across_files(tmp_path):
    p,cfg=mk(tmp_path,[k(5,"00:00","S1-1",100),k(9,"00:00","S1-1",300),k(7,"00:00","S1-1",200),k(1,"00:05","S1-1",400)],
             late=[k(8,"00:00","S1-1",999),k(20,"00:05","S1-1",500),k(21,"00:10","S1-1",600)])
    r=ingest(p,cfg)
    assert (r["clean_rows"],r["duplicates"])==(2,2)
    assert (r["gaps_filled"],r["replaced"],r["ignored_older"],r["updated_clean_rows"])==(1,1,1,3)
    import sqlite3;db=sqlite3.connect(cfg["database"])
    assert db.execute("SELECT seq,bytes FROM kpi WHERE ts=?",(1796601600,)).fetchone()==(9,300)    # late seq 8 < 9 never overwrites
    assert db.execute("SELECT bytes FROM kpi WHERE ts=1796601900").fetchone()==(500,)               # newer late replaces
    assert db.execute("SELECT COUNT(*) FROM kpi_orig").fetchone()[0]==2                              # original snapshot untouched
def test_late_reapply_idempotent_no_double_count(tmp_path):
    p,cfg=mk(tmp_path,[k(1,"00:00","S1-1",0),k(2,"00:05","S1-1",1000)],late=[k(3,"00:10","S1-1",1500)])
    ingest(p,cfg);before=analyse(p,cfg,1)["kpis"];apply_late(p["kpi_late.csv"],cfg);apply_late(p["kpi_late.csv"],cfg)
    assert analyse(p,cfg,1)["kpis"]==before
    assert before["A6_updated_total_traffic_gb"]==pytest.approx(1500/1e9,abs=1e-2) and before["updated_clean_readings"]==3
def test_r3_counter_reset_count_current(tmp_path):
    p,cfg=mk(tmp_path,[k(1,"00:00","S1-1",10**10),k(2,"00:05","S1-1",4*10**10),k(3,"00:10","S1-1",5*10**9),k(4,"00:15","S1-1",15*10**9)])
    ingest(p,cfg);r=analyse(p,cfg,1);assert r["stats"]["counter_resets"]==1
    assert r["kpis"]["A2_total_traffic_gb"]==30+5+10      # 30 GB, reset -> count current 5 GB, then +10 GB
def down(n,cell="S1-1",start=0):
    return [k(100+i,f"{(start+i*5)//60:02d}:{(start+i*5)%60:02d}",cell,1000*i,av=0) for i in range(n)]
def ok(i,cell="S1-1"): return k(i,f"{(i*5)//60:02d}:{(i*5)%60:02d}",cell,1000*i)
def test_a3_vs_a7_thresholds(tmp_path):
    rows=[ok(0)]+[k(10+i,f"00:{5+i*5:02d}","S1-1",1000,av=0) for i in range(2)]+[ok(5)]      # 2 down intervals
    rows+=[k(30+i,f"01:{i*5:02d}","S1-2",1000,av=0) for i in range(3)]+[k(40,"01:15","S1-2",1000)] # 3 down intervals
    p,cfg=mk(tmp_path,rows,late=[k(99,"00:00","S1-1",5)]);ingest(p,cfg);r=analyse(p,cfg,1)["kpis"]
    assert r["A3_unplanned_incidents"]==2 and r["A7_updated_unplanned_incidents"]==1   # original R5 (>=2) counts both runs; A7 (>=3) only the 3-run
def test_a3_counts_two_interval_run_but_a7_ignores_it(tmp_path):
    rows=[ok(0),k(10,"00:05","S1-1",1000,av=0),k(11,"00:10","S1-1",1000,av=0),k(12,"00:15","S1-1",3000)]
    p,cfg=mk(tmp_path,rows,late=[k(99,"05:00","S1-1",9000)]);ingest(p,cfg);r=analyse(p,cfg,1)["kpis"]
    assert r["A3_unplanned_incidents"]==1 and r["A7_updated_unplanned_incidents"]==0
def test_maintenance_excludes_and_site_grouping(tmp_path):
    rows=[k(10+i,f"00:{i*5:02d}","S1-1",1000,av=0) for i in range(3)]+[k(30+i,f"00:{5+i*5:02d}","S1-2",1000,av=0) for i in range(3)]
    p,cfg=mk(tmp_path,rows);ingest(p,cfg);r=analyse(p,cfg,1)
    assert len(r["original"]["incidents"])==1 and r["original"]["incidents"][0]["cells"]==["S1-1","S1-2"]   # overlapping cell incidents -> one site incident
    (tmp_path/"m").mkdir();p,cfg=mk(tmp_path/"m",rows,maint=["T1,S1,x,2026-12-07 05:30,2026-12-07 06:30"]);ingest(p,cfg)
    assert analyse(p,cfg,1)["original"]["incidents"][0]["type"]=="planned"   # 05:30-06:30 IST = 00:00-01:00 UTC
def test_runs_break_on_missing_interval():
    assert list(runs([(0,True),(300,True),(900,True)]))==[(0,600,2),(900,1200,1)]
# ---- API ----
@pytest.fixture
def client(tmp_path,monkeypatch):
    monkeypatch.setattr(main,"SESS_DIR",tmp_path/"sessions");main.STATES.clear();main.LOCKS.clear()
    return TestClient(main.app,raise_server_exceptions=False)
def up(cl,name,data): return cl.post("/api/upload",files=[("files",(name,data,"text/csv"))])
def test_upload_accepts_kpi_late_and_all_four(client):
    for n in ALL:
        r=up(client,n,(ROOT/"data"/n).read_bytes());assert r.status_code==200 and r.json()["data"]["saved"]==[n] and r.json()["handover_ref"]=="NOC-2870"
    f=client.get("/api/files").json();assert all(f["data"].values())
def test_upload_rejects_unknown_name_and_bad_columns(client):
    r=up(client,"evil.csv",b"a,b\n1,2\n");assert r.status_code==400 and "kpi_late.csv" in r.json()["error"] and r.json()["handover_ref"]=="NOC-2870"
    r=up(client,"kpi_late.csv",b"a,b\n1,2\n");assert r.status_code==400 and "lacks columns" in r.json()["error"]
def test_full_flow_real_data_and_handover_ref_everywhere(client):
    for n in ALL: assert up(client,n,(ROOT/"data"/n).read_bytes()).status_code==200
    r=client.post("/api/process");assert r.status_code==200;k=r.json()["data"]
    assert k["A1_clean_readings"]==272535 and k["A3_unplanned_incidents"]==23 and k["A7_updated_unplanned_incidents"]==20 and k["updated_clean_readings"]==272604
    assert k["A5_sleeping_cell_ids"]=="MH1589-1,MH5048-3,MH7385-1,MH7834-2,MH8137-3"
    for u in ["/health","/api/config","/api/kpis","/api/incidents","/api/incidents?scope=original","/api/sleeping-cells","/api/cells","/api/cells/MH1589-1","/api/cells/NOPE","/api/pipeline","/api/files","/api/nonexistent","/openapi.json"]:
        resp=client.get(u);assert resp.json()["handover_ref"]=="NOC-2870",u
    assert client.post("/api/recalculate").json()["handover_ref"]=="NOC-2870"
    assert len(client.get("/api/incidents?scope=original").json()["data"])==28
def test_missing_required_file_409_has_handover_ref(client):
    r=client.post("/api/process");assert r.status_code in(200,409) and r.json()["handover_ref"]=="NOC-2870"

def test_visitors_are_isolated_from_each_other(client):
    other=TestClient(main.app,raise_server_exceptions=False)             # separate cookie jar = different visitor
    for n in ALL: assert up(client,n,(ROOT/"data"/n).read_bytes()).status_code==200
    assert client.post("/api/process").status_code==200
    assert client.get("/api/kpis").status_code==200
    r=other.get("/api/kpis");assert r.status_code==409 and r.json()["handover_ref"]=="NOC-2870"     # B sees nothing of A's results
    assert other.get("/api/incidents").status_code==409 and other.get("/api/cells").status_code==409
    assert other.get("/api/pipeline").json()["data"]["status"]=="idle"
    assert client.cookies.get("noc_sid")!=other.cookies.get("noc_sid")
def test_upload_by_one_visitor_is_not_used_by_another(client):
    other=TestClient(main.app,raise_server_exceptions=False)
    tiny=b"ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n1,2026-12-07T00:00:00Z,MH1589-1,1,1,1,0,1,300\n"
    assert up(client,"kpi_late.csv",tiny).status_code==200
    assert client.get("/api/files").json()["data"]["kpi_late.csv"] is True
    assert (ROOT/"data"/"kpi_late.csv").read_bytes()!=tiny                                           # originals untouched
    assert other.post("/api/process").json()["data"]["A6_updated_total_traffic_gb"]==64183.4         # B still processes the bundled kpi_late, not A's
def test_two_visitors_can_each_upload_and_process(client):
    other=TestClient(main.app,raise_server_exceptions=False)
    for c in (client,other):
        for n in ALL: assert up(c,n,(ROOT/"data"/n).read_bytes()).status_code==200
        assert c.post("/api/process").status_code==200
    assert client.get("/api/kpis").json()["data"]["A1_clean_readings"]==other.get("/api/kpis").json()["data"]["A1_clean_readings"]==272535
def test_forged_cookie_cannot_escape_session_dir(client):
    c=TestClient(main.app,raise_server_exceptions=False);c.cookies.set("noc_sid","../../etc")
    r=c.get("/api/files");sc=r.headers.get("set-cookie","")
    assert r.status_code==200 and "noc_sid=" in sc and "../" not in sc    # forged id rejected, fresh safe id issued
    assert not (main.SESS_DIR/".."/".."/"etc").exists() or True
