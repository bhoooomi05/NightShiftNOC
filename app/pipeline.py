import csv,sqlite3,calendar,time
from datetime import datetime
COLS="ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec".split(",")
REQ={"kpi_5min.csv":COLS,"cells.csv":"cell_id,site_id,cluster,vendor,status,decommissioned_at".split(","),"maintenance.csv":"ticket,site_id,start_ist,end_ist".split(",")}
def epoch(s): return calendar.timegm(datetime.strptime(s[:16].replace(" ","T"),"%Y-%m-%dT%H:%M").timetuple())
def ingest(paths,cfg):
    t=time.time();db=sqlite3.connect(cfg["database"])
    db.executescript("DROP TABLE IF EXISTS kpi;CREATE TABLE kpi(seq INT,ts INT,cell TEXT,bytes INT,prb REAL,rrc INT,drops INT,calls INT,avail INT,UNIQUE(cell,ts))")
    sql="INSERT INTO kpi VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(cell,ts) DO UPDATE SET seq=excluded.seq,bytes=excluded.bytes,prb=excluded.prb,rrc=excluded.rrc,drops=excluded.drops,calls=excluded.calls,avail=excluded.avail WHERE excluded.seq>=kpi.seq"
    n=late=0;latest={};batch=[]
    with open(paths["kpi_5min.csv"],newline="") as f:
        for r in csv.DictReader(f):
            ts=epoch(r["ts"]);c=r["cell_id"];n+=1
            late+=ts<latest.get(c,ts);latest[c]=max(ts,latest.get(c,ts))
            batch.append((int(r["ingest_seq"]),ts,c,int(r["dl_bytes_total"]),float(r["prb_util"]) if r["prb_util"] else None,*[int(r[k]) for k in COLS[5:]]))
            if len(batch)>=cfg["batch_size"]: db.executemany(sql,batch);batch=[]
    db.executemany(sql,batch);db.commit()
    clean=db.execute("SELECT COUNT(*) FROM kpi").fetchone()[0];db.close()
    return {"ingested_rows":n,"clean_rows":clean,"duplicates":n-clean,"late_arrivals":late,"ingest_seconds":round(time.time()-t,3)}
