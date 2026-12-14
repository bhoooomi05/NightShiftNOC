import csv,sqlite3,calendar,time
from datetime import datetime
COLS="ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec".split(",")
REQ={"kpi_5min.csv":COLS,"cells.csv":"cell_id,site_id,cluster,vendor,status,decommissioned_at".split(","),"maintenance.csv":"ticket,site_id,start_ist,end_ist".split(",")}
OPT={"kpi_late.csv":COLS}              # late-arriving KPI rows: optional for processing, but needed for A6/A7
ALL={**REQ,**OPT}
def epoch(s): return calendar.timegm(datetime.strptime(s[:16].replace(" ","T"),"%Y-%m-%dT%H:%M").timetuple())
# R1 across BOTH files: one row per (cell,ts); the highest ingest_seq wins, an older/equal seq never overwrites.
SQL="INSERT INTO kpi VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(cell,ts) DO UPDATE SET seq=excluded.seq,bytes=excluded.bytes,prb=excluded.prb,rrc=excluded.rrc,drops=excluded.drops,calls=excluded.calls,avail=excluded.avail WHERE excluded.seq>kpi.seq"
def row(r):
    return (int(r["ingest_seq"]),epoch(r["ts"]),r["cell_id"],int(r["dl_bytes_total"]),float(r["prb_util"]) if r["prb_util"] else None,*[int(r[k]) for k in COLS[5:]])
def apply_late(path,cfg,db=None):
    """Stream kpi_late.csv row by row into the staging table (highest ingest_seq wins; never replaces newer with older)."""
    own=db is None
    if own: db=sqlite3.connect(cfg["database"])
    out={"late_file_rows":0,"gaps_filled":0,"replaced":0,"ignored_older":0,"ignored_same":0}
    with open(path,newline="",encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            x=row(r);out["late_file_rows"]+=1
            old=db.execute("SELECT seq FROM kpi WHERE cell=? AND ts=?",(x[2],x[1])).fetchone()
            out["gaps_filled" if not old else "replaced" if x[0]>old[0] else "ignored_older" if x[0]<old[0] else "ignored_same"]+=1
            db.execute(SQL,x)
    db.commit()
    if own: db.close()
    return out
def ingest(paths,cfg):
    t=time.time();db=sqlite3.connect(cfg["database"])
    db.executescript("DROP TABLE IF EXISTS kpi;DROP TABLE IF EXISTS kpi_orig;CREATE TABLE kpi(seq INT,ts INT,cell TEXT,bytes INT,prb REAL,rrc INT,drops INT,calls INT,avail INT,UNIQUE(cell,ts))")
    n=late=0;latest={};batch=[]
    with open(paths["kpi_5min.csv"],newline="",encoding="utf-8-sig") as f:   # streamed row by row
        for r in csv.DictReader(f):
            x=row(r);ts,c=x[1],x[2];n+=1
            late+=ts<latest.get(c,ts);latest[c]=max(ts,latest.get(c,ts))
            batch.append(x)
            if len(batch)>=cfg["batch_size"]: db.executemany(SQL,batch);batch=[]
    db.executemany(SQL,batch);db.commit()
    base=db.execute("SELECT COUNT(*) FROM kpi").fetchone()[0];dup=n-base
    # snapshot of the original feed (R1 applied) so A1-A5 stay "original" after late data is merged
    db.executescript("CREATE TABLE kpi_orig AS SELECT * FROM kpi;CREATE UNIQUE INDEX kpi_orig_i ON kpi_orig(cell,ts)")
    out={"ingested_rows":n,"clean_rows":base,"duplicates":dup,"late_arrivals":late,"late_file_present":False}
    if "kpi_late.csv" in paths:
        out.update(apply_late(paths["kpi_late.csv"],cfg,db));out["late_file_present"]=True
    out["updated_clean_rows"]=db.execute("SELECT COUNT(*) FROM kpi").fetchone()[0];db.close()
    out["ingest_seconds"]=round(time.time()-t,3)
    return out