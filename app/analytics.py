import csv,sqlite3,time
from concurrent.futures import ProcessPoolExecutor
from .pipeline import epoch
def runs(flags):
    """sorted (ts,bool) -> (start,end,count) of consecutive 5-minute True slots"""
    s=None
    for ts,v in flags:
        if s is not None and (not v or ts-e>300): yield s,e+300,n;s=None
        if v:
            if s is None: s,n=ts,0
            e,n=ts,n+1
    if s is not None: yield s,e+300,n
def merge(iv):
    out=[]
    for s,e,c in sorted(iv):
        if out and s<=out[-1][1]: out[-1][1]=max(e,out[-1][1]);out[-1][2].add(c)
        else: out.append([s,e,{c}])
    return out
def classify(s,e,w): return "planned" if any(a<=s and e<=b for a,b in w) else "unplanned"
def work(args):
    cells,cfg,day0=args
    db=sqlite3.connect(f"file:{cfg['database']}?mode=ro",uri=True);out=[]
    for c in cells:
        prev=None;resets=0;d={}
        mult=cfg["prb_multiplier"].get(c["vendor"],1)
        for ts,b,prb,rrc,av in db.execute("SELECT ts,bytes,prb,rrc,avail FROM kpi WHERE cell=? ORDER BY ts",(c["cell_id"],)):
            delta=0
            if prev is not None:
                delta=b-prev
                if delta<0: resets+=1;delta=b if cfg["counter_reset"]=="count_current" else 0
            prev=b;d[ts]=(delta,None if prb is None else prb*mult,rrc,av)
        down={t:v[3]<=cfg["down_avail_sec"] for t,v in d.items()}
        if not cfg["missing_breaks_incident"]:
            last=False;down={t:(last:=down.get(t,last)) for t in range(day0,day0+172800,300)}
        inc=[(s,e,c["cell_id"]) for s,e,n in runs(sorted(down.items())) if n>=cfg["min_down_intervals"]]
        sleep=None
        if c["status"]!="decommissioned" and not c["decommissioned_at"]:
            flags=[(t,v[0]==0 and v[3]>cfg["down_avail_sec"] and d.get(t-86400,(0,))[0]>0) for t,v in d.items() if t>=day0+86400]
            for s,e,n in runs(flags):
                if n<cfg["sleep_min_intervals"] or (sleep and n*5<=sleep["zero_minutes"]): continue
                cur=[d[t] for t in range(s,e,300)];g1=sum(d[t-86400][0] for t in range(s,e,300))/1e9
                if g1<cfg["sleep_day1_min_gb"]: continue
                avg=lambda k:round(sum(x[k] or 0 for x in cur)/n,2)
                sleep={"cell_id":c["cell_id"],"start":s,"end":e,"zero_minutes":n*5,"day1_gb":round(g1,2),"day2_gb":0,"availability_sec":avg(3),"prb":avg(1),"rrc":avg(2),
                  "reason":f"Zero traffic for {n*5} min while available; same Day 1 slots carried {g1:.1f} GB; not decommissioned"}
        out.append({"cell":c,"d":d,"inc":inc,"resets":resets,"sleep":sleep})
    db.close();return out
def analyse(paths,cfg,workers=None):
    w=workers or cfg["workers"];t=time.time()
    cells=list(csv.DictReader(open(paths["cells.csv"])))
    db=sqlite3.connect(cfg["database"]);lo,hi=db.execute("SELECT MIN(ts),MAX(ts) FROM kpi").fetchone();db.close()
    day0=lo//86400*86400;sites=sorted({c["site_id"] for c in cells})
    parts=[]
    for i in range(w):
        mine=set(sites[i::w]);parts.append(([c for c in cells if c["site_id"] in mine],cfg,day0))
    if w==1: res=work(parts[0])
    else:
        with ProcessPoolExecutor(w) as ex: res=[r for p in ex.map(work,parts) for r in p]
    res.sort(key=lambda r:r["cell"]["cell_id"])
    off=cfg["ist_offset_minutes"]*60;win={};bysite={}
    for m in csv.DictReader(open(paths["maintenance.csv"])): win.setdefault(m["site_id"],[]).append((epoch(m["start_ist"])-off,epoch(m["end_ist"])-off))
    for r in res: bysite.setdefault(r["cell"]["site_id"],[]).extend(r["inc"])
    incidents=[]
    for s,iv in sorted(bysite.items()):
        for a,b,cs in merge(iv):
            k=classify(a,b,win.get(s,[]))
            incidents.append({"site_id":s,"start":a,"end":b,"minutes":(b-a)//60,"cells":sorted(cs),"type":k,"reason":"Fully inside a maintenance window" if k=="planned" else "Not fully contained in a maintenance window"})
    traffic=[0]*576;heat=[];ps=pn=n=0
    for r in res:
        row=[None]*576
        for ts,(dl,p,_,av) in r["d"].items():
            i=(ts-day0)//300;n+=1
            if p is not None: ps+=p;pn+=1
            if i<576: traffic[i]+=dl/1e9;row[i]=-1 if av<=cfg["down_avail_sec"] else (None if p is None else round(p))
        heat.append({**{k:r["cell"][k] for k in ("cell_id","site_id","cluster","vendor")},"v":row})
    sleep=[r["sleep"] for r in res if r["sleep"]];sec=time.time()-t
    stats={"workers":w,"analytics_seconds":round(sec,3),"readings_per_second":round(n/sec),"counter_resets":sum(r["resets"] for r in res),"missing_readings":len(cells)*((hi-lo)//300+1)-n}
    kpis={"A1_clean_readings":n,"A2_total_traffic_gb":round(sum(traffic),2),"A3_unplanned_incidents":sum(i["type"]=="unplanned" for i in incidents),"A4_mean_prb":round(ps/pn,3),"A5_sleeping_cells":len(sleep)}
    return {"kpis":kpis,"incidents":incidents,"sleeping":sleep,"stats":stats,"heat":heat,"day0":day0,"traffic":[round(x,2) for x in traffic]}
