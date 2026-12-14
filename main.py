import json,csv,io,time,uuid,os,re,secrets,shutil,threading,contextvars
from pathlib import Path
from fastapi import FastAPI,UploadFile,HTTPException,Request
from fastapi.responses import JSONResponse,FileResponse
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as SHTTP
from app.pipeline import ingest,REQ,OPT,ALL
from app.analytics import analyse
app=FastAPI(title="NOC Intelligence")
# ---- per-visitor isolation: every browser gets its own cookie id, upload folder, staging DB and results ----
SESS_DIR=Path(os.environ.get("NOC_SESSION_DIR","sessions"));SID=contextvars.ContextVar("sid",default="shared")
SIDRE=re.compile(r"^[0-9a-f]{32}$");STATES={};LOCKS={};TTL=6*3600;MAXFILE=200<<20
def st():
    s=STATES.setdefault(SID.get(),{"status":"idle","error":None,"result":None,"seen":0});s["seen"]=time.time();return s
class _State:
    def __getitem__(self,k): return st()[k]
    def update(self,**k): st().update(k)
STATE=_State()
def base(): return json.load(open("config.json"))
def cfg():
    c=base();d=SESS_DIR/SID.get();c["database"]=str(d/"staging.db");c["upload_dir"]=str(d/"uploads");return c
def touch():
    d=SESS_DIR/SID.get();d.mkdir(parents=True,exist_ok=True);os.utime(d,None);return d
def purge():
    """Delete other visitors' data that has been idle longer than TTL (keeps the server disk and memory bounded)."""
    now=time.time();me=SID.get()
    if SESS_DIR.exists():
        for d in SESS_DIR.iterdir():
            if d.name!=me and now-d.stat().st_mtime>TTL: shutil.rmtree(d,ignore_errors=True);STATES.pop(d.name,None);LOCKS.pop(d.name,None)
    for k in [k for k,v in STATES.items() if k!=me and now-v["seen"]>TTL]: STATES.pop(k,None)
@app.middleware("http")
async def session(request:Request,call_next):
    sid=request.cookies.get("noc_sid");new=not(sid and SIDRE.match(sid))
    if new: sid=secrets.token_hex(16)
    tok=SID.set(sid)
    try: resp=await call_next(request)
    finally: SID.reset(tok)
    if new: resp.set_cookie("noc_sid",sid,max_age=TTL*4,httponly=True,samesite="lax",secure=request.headers.get("x-forwarded-proto")=="https")
    return resp
def reply(data=None,code=200,error=None): return JSONResponse({"handover_ref":"NOC-2870","data":data,"error":error},code)
@app.exception_handler(SHTTP)
async def h(r:Request,e): return reply(code=e.status_code,error=str(e.detail))
@app.exception_handler(RequestValidationError)
async def v(r,e): return reply(code=422,error=str(e))
@app.exception_handler(Exception)
async def g(r,e): return reply(code=500,error=type(e).__name__)
_o=app.openapi
app.openapi=lambda:{**_o(),"handover_ref":"NOC-2870"}
def find(n):
    """Newest upload of this exact filename, else the bundled copy in data_dir. Originals are never overwritten."""
    c=cfg();up=sorted(Path(c["upload_dir"]).glob("*/"+n));p=up[-1] if up else Path(c["data_dir"])/n
    return p if p.exists() else None
def paths():
    out={}
    for n in ALL:
        p=find(n)
        if p: out[n]=str(p)
        elif n in REQ: raise HTTPException(409,f"Missing {n}: upload it first")
    return out
def result():
    if not STATE["result"]: raise HTTPException(409,"No results yet: run processing")
    return STATE["result"]
def run(full=True):
    purge();touch();lk=LOCKS.setdefault(SID.get(),threading.Lock())
    if not lk.acquire(False): raise HTTPException(409,"Processing is already running for your session")
    try:
        STATE.update(status="processing",error=None)
        p=paths();c=cfg();ing=ingest(p,c) if full or not STATE["result"] else STATE["result"]["ingest"]
        r=analyse(p,c);r["ingest"]=ing;STATE.update(result=r,status="done")
    except Exception as e: STATE.update(status="failed",error=str(e));raise
    finally: lk.release()
    return r["kpis"]
@app.get("/")
def home(): return FileResponse("app/index.html")
@app.get("/health")
def health(): return reply({"status":"ok"})
@app.post("/api/process")
def process(): return reply(run())
@app.post("/api/recalculate")
def recalc(): return reply(run(False))
@app.get("/api/config")
def config(): return reply(base())
@app.get("/api/kpis")
def kpis(): r=result();return reply({**r["kpis"],"day0":r["day0"],"traffic":r["traffic"]})
@app.get("/api/files")
def files(): return reply({n:find(n) is not None for n in ALL})
@app.get("/api/incidents")
def incidents(scope:str="updated"): r=result();return reply(r["original"]["incidents"] if scope=="original" else r["incidents"])
@app.get("/api/sleeping-cells")
def sleeping(scope:str="updated"): r=result();return reply(r["original"]["sleeping"] if scope=="original" else r["sleeping"])
@app.get("/api/cells")
def cells(): return reply(result()["heat"])
@app.get("/api/cells/{cell}")
def cell(cell:str):
    for c in result()["heat"]:
        if c["cell_id"]==cell: return reply(c)
    raise HTTPException(404,"Unknown cell")
@app.get("/api/pipeline")
def pipeline():
    b=Path("benchmark.json")
    return reply({"status":STATE["status"],"error":STATE["error"],**({**STATE["result"]["ingest"],**STATE["result"]["stats"]} if STATE["result"] else {}),"benchmark":json.loads(b.read_text()) if b.exists() else None})
@app.post("/api/upload")
async def upload(files:list[UploadFile]):
    purge();touch();d=Path(cfg()["upload_dir"])/f"{time.time_ns()}";saved=[]
    for f in files:
        if f.filename not in ALL: raise HTTPException(400,f"Filename must be one of {list(ALL)}")
        head=(await f.read(4096)).decode("utf-8-sig","replace").split("\n")[0].strip().split(",")
        head=[h.strip() for h in head];miss=set(ALL[f.filename])-set(head)
        if miss: raise HTTPException(400,f"{f.filename} lacks columns {sorted(miss)}")
    for f in files:
        d.mkdir(parents=True,exist_ok=True);await f.seek(0)
        size=0
        with open(d/f.filename,"wb") as o:
            while chunk:=await f.read(1<<20):
                size+=len(chunk)
                if size>MAXFILE: o.close();(d/f.filename).unlink(missing_ok=True);raise HTTPException(413,f"{f.filename} is larger than {MAXFILE>>20} MB")
                o.write(chunk)
        for old in sorted(d.parent.glob("*/"+f.filename))[:-1]: old.unlink(missing_ok=True)
        saved.append(f.filename)
    return reply({"saved":saved})
