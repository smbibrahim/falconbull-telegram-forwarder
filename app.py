import os, json, hmac, hashlib, sqlite3, re
from datetime import datetime, timezone
from typing import Any
import httpx
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse

APP = FastAPI(title="FalconBull Telegram Forwarder", version="1.0.0")
DB_PATH = os.getenv("DB_PATH", "/var/data/falconbull_events.db")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
CLOSE_COMMAND_TEMPLATE = os.getenv("CLOSE_COMMAND_TEMPLATE", "/close {symbol}")
DETAILED_EXIT_ENABLED = os.getenv("DETAILED_EXIT_ENABLED", "true").lower() in ("1","true","yes","on")
MAX_BODY_BYTES = int(os.getenv("MAX_BODY_BYTES", "20000"))

def db():
    folder = os.path.dirname(DB_PATH)
    if folder: os.makedirs(folder, exist_ok=True)
    con = sqlite3.connect(DB_PATH)
    con.execute("""CREATE TABLE IF NOT EXISTS events (
      id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT UNIQUE, received_at TEXT,
      kind TEXT, symbol TEXT, strategy TEXT, reason TEXT, telegram_text TEXT, status TEXT
    )""")
    return con

def pick(p: dict, *keys, default=""):
    for key in keys:
        v = p.get(key)
        if v is not None and str(v).strip(): return str(v).strip()
    return default

def classify(p: dict, raw: str):
    text = pick(p, "text", "alert_message", "message", "content", default=raw)
    kind = pick(p, "event", "kind", "type", "action").lower()
    reason = pick(p, "exit_reason", "reason", "comment", "exitReason")
    symbol = pick(p, "symbol", "ticker", "pair", "instrument")
    strategy = pick(p, "strategy", "strategy_name", "signal_label", "label")
    upper = (kind+" "+reason+" "+text).upper()
    if not kind:
        kind = "exit" if any(x in upper for x in ("EXIT","CLOSE","STOP-LOSS","STOP LOSS","TAKE-PROFIT","TAKE PROFIT")) else ("entry" if any(x in upper for x in ("ENTRY","LONG","SHORT")) else "text")
    if not reason:
        for token,val in (("STOP-LOSS","stop-loss"),("STOP LOSS","stop-loss"),("TAKE-PROFIT","take-profit"),("TAKE PROFIT","take-profit"),("EQUITY GUARD","equity guard"),("TIME EXIT","time exit"),("OVERNIGHT","overnight exit")):
            if token in upper: reason=val; break
    if not symbol:
        m=re.search(r"\b(XAUUSDT|XAGUSDT|BTCUSDT|ETHUSDT)\b",upper)
        if m: symbol=m.group(1)
    if not strategy:
        m=re.search(r"(?:STRATEGY|SIGNAL LABEL)\s*[:=]\s*([^\n|]+)",text,re.I)
        if m: strategy=m.group(1).strip()
    return kind,symbol,strategy,reason,text

def parse_body(raw: str):
    try:
        p=json.loads(raw)
        if isinstance(p,dict):
            if isinstance(p.get("message"),dict): p={**p,**p["message"]}
            return p
    except Exception: pass
    return {"text":raw}

async def send_telegram(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise RuntimeError("Telegram credentials are not configured")
    url=f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient(timeout=15) as client:
        r=await client.post(url,json={"chat_id":TELEGRAM_CHAT_ID,"text":text,"disable_web_page_preview":True})
        r.raise_for_status()
        data=r.json()
        if not data.get("ok"): raise RuntimeError("Telegram API rejected message")
        return data

def save_event(raw: bytes, kind, symbol, strategy, reason, message, status):
    con=db()
    try:
        con.execute("INSERT OR IGNORE INTO events(event_key,received_at,kind,symbol,strategy,reason,telegram_text,status) VALUES(?,?,?,?,?,?,?,?)",
          (hashlib.sha256(raw).hexdigest(),datetime.now(timezone.utc).isoformat(),kind,symbol,strategy,reason,message[:4000],status))
        con.commit()
    finally: con.close()

@APP.get("/")
async def root(): return {"service":"falconbull-telegram-forwarder","version":"1.0.0","status":"ok"}

@APP.get("/health")
async def health():
    return {"status":"ok","telegram_configured":bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
      "webhook_secret_configured":bool(WEBHOOK_SECRET),"detailed_exit_enabled":DETAILED_EXIT_ENABLED}

@APP.get("/events")
async def events(limit:int=25):
    con=db()
    try:
        rows=con.execute("SELECT id,received_at,kind,symbol,strategy,reason,status FROM events ORDER BY id DESC LIMIT ?",(max(1,min(limit,100)),)).fetchall()
        keys=("id","received_at","kind","symbol","strategy","reason","status")
        return {"events":[dict(zip(keys,row)) for row in rows]}
    finally: con.close()

@APP.post("/webhook")
async def webhook(request:Request):
    raw=await request.body()
    if len(raw)>MAX_BODY_BYTES: raise HTTPException(413,"Payload too large")
    raw_text=raw.decode("utf-8",errors="replace")
    p=parse_body(raw_text)
    supplied=request.headers.get("X-Webhook-Secret","") or str(p.get("secret",""))
    if WEBHOOK_SECRET and not hmac.compare_digest(supplied,WEBHOOK_SECRET):
        raise HTTPException(401,"Invalid webhook secret")

    # Cornix manual-close commands are sent only by Pine's forced-exit events.
    # TP and SL order-fill alerts are not close commands and must never trigger /close.
    message=pick(p,"text","alert_message","message","content",default=raw_text).strip()
    if message.lower().startswith("/close"):
        await send_telegram(message)
        kind,symbol,strategy,reason,original=classify(p,raw_text)
        save_event(raw, "forced_close", symbol, strategy, reason, message, "close_command_forwarded")
        return JSONResponse({"ok":True,"kind":"forced_close","symbol":symbol,"status":"close_command_forwarded"})

    kind,symbol,strategy,reason,text=classify(p,raw_text)
    # Entry alerts and detailed exit reports are forwarded as received.
    # An EXIT JSON object is a report, not an instruction to close a Cornix position.
    await send_telegram(message or text)
    status="forwarded"
    save_event(raw,kind,symbol,strategy,reason,message or text,status)
    return JSONResponse({"ok":True,"kind":kind,"symbol":symbol,"status":status})
