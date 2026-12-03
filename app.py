import os
import json
import hmac
import hashlib
import sqlite3
import re
import time
import asyncio
import logging
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse

APP = FastAPI(title="FalconBull Telegram Forwarder", version="1.3.0")
logger = logging.getLogger("falconbull.forwarder")
# Render Free has a writable ephemeral filesystem. Ignore legacy /var/data values.
_configured_db_path = os.getenv("DB_PATH", "")
DB_PATH = (_configured_db_path if _configured_db_path and not _configured_db_path.startswith("/var/data/")
           else "/tmp/falconbull_events.sqlite3")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
DETAILED_EXIT_ENABLED = os.getenv("DETAILED_EXIT_ENABLED", "true").lower() in ("1", "true", "yes", "on")
MAX_BODY_BYTES = int(os.getenv("MAX_BODY_BYTES", "20000"))
DEDUP_WINDOW_SECONDS = max(30, int(os.getenv("DEDUP_WINDOW_SECONDS", "180")))
TELEGRAM_TIMEOUT_SECONDS = max(5, int(os.getenv("TELEGRAM_TIMEOUT_SECONDS", "12")))
_memory_seen: dict[str, float] = {}

def db():
    folder = os.path.dirname(DB_PATH)
    if folder:
        os.makedirs(folder, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=3)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=3000")
    con.execute("""CREATE TABLE IF NOT EXISTS events (
      event_key TEXT PRIMARY KEY, received_at REAL NOT NULL, received_iso TEXT NOT NULL,
      kind TEXT, symbol TEXT, strategy TEXT, reason TEXT, telegram_text TEXT,
      status TEXT NOT NULL, telegram_message_id TEXT
    )""")
    con.commit()
    return con

def pick(p: dict, *keys, default=""):
    for key in keys:
        v = p.get(key)
        if v is not None and str(v).strip():
            return str(v).strip()
    return default

def optional_bool(p: dict, *keys):
    """Return a parsed payload boolean, or None when the field is not supplied."""
    for key in keys:
        if key not in p or p[key] is None:
            continue
        value = p[key]
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in ("1", "true", "yes", "on", "enabled"):
            return True
        if normalized in ("0", "false", "no", "off", "disabled"):
            return False
    return None

def is_exit_report(kind: str, message: str) -> bool:
    """Identify exit reports without matching TP/SL fields in normal entry alerts."""
    normalized_kind = str(kind or "").strip().lower().replace("-", "_").replace(" ", "_")
    if normalized_kind in ("exit", "trade_exit", "exit_report", "closed_trade", "close"):
        return True
    return bool(re.search(r"\\b(?:LONG|SHORT)\\s+EXIT\\b|\\bEXIT\\s+(?:REPORT|NOTIFICATION)\\b", message, re.I))

def is_take_profit_or_stop_loss(reason: str, message: str) -> bool:
    """Detect TP/SL reasons only in an already-identified exit report."""
    candidate = str(reason or "").strip()
    if not candidate:
        match = re.search(r"(?:EXIT\\s+REASON|REASON)\\s*[:=]\\s*([^\\r\\n|]+)", message, re.I)
        candidate = match.group(1).strip() if match else ""
    normalized = re.sub(r"[^a-z0-9]+", " ", candidate.lower()).strip()
    return bool(re.match(r"^(?:sl|stop loss|stoploss|tp|take profit|takeprofit)(?:$|\\s)", normalized))

def classify(p: dict, raw: str):
    text = pick(p, "text", "alert_message", "message", "content", default=raw)
    kind = pick(p, "event", "kind", "type", "action").lower()
    reason = pick(p, "exit_reason", "reason", "comment", "exitReason")
    symbol = pick(p, "symbol", "ticker", "pair", "instrument")
    strategy = pick(p, "strategy", "strategy_name", "signal_label", "label")
    upper = (kind + " " + reason + " " + text).upper()
    if not kind:
        kind = "exit" if any(x in upper for x in ("EXIT", "CLOSE", "STOP-LOSS", "STOP LOSS", "TAKE-PROFIT", "TAKE PROFIT")) else ("entry" if any(x in upper for x in ("ENTRY", "LONG", "SHORT")) else "text")
    if not reason:
        for token, val in (
            ("STOP-LOSS", "stop-loss"), ("STOP LOSS", "stop-loss"), ("STOPLOSS", "stop-loss"),
            ("TAKE-PROFIT", "take-profit"), ("TAKE PROFIT", "take-profit"), ("TAKEPROFIT", "take-profit"),
            ("EQUITY GUARD", "equity guard"), ("TIME EXIT", "time exit"), ("OVERNIGHT", "overnight exit")
        ):
            if token in upper:
                reason = val
                break
    if not reason:
        reason_match = re.search(r"(?:EXIT\\s+REASON|REASON)\\s*[:=]\\s*([^\\r\\n|]+)", text, re.I)
        if reason_match:
            reason = reason_match.group(1).strip()
    if not symbol:
        m = re.search(r"\b(XAUUSDT|XAGUSDT|BTCUSDT|ETHUSDT)\b", upper)
        if m:
            symbol = m.group(1)
    if not strategy:
        m = re.search(r"(?:STRATEGY|SIGNAL LABEL)\s*[:=]\s*([^\n|]+)", text, re.I)
        if m:
            strategy = m.group(1).strip()
    return kind, symbol, strategy, reason, text

def parse_body(raw: str):
    try:
        p = json.loads(raw)
        if isinstance(p, dict):
            if isinstance(p.get("message"), dict):
                p = {**p, **p["message"]}
            return p
    except Exception:
        pass
    return {"text": raw}

def claim_event(event_key: str, kind: str, symbol: str, strategy: str, reason: str, message: str):
    """Atomically reserve an event before Telegram send, suppressing TradingView retries."""
    now = time.time()
    now_iso = datetime.now(timezone.utc).isoformat()
    con = db()
    try:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute("SELECT received_at,status FROM events WHERE event_key=?", (event_key,)).fetchone()
        if row and now - float(row[0]) < DEDUP_WINDOW_SECONDS and row[1] in ("processing", "sent"):
            con.commit()
            return False, row[1]
        con.execute("""INSERT INTO events(event_key,received_at,received_iso,kind,symbol,strategy,reason,telegram_text,status)
          VALUES(?,?,?,?,?,?,?,?, 'processing')
          ON CONFLICT(event_key) DO UPDATE SET received_at=excluded.received_at, received_iso=excluded.received_iso,
          kind=excluded.kind,symbol=excluded.symbol,strategy=excluded.strategy,reason=excluded.reason,
          telegram_text=excluded.telegram_text,status='processing',telegram_message_id=NULL""",
          (event_key, now, now_iso, kind, symbol, strategy, reason, message[:4000]))
        con.execute("DELETE FROM events WHERE received_at < ?", (now - 7 * 86400,))
        con.commit()
        return True, "processing"
    finally:
        con.close()

def finish_event(event_key: str, status: str, message_id: str = ""):
    con = db()
    try:
        con.execute("UPDATE events SET status=?, telegram_message_id=? WHERE event_key=?", (status, message_id, event_key))
        con.commit()
    finally:
        con.close()

async def deliver_telegram_background(event_key: str, message: str):
    """Send after returning HTTP 200; TradingView cancels webhook requests after 3 seconds."""
    last_error = None
    for attempt in range(1, 4):
        try:
            result = await send_telegram(message)
            message_id = str((result.get("result") or {}).get("message_id", ""))
            try:
                finish_event(event_key, "sent", message_id)
            except Exception:
                logger.exception("Telegram sent, but event status could not be saved")
            logger.info("Telegram delivery succeeded event=%s attempt=%s", event_key[:12], attempt)
            return
        except Exception as exc:
            last_error = exc
            logger.warning("Telegram attempt %s/3 failed event=%s error=%s", attempt, event_key[:12], type(exc).__name__)
            if attempt < 3:
                await asyncio.sleep(attempt * 0.5)
    try:
        finish_event(event_key, "failed", "")
    except Exception:
        logger.exception("Failed to record Telegram delivery failure")
    logger.error("Telegram delivery failed event=%s error=%s", event_key[:12], type(last_error).__name__ if last_error else "unknown")

async def send_telegram(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise RuntimeError("Telegram credentials are not configured")
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient(timeout=TELEGRAM_TIMEOUT_SECONDS) as client:
        response = await client.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text, "disable_web_page_preview": True})
        response.raise_for_status()
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError("Telegram API rejected message")
        return data

@APP.get("/")
async def root():
    return {"service": "falconbull-telegram-forwarder", "version": APP.version, "status": "ok"}

@APP.get("/health")
async def health():
    db_ok = True
    try:
        con = db()
        con.close()
    except Exception:
        db_ok = False
    return {"status": "ok" if db_ok else "degraded", "database_writable": db_ok,
            "telegram_configured": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
            "webhook_secret_configured": bool(WEBHOOK_SECRET),
            "detailed_exit_enabled": DETAILED_EXIT_ENABLED,
            "dedup_window_seconds": DEDUP_WINDOW_SECONDS}

@APP.get("/events")
async def events(limit: int = 25):
    try:
        con = db()
        try:
            rows = con.execute("SELECT received_iso,kind,symbol,strategy,reason,status,telegram_message_id FROM events ORDER BY received_at DESC LIMIT ?", (max(1, min(limit, 100)),)).fetchall()
            keys = ("received_at", "kind", "symbol", "strategy", "reason", "status", "telegram_message_id")
            return {"events": [dict(zip(keys, row)) for row in rows]}
        finally:
            con.close()
    except Exception as exc:
        return JSONResponse({"events": [], "warning": f"event history unavailable: {type(exc).__name__}"}, status_code=200)

@APP.post("/webhook")
async def webhook(request: Request, background_tasks: BackgroundTasks):
    raw = await request.body()
    if len(raw) > MAX_BODY_BYTES:
        raise HTTPException(413, "Payload too large")
    raw_text = raw.decode("utf-8", errors="replace")
    payload = parse_body(raw_text)
    supplied = request.headers.get("X-Webhook-Secret", "") or str(payload.get("secret", ""))
    if WEBHOOK_SECRET and not hmac.compare_digest(supplied, WEBHOOK_SECRET):
        raise HTTPException(401, "Invalid webhook secret")

    message = pick(payload, "text", "alert_message", "message", "content", default=raw_text).strip()
    if not message:
        raise HTTPException(400, "Empty message")

    # TradingView can emit this unresolved template when an alert is configured
    # with the wrong trigger type. Never forward it as a Telegram message.
    if message.strip() == "{{strategy.order.alert_message}}":
        logger.warning("Ignored unresolved TradingView order-alert placeholder")
        return JSONResponse({"ok": True, "ignored": True, "reason": "unresolved_order_alert_placeholder"})
    kind, symbol, strategy, reason, classified_text = classify(payload, raw_text)
    is_forced_close = message.lstrip().lower().startswith("/close")
    if is_forced_close:
        # Forced-close commands are operational instructions, not detailed exit reports.
        # Always forward them even when detailed exit reporting is disabled.
        kind = "forced_close"
    elif is_exit_report(kind, message):
        if is_take_profit_or_stop_loss(reason, message):
            logger.info("Ignored TP/SL exit notification symbol=%s reason=%s", symbol, reason or "parsed_from_message")
            return JSONResponse({"ok": True, "ignored": True, "reason": "tp_sl_exit_suppressed"})
        payload_detail_enabled = optional_bool(
            payload, "detailed_exit_enabled", "enable_detailed_exit_notification"
        )
        if not DETAILED_EXIT_ENABLED or payload_detail_enabled is False:
            logger.info("Ignored detailed exit report because reporting is disabled symbol=%s", symbol)
            return JSONResponse({"ok": True, "ignored": True, "reason": "detailed_exit_reporting_disabled"})

    supplied_id = pick(payload, "event_id", "idempotency_key", "alert_id") or request.headers.get("X-Idempotency-Key", "")
    event_key = hashlib.sha256(supplied_id.encode("utf-8")).hexdigest() if supplied_id else hashlib.sha256(raw).hexdigest()

    try:
        claimed, prior_status = claim_event(event_key, kind, symbol, strategy, reason, message or classified_text)
    except Exception:
        now = time.time()
        for key, seen_at in list(_memory_seen.items()):
            if now - seen_at > DEDUP_WINDOW_SECONDS:
                _memory_seen.pop(key, None)
        if event_key in _memory_seen:
            return JSONResponse({"ok": True, "duplicate": True, "status": "already_seen"})
        _memory_seen[event_key] = now
        claimed, prior_status = True, "memory_fallback"

    if not claimed:
        return JSONResponse({"ok": True, "duplicate": True, "status": prior_status})

    # Return immediately; Telegram is sent after the HTTP response.
    background_tasks.add_task(deliver_telegram_background, event_key, message)
    return JSONResponse({"ok": True, "duplicate": False, "kind": kind, "symbol": symbol,
                         "status": "accepted_for_telegram_delivery"})
