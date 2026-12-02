# FalconBull Telegram Forwarder

Standalone FastAPI webhook relay from TradingView to one shared Telegram channel. It does not connect to Binance or place trades.

## Behavior
- Entry/informational messages are forwarded unchanged.
- Non-stop-loss exit: sends `/close` (configurable).
- Stop-loss exit: never sends `/close`.
- Detailed report is controlled per payload by `detailed_exit_enabled` / `enable_detailed_exit_notification`; otherwise Render `DETAILED_EXIT_ENABLED` applies.
- SQLite event log records webhook processing.

## Render deployment
Build: `pip install -r requirements.txt`
Start: `uvicorn app:APP --host 0.0.0.0 --port $PORT`
Health endpoint: `/health`

Set environment variables: `WEBHOOK_SECRET`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `CLOSE_COMMAND_TEMPLATE=/close`, `DETAILED_EXIT_ENABLED=true`, and optionally `DB_PATH`.

TradingView webhook URL: `https://YOUR-SERVICE.onrender.com/webhook`.

## Required structured exit payload
```json
{
  "secret": "YOUR_WEBHOOK_SECRET",
  "event": "exit",
  "symbol": "XAUUSDT",
  "strategy": "Signal Label value",
  "side": "LONG",
  "exit_reason": "take-profit",
  "entry": "123.45",
  "exit_price": "124.50",
  "profit": "+1.05 USDT",
  "r_multiple": "+1.00R",
  "move_percent": "+0.85%",
  "detailed_exit_enabled": true,
  "detailed_report": "Readable exit report text"
}
```
For a stop-loss set `exit_reason` to `stop-loss`; the service suppresses `/close`. Pine must include the current detailed-notification checkbox value in the payload for per-alert control. The service cannot read TradingView's settings on its own.

Test in a private Telegram channel first. This is a Telegram message relay only.