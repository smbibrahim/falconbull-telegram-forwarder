# FalconBull Telegram Forwarder

Standalone FastAPI webhook relay from TradingView to one shared Telegram channel. It does not connect to Binance or place trades.

## Alert routing

- Gold `XAUUSDT` and Silver `XAGUSDT` use the same webhook service.
- Entry and informational messages are forwarded unchanged.
- A message beginning with `/close` is treated as a forced-close command and forwarded unchanged. This includes `/close xauusdt` and `/close xagusdt`.
- TP/SL exit notifications are suppressed server-side. TP/SL entry fields are not filtered because the filter only runs on messages classified as exit reports.
- Detailed exit reports (for example Time Exit, Overnight Exit, or Equity Guard) are forwarded only when the Render environment variable `DETAILED_EXIT_ENABLED=true`.
- For structured JSON reports, `detailed_exit_enabled` or `enable_detailed_exit_notification` may additionally disable an individual report. A payload setting cannot override a Render-level `DETAILED_EXIT_ENABLED=false`.
- Forced `/close` commands are not controlled by the detailed-report switch; a close command still passes when detailed reporting is disabled.
- The unresolved literal TradingView placeholder `{{strategy.order.alert_message}}` is ignored.
- SQLite event logging and duplicate-request suppression protect against repeated webhook delivery.

## Render deployment

Build: `pip install -r requirements.txt`

Start: `uvicorn app:APP --host 0.0.0.0 --port $PORT`

Health endpoint: `/health`

Set environment variables: `WEBHOOK_SECRET`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, and `DETAILED_EXIT_ENABLED=true`. `DB_PATH` is optional.

TradingView webhook URL: `https://YOUR-SERVICE.onrender.com/webhook`.

## Structured exit payload example

```json
{
  "secret": "YOUR_WEBHOOK_SECRET",
  "event": "exit",
  "symbol": "XAUUSDT",
  "strategy": "GOLD",
  "side": "LONG",
  "exit_reason": "time exit",
  "detailed_exit_enabled": true,
  "text": "Readable exit report text"
}
```

Use `exit_reason: "take-profit"` or `exit_reason: "stop-loss"` for TP/SL test cases; the forwarder will acknowledge and suppress those reports. A forced-close instruction should be sent as the message text `/close xauusdt` or `/close xagusdt`.

For plain-text Pine Script alerts, the Render `DETAILED_EXIT_ENABLED` setting is the master switch for detailed reports because the plain-text message does not carry a separate checkbox value. The forwarder does not read TradingView Inputs directly.

## Testing

Test with a private Telegram channel before production use. Verify both symbols, TP/SL suppression, forced-close delivery, and detailed-report enable/disable behavior. This service is a Telegram message relay only.
