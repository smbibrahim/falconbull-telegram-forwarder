# FalconBull Telegram Forwarder

Standalone FastAPI webhook relay from TradingView to one shared Telegram channel. It does not connect to Binance or place trades.

## Gold and Silver alert routing

- Gold `XAUUSDT` and Silver `XAGUSDT` use the same webhook service.
- Entry messages are synchronized using the TradingView order-fill price and filled contracts before forwarding to Telegram.
- The Gold XAU v1.8.11 and Silver XAG v1.8.11 companion scripts send the metadata required by the forwarder: SL mode, SL percentage, RR, tick size and range bounds. The forwarder reconstructs active Entry/SL/TP using the TradingView strategy-emulator fill, then strips internal metadata before forwarding.
- A message beginning with `/close` is treated as a forced-close command and forwarded unchanged after internal fill metadata is removed. This includes `/close xauusdt` and `/close xagusdt`.
- TP/SL order-fill alerts are recorded in the SQLite `events` table with status `suppressed`; they are acknowledged to TradingView but are not sent to Telegram.
- Entry messages that contain TP/SL fields are not suppressed.
- Detailed forced-exit reports (Time Exit, Overnight Exit, Equity Guard) are forwarded only when Render `DETAILED_EXIT_ENABLED=true`.
- For structured JSON detailed reports, `detailed_exit_enabled` or `enable_detailed_exit_notification` can additionally disable one report.
- The unresolved literal TradingView placeholder `{{strategy.order.alert_message}}` is ignored.
- Duplicate requests are suppressed, including already-suppressed TP/SL events.

## Required TradingView alert setup

Select the strategy alert condition **Order fills and alert() function calls**.

For either the Gold or Silver fill-synchronized Pine script, set the TradingView Message field to exactly:

```text
{{strategy.order.alert_message}}
__FB_FILL_PRICE__={{strategy.order.price}}
__FB_FILL_QTY__={{strategy.order.contracts}}
```

Webhook URL:

`https://falconbull-telegram-forwarder-7rdn.onrender.com/webhook`

The alert's order-price placeholder is the TradingView broker-emulator fill price, not a guaranteed Binance/Cornix execution fill. Actual exchange fills can differ slightly because of slippage and execution timing.

## Render deployment

Build: `pip install -r requirements.txt`

Start: `uvicorn app:APP --host 0.0.0.0 --port $PORT`

Health endpoint: `/health`

Environment variables: `WEBHOOK_SECRET`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, and `DETAILED_EXIT_ENABLED=true`. `DB_PATH` is optional.

## Event inspection

Open `/events` to inspect recent records. TP/SL events should appear with:
- `kind: "exit"`
- `reason: "stop-loss"` or `"take-profit"`
- `status: "suppressed"`

Entry events are recorded as normal and forwarded to Telegram. Forced-close messages are forwarded.

## Testing

Test with a private Telegram channel and Binance demo first. Verify entry prices/SL/TP in the forwarded message, confirm SL/TP events appear in `/events` as suppressed, and confirm forced-close messages still forward. This service is a Telegram relay only.
