XEROVANT COLLECTOR  (adds multi-day footprint)
================================================
What it does: records every Binance trade for your symbols 24/7, stores volume per price level per minute
(SQLite), backfills past days from Binance's free archive, and serves it to your chart.
Zero npm packages. Needs Node 22.13+ (the Dockerfile handles that).

SETTINGS (environment variables, all optional)
  SYMBOLS        BTCUSDT,ETHUSDT,SOLUSDT      what to record
  BACKFILL_DAYS  7                            how many past days to download on first start
  ROWS           {"BTCUSDT":0.5}              price-bucket size per symbol (smaller = finer, bigger DB)
  ALLOW_ORIGIN   https://your-site.netlify.app   lock the API to your site (default *)
  DB_FILE        /data/xerovant.db            must be on a persistent disk/volume
  PORT           8080

DEPLOY ON FLY.IO (about $2-5/month)
  1. Install flyctl, then in this folder:   fly launch --no-deploy      (accept defaults, pick a region near you)
  2. fly volumes create data --size 3
  3. In the generated fly.toml add:
        [mounts]
          source = "data"
          destination = "/data"
     and set  internal_port = 8080   and   auto_stop_machines = false   min_machines_running = 1
  4. fly secrets set SYMBOLS=BTCUSDT,ETHUSDT      (optional)
  5. fly deploy
  6. Open https://<your-app>.fly.dev/api/status  - you should see your symbols and minutes growing.

DEPLOY ON RAILWAY / RENDER / ANY VPS
  Railway: New project > Deploy from folder, add a Volume mounted at /data. Same env vars.
  VPS:     install Node 22+, then  DB_FILE=/var/lib/xv.db node server.js   (run it with pm2 or systemd).

HOOK IT TO THE CHART
  Option A: open the chart > Settings > Inputs > Collector server URL > paste https://<your-app>.fly.dev
  Option B: edit config.js in the Netlify site: window.XV_SERVER="https://<your-app>.fly.dev";  and redeploy.
  Then set "Server footprint days" (3 is a good start). Each day is a few MB to download (estimate - depends on the symbol).

NOTES
  - The server must use https:// (Netlify is https, browsers block http calls from it).
  - Row size: when the server is used the chart never goes finer than the server's row size.
  - Binance spot is geo-blocked in the US (HTTP 451). Choose a non-US region.
  - Keeps growing: estimate: roughly 5-15 MB per symbol per day at default rows (BTC is the biggest). Watch your volume size.

HYPERLIQUID (gold, Nasdaq, silver) - added in v8
  HL_SYMBOLS   xyz:GOLD,xyz:XYZ100,xyz:SILVER    Hyperliquid markets to record 24/7 (free, no key)
  Hyperliquid has no tick history, so the collector records it live; history starts the day you deploy this version.
  After redeploying, /api/status lists xyz:GOLD etc. with minutes growing.

BIG_MIN_USD (default 20000): minimum USD size of a sweep stored in the whale history (/api/bigs). Old days re-backfill once after this update.

PUSH ALERTS (Telegram)
1. In Telegram, message @BotFather, send /newbot, copy the token.
2. fly secrets set TG_TOKEN=<token>   (then the app redeploys)
3. In the app: Alerts > Push. Message your bot, it replies with a chat code, paste it, Save & sync.
Price and whale alerts are then checked on every trade on the server and sent to Telegram, app open or not.
Limits: 50 alerts per chat, 60 messages per hour per chat.

---- v11.1 hardening ----
* ALLOW_ORIGIN: comma-separated list of sites allowed to call the API.
  Set it to your Netlify site:  fly secrets set ALLOW_ORIGIN=https://YOUR-SITE.netlify.app
  (default is * = any site, so set it before you invite other users)
* Rate limit: 240 GET and 40 POST requests per minute per IP.
* /health now returns version, uptime, seconds since last trade per symbol, database size, memory, error count.
* A copy of the database is written to /data once a day (backup-YYYY-MM-DD.db, newest 3 kept). Turn off with BACKUP=off.
* fly.toml already mounts the volume at /data, so history survives redeploys.

--- v11.2: phone notifications (Web Push) ---
Alerts can now ring on the phone (system notification sound + vibration) even when XEROVANT is closed.
- Nothing to configure. The collector makes its own VAPID key on first start and keeps it in vapid.json next to the database (on the /data volume), so keep that volume.
- In the app: Alerts > Push > "Turn on phone notifications". No Telegram needed. Telegram keeps working beside it.
- Optional: fly secrets set VAPID_SUB=mailto:you@example.com
- iPhone: add XEROVANT to the Home Screen first (iOS 16.4+), then turn it on from there.
- Only real push services (Google, Mozilla, Apple, Microsoft) are accepted as device endpoints.

--- v11.3: DEPTH RECORDER (liquidity heatmap) ---
The collector now keeps a real local order book for every symbol in SYMBOLS (Binance diff stream + REST snapshot)
and saves a compact snapshot every 5 seconds into depth.db (same /data volume). About 7 MB per symbol per day.
  DEPTH=off         turn it off
  DEPTH_DAYS=7      how many days to keep
  DEPTH_STEP=5      seconds between snapshots
Endpoints: /api/depth/status (what is recorded), /api/depth?symbol=BTCUSDT&from=&to=&step= (legacy combined heatmap), /api/depth/l2?symbol=xyz:GOLD&from=&to=&step= (bid/ask-separated heatmap)
The heatmap in the chart only shows data that was actually recorded. Nothing is simulated.
Check recording: open https://xerovant-collector.fly.dev/api/depth/status  ("live": true and "rows" growing).

--- v11.4: ACCESS GATE (paused) ---

=== v12: ACCOUNTS, PROTECTION, APP DELIVERY ===
The terminal now lives ONLY on this server (private/app.html, built into the image) and is served from /api/app.
The Netlify site holds just the landing page, the sign-in page (app.html) and the legal pages.
That means every terminal update needs the collector redeployed (push to GitHub main).

Needed on GitHub main: Dockerfile, server.js, depth.js, auth.js, package.json, fly.toml, README.txt and app.html (the terminal).
Delete gate.js from the repo (no longer used).

Fly secrets (set once):
  fly secrets set ALLOW_ORIGIN=https://YOUR-SITE.netlify.app -a xerovant-collector     (strongly recommended: only your site may call the API from a browser)
  fly secrets set GOOGLE_CLIENT_ID=xxxx.apps.googleusercontent.com -a xerovant-collector   (enables Continue with Google; this is the PUBLIC client id, never the client secret)
  fly secrets set AUTH_SECRET=<20+ random characters> -a xerovant-collector                (signs the licence watermark)
  fly secrets set ADMIN_CHAT=<your telegram chat id> -a xerovant-collector                 (optional: new-signup alerts + /users command in the bot)
Email verification and password reset (optional but recommended): create a free Brevo or Resend account, verify a sender address, then
  fly secrets set BREVO_API_KEY=... MAIL_FROM=you@yourdomain.com -a xerovant-collector     (or RESEND_API_KEY=...)
Without a mail key, sign-ups are accepted without email verification and password reset is unavailable.
REQUIRE_AUTH=off turns the sign-in requirement for /api/fp, /api/bigs, /api/depth and alerts off (default: on).

What needs an account: footprint history, big trades, depth heatmap, alerts and push. Guests get the live exchange charts only and nothing is saved.
Saved per account: layouts, drawings, settings, watchlists, paper trading (one JSON blob, max ~700 KB).

=== OPTIONAL: SUPABASE AUTH (replaces the built-in email/Google login) ===
Create a Supabase project, then set these Fly secrets:
  SUPABASE_URL=https://xxxx.supabase.co            (Project Settings > API > Project URL)
  SUPABASE_ANON_KEY=...                            (the public "anon" key; never the service_role key)
  SUPABASE_GOOGLE=on                               (only after Google is enabled in Supabase > Authentication > Providers)
  SUPABASE_SERVICE_KEY=...                         (optional: lets "Delete my account" also remove the Supabase login. Keep it secret.)
When SUPABASE_URL and SUPABASE_ANON_KEY are set the sign-in page uses Supabase and the collector verifies each Supabase token.
Without them the built-in login keeps working. In Supabase set Site URL and Redirect URLs to your Netlify address, and set up custom SMTP (Resend/Brevo) for real email volume.

=== OPTIONAL: NETLIFY IDENTITY INSTEAD OF SUPABASE ===
Enable Identity on your Netlify site (Site configuration > Identity > Enable). Then set this Fly secret:
  IDENTITY_URL=https://YOUR-SITE.netlify.app/.netlify/identity
(optional) IDENTITY_GOOGLE=on once Google is enabled as an external provider in the Identity settings.
No other keys are needed. Do not also set the SUPABASE_* values.

AUTH_PROVIDERS=google,github   (which sign-in buttons to show in Netlify Identity / Supabase mode; enable each provider in Netlify/Supabase first)

=== PLANS (Free / Pro $12) ===
Off by default (everyone gets everything). Turn on with the Fly secret PLANS=on.
When on: Free accounts get candle charts and basic indicators. Pro unlocks footprint and TPO charts, order-flow indicators, heatmap,
strategies, custom timeframes and split layouts. The collector also refuses /api/fp, /api/bigs and /api/depth (HTTP 402) for Free accounts.
Make yourself Pro: set ADMIN_EMAILS=you@email.com (comma list; always Pro). Make a customer Pro by hand: in your Telegram bot (ADMIN_CHAT) send
  /pro their@email.com        (no end date)      /pro their@email.com 30   (30 days)      /free their@email.com
UPGRADE_URL=https://...  (your checkout page; the Upgrade button opens it). Automatic payments are not connected yet.


v13 notes
- Admin: theerealhunter@gmail.com is always Pro (built in). More via ADMIN_EMAILS.
- Telegram (from ADMIN_CHAT): /pro email_or_username [days]  /free email_or_username  /code NAME 20% [maxUses]  /code NAME 7d  /codes  /delcode NAME  /users  /reply chatId text
- Billing secrets (Fly secrets only): PLANS=on, CHECKOUT_MONTHLY, CHECKOUT_YEARLY, CHECKOUT_MONTHS (may contain {months}, {email}), BILLING_PORTAL, PAY_SECRET (webhook signing secret), PRICE_MONTH, PRICE_YEAR.
- Payment webhook URL: https://xerovant-collector.fly.dev/api/pay/webhook

- v13.1: paid-plan locking is ON by default (set PLANS=off to disable). First start resets every account except the admin to Free (runs once).

v14 notes
- /health now shows the Fly machine id. Open https://xerovant-collector.fly.dev/health a few times: if the "machine" value changes between refreshes you are running TWO machines (two separate login databases). Keep one: Fly dashboard > app > Machines > destroy the extra one (and its volume once you have checked which has your data).
- Sign-in provider hiccups now answer 503 (retry) instead of 401 (logged out).
- New free delayed futures feed: GET /api/yf/<SYMBOL>=F and /api/yf/<SYMBOL>=F/ohlc?interval=&limit=&end= (Yahoo data, about 10-15 minutes behind, cached).
- FXCM free history: GET /api/fxcm/<PAIR>/ohlc?interval=&limit=&end= (21 forex pairs, UTC, from candledata.fxcorporate.com). Personal-use licence; returns an empty list if FXCM has no file for that week.


---- v15: REAL HYPERLIQUID DEPTH + OPTIONAL NETLIFY LIVE GATEWAY ----

HYPERLIQUID L2 DEPTH
- depth.db now records the real Hyperliquid l2Book stream for HL_SYMBOLS as well as Binance depth streams for SYMBOLS.
- The recorder replaces the full HL bid/ask snapshot on each l2Book update (it does not incorrectly apply Binance sequence-number rules).
- /api/depth?symbol=xyz:GOLD and /api/depth?symbol=xyz:XYZ100 return the legacy combined heatmap; /api/depth/l2 returns separate bid and ask heatmap arrays for both Binance and Hyperliquid symbols.
- /api/depth/status reports each symbol's source, live status and last update time.
- Historical HL depth begins only after this version is deployed; Hyperliquid does not provide a historical L2 order-book archive through this collector.
- The existing /data/depth.db is preserved. The daily backup routine now also creates backup-depth-YYYY-MM-DD.db.

OPTIONAL NETLIFY SERVER LIVE GATEWAY
The Fly collector remains the market-data source of truth. It exposes an authenticated, server-to-server SSE feed at /api/stream. The Netlify Server project consumes this feed and fans compact market batches out to terminal clients over WebSockets.
The stream contains aggregated trade summaries and depth-sample timestamps only; it does not expose account records, authentication tokens, order execution, or private alerts.

Configure the SAME random secret in both platforms (never commit it):
  openssl rand -hex 32
  fly secrets set STREAM_SECRET=<same-random-secret> -a xerovant-collector
  fly secrets set LIVE_GATEWAY_URL=wss://YOUR-SITE.netlify.app/api/live -a xerovant-collector
  Netlify site environment:
    XV_COLLECTOR_URL=https://xerovant-collector.fly.dev
    XV_STREAM_SECRET=<same-random-secret>

Netlify Server requires Early Access to be enabled for the site, Node.js 24+, and the @netlify/server package. Deploy the site repository normally after setting the environment variables. The gateway is optional: if its secrets are absent, the original Fly APIs and direct exchange feeds continue to work unchanged.
The terminal exposes compact updates as window 'xv:market' CustomEvents and posts XEROVANT_MARKET_BATCH messages to its chart iframes. Existing direct exchange chart feeds remain unchanged; this is an additive shared data channel.

IMPORTANT
- Netlify Server is a live fan-out gateway, not a replacement for the Fly collector.
- The collector's SQLite databases remain on the Fly persistent /data volume. No SQLite files are stored on Netlify Server.
- Early Access servers can scale to one instance on Free/Personal plans or up to three on eligible plans. Each instance has its own memory and upstream stream connection; no correctness depends on shared in-memory state.
- If Netlify Server is unavailable or the gateway is not configured, XEROVANT continues using its existing Fly APIs and browser exchange feeds.
