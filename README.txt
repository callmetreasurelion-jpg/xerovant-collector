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
