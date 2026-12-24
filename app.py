import csv
import gzip
import io
import json
import math
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

import requests
from flask import Flask, jsonify, make_response, request

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "flipcore_journal.db")
BACKUP_JSON_PATH = os.path.join(BASE_DIR, "flipcore_runtime_backup.json")

LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 20}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100}
UPSTOX_IDX_KEYS = {
    "NIFTY": "NSE_INDEX|Nifty 50",
    "BANKNIFTY": "NSE_INDEX|Nifty Bank",
    "SENSEX": "BSE_INDEX|SENSEX",
}
INST_URLS = {
    "NIFTY": "https://assets.upstox.com/market-quote/instruments/exchange/NSE.csv.gz",
    "BANKNIFTY": "https://assets.upstox.com/market-quote/instruments/exchange/NSE.csv.gz",
    "SENSEX": "https://assets.upstox.com/market-quote/instruments/exchange/BSE.csv.gz",
}

cfg = {
    "mode": "PAPER",
    "index": "NIFTY",
    "timeframe_min": 5,
    "lots": 1,
    "lot_size": LOT_SIZES["NIFTY"],
    "prev_close": 0.0,
    "ref_line": 0.0,
    "target_profit": 0.0,
    "max_loss": 0.0,
    "init_sl_pts": 0.0,
    "trail_step_pts": 0.0,
    "trail_active_after": 0.0,
    "trail_profit_step": 0.0,
    "flip_buffer_pts": 0.0,
    "max_flips_per_day": 3,
    "arm_time": "05:00",
    "open_time": "09:15",
    "close_time": "15:25",
    "manual_locked": False,
    "credentials_locked": False,
    "upstox_api_key": os.environ.get("UPSTOX_API_KEY", ""),
    "upstox_api_secret": os.environ.get("UPSTOX_API_SECRET", ""),
    "upstox_redirect_uri": os.environ.get("UPSTOX_REDIRECT_URI", "https://127.0.0.1/callback"),
    "upstox_access_token": os.environ.get("UPSTOX_ACCESS_TOKEN", ""),
    "ce_instrument_key": "",
    "pe_instrument_key": "",
    "active_expiry": "",
}

st = {
    "running": False,
    "armed": False,
    "armed_date": "",
    "stopped_for_day": False,
    "stop_reason": "",
    "market_status": "CLOSED",
    "active_session_date": "",
    "key_basis_note": "",
    "fixed_strike": 0,
    "prev_day_close": 0.0,
    "first_candle_close": 0.0,
    "active_expiry": "",
    "broker_margin": 0.0,
    "broker_margin_status": "READY",
    "position": None,
    "active_side": 0,
    "flips_today": 0,
    "active_contract": "",
    "entry_price": 0.0,
    "peak_price": 0.0,
    "trail_sl_price": 0.0,
    "peak_pnl": 0.0,
    "trail_pnl_floor": None,
    "current_option_ltp": 0.0,
    "index_ltp": 0.0,
    "realized_pnl": 0.0,
    "unrealized_pnl": 0.0,
    "total_pnl": 0.0,
    "data_source": "READY",
    "token_status": "UNVERIFIED",
    "token_user": "",
    "last_verify_msg": "",
    "last_tick_ts": 0.0,
    "pending_side": None,
    "pending_bar_id": "",
    "last_evaluated_bar": "",
    "chart_date": "",
    "chart_candles": [],
    "chart_signals": [],
    "today_trades": [],
    "logs": [],
}

_inst_cache = {}
_hist_cache = {}
_verify_cache = {}
_live_1m_today = []
_last_margin_ts = 0.0
_last_chart_sync_ts = 0.0
_last_keepalive_ts = 0.0
_http_session = requests.Session()
_state_lock = threading.RLock()
_bg_started = False


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def hhmm_to_min(s, default_m):
    try:
        p = str(s).strip().split(":")
        return int(p[0]) * 60 + int(p[1])
    except Exception:
        return default_m


def _db_conn():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_db():
    with _db_conn() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trade_journal (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_date TEXT NOT NULL, logged_at TEXT NOT NULL, mode TEXT NOT NULL,
                index_name TEXT NOT NULL, expiry TEXT, strike INTEGER, contract TEXT,
                action TEXT NOT NULL, entry_price REAL, exit_price REAL, pnl REAL,
                spot_price REAL, ref_price REAL, note TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS daily_sessions (
                session_date TEXT NOT NULL, mode TEXT NOT NULL, index_name TEXT NOT NULL,
                expiry TEXT, strike INTEGER, ref_line REAL, realized_pnl REAL DEFAULT 0,
                unrealized_pnl REAL DEFAULT 0, total_pnl REAL DEFAULT 0,
                trades_count INTEGER DEFAULT 0, stop_reason TEXT, updated_at TEXT NOT NULL,
                PRIMARY KEY (session_date, mode, index_name)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS backtest_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT NOT NULL,
                index_name TEXT NOT NULL, days INTEGER NOT NULL, timeframe_min INTEGER NOT NULL,
                overall_pnl REAL NOT NULL, total_trades INTEGER NOT NULL,
                win_days INTEGER NOT NULL, loss_days INTEGER NOT NULL
            )
        """)
        conn.execute("CREATE TABLE IF NOT EXISTS bot_runtime_store (k TEXT PRIMARY KEY, v TEXT NOT NULL, updated_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS executed_order_keys (order_key TEXT PRIMARY KEY, order_id TEXT, created_at TEXT NOT NULL)")


def norm_idx(idx):
    u = (idx or "NIFTY").upper().strip()
    return u if u in LOT_SIZES else "NIFTY"


def get_lot_size(idx):
    return int(LOT_SIZES[norm_idx(idx)])


def get_rounded_strike(price_val, idx):
    step = STRIKE_STEPS[norm_idx(idx)]
    val = float(price_val or 0.0)
    return int(round(val / step) * step) if val > 0 else 0


def add_log(msg):
    st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {msg}")
    st["logs"] = st["logs"][:150]


def save_runtime_snapshot():
    with _state_lock:
        try:
            now_s = ist_now().strftime("%Y-%m-%d %H:%M:%S")
            snap_st = {k: st.get(k) for k in (
                "running", "armed", "armed_date", "stopped_for_day", "stop_reason",
                "active_session_date", "fixed_strike", "prev_day_close", "first_candle_close",
                "active_expiry", "broker_margin", "token_status", "token_user",
                "last_verify_msg", "position", "active_side", "flips_today",
                "active_contract", "entry_price", "peak_price", "trail_sl_price",
                "peak_pnl", "trail_pnl_floor", "current_option_ltp", "index_ltp",
                "realized_pnl", "unrealized_pnl", "total_pnl", "pending_side",
                "pending_bar_id", "last_evaluated_bar", "today_trades", "logs"
            )}
            with _db_conn() as conn:
                conn.execute("INSERT INTO bot_runtime_store (k, v, updated_at) VALUES ('cfg', ?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at", (json.dumps(cfg), now_s))
                conn.execute("INSERT INTO bot_runtime_store (k, v, updated_at) VALUES ('st', ?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at", (json.dumps(snap_st), now_s))
        except Exception:
            pass


def load_runtime_snapshot():
    with _state_lock:
        try:
            today_s = ist_now().strftime("%Y-%m-%d")
            with _db_conn() as conn:
                r_cfg = conn.execute("SELECT v FROM bot_runtime_store WHERE k = 'cfg'").fetchone()
                r_st = conn.execute("SELECT v FROM bot_runtime_store WHERE k = 'st'").fetchone()
            if r_cfg and r_cfg["v"]:
                saved_cfg = json.loads(r_cfg["v"])
                if isinstance(saved_cfg, dict):
                    for k, v in saved_cfg.items():
                        if k in ("upstox_api_key", "upstox_api_secret", "upstox_access_token") and not str(v or "").strip() and str(cfg.get(k) or "").strip():
                            continue
                        cfg[k] = v
            if r_st and r_st["v"]:
                saved_st = json.loads(r_st["v"])
                if isinstance(saved_st, dict):
                    if saved_st.get("active_session_date") == today_s or saved_st.get("armed_date") == today_s:
                        st.update(saved_st)
                    else:
                        st["logs"] = saved_st.get("logs") or []
                        st["token_status"] = saved_st.get("token_status") or "UNVERIFIED"
                        st["token_user"] = saved_st.get("token_user") or ""
                        st["last_verify_msg"] = saved_st.get("last_verify_msg") or ""
                        st["broker_margin"] = saved_st.get("broker_margin") or 0.0
                        if saved_st.get("armed") or saved_st.get("running"):
                            st["armed"] = True
                            st["armed_date"] = today_s
        except Exception:
            pass


def _update_credentials(payload):
    changed = False
    for ck in ("upstox_api_key", "upstox_api_secret", "upstox_access_token", "upstox_redirect_uri"):
        if ck in payload:
            val = str(payload.get(ck) or "").strip()
            if val:
                cfg[ck] = val
                changed = True
    return changed


def is_market_open(now_dt=None):
    dt = now_dt or ist_now()
    if dt.weekday() >= 5:
        return False, "WEEKEND_CLOSED"
    cur = dt.hour * 60 + dt.minute
    if cur < hhmm_to_min(cfg.get("arm_time", "05:00"), 300):
        return False, "BEFORE_0500"
    if cur < hhmm_to_min(cfg.get("open_time", "09:15"), 555):
        return False, "PRE_OPEN_ARMED"
    if cur > hhmm_to_min(cfg.get("close_time", "15:25"), 925):
        return False, "AFTER_MARKET"
    return True, "OPEN"


def _num(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        return float(str(v).replace(",", "").replace("₹", "").strip())
    except Exception:
        return None


def _extract_margin(payload):
    data = (payload or {}).get("data") if isinstance((payload or {}).get("data"), dict) else (payload or {})
    for k in ("available_margin", "net", "opening_balance", "cash", "total"):
        val = _num(data.get(k)) if isinstance(data, dict) else None
        if val is not None:
            return round(val, 2)
    if isinstance(data, dict):
        for seg in ("equity", "derivatives", "commodity"):
            obj = data.get(seg)
            if isinstance(obj, dict):
                for k in ("available_margin", "net", "opening_balance", "cash"):
                    val = _num(obj.get(k))
                    if val is not None:
                        return round(val, 2)
    return None


def fetch_broker_margin(token=None, force=False):
    global _last_margin_ts
    tok = (token if token is not None else cfg.get("upstox_access_token") or "").strip()
    if not tok:
        st["broker_margin"] = 0.0
        return 0.0
    if not force and (time.time() - _last_margin_ts) < 20.0:
        return st.get("broker_margin", 0.0)
    _last_margin_ts = time.time()
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = _http_session.get("https://api.upstox.com/v2/user/get-funds-and-margin", headers=headers, timeout=4)
        if r.status_code == 200:
            m_val = _extract_margin(r.json() or {})
            if m_val is not None:
                st["broker_margin"] = m_val
                return m_val
    except Exception:
        pass
    return st.get("broker_margin", 0.0)


def validate_upstox_token(token):
    tok = (token or "").strip()
    if not tok:
        msg = "Access token is empty."
        st["token_status"] = "EMPTY"
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "EMPTY", "message": msg}
    cached = _verify_cache.get(tok)
    if cached and (time.time() - cached["ts"]) < 30.0:
        return cached["res"]
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = _http_session.get("https://api.upstox.com/v2/user/profile", headers=headers, timeout=4)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            uname = data.get("user_name") or data.get("user_id") or "Verified"
            m_val = fetch_broker_margin(tok, force=True)
            st["token_status"] = "VALID"
            st["token_user"] = str(uname)
            msg = f"VALID ({uname}) | Capital: Rs.{float(m_val or 0.0):,.2f}"
            st["last_verify_msg"] = msg
            add_log(f"Token Verified: {uname}")
            res = {"valid": True, "status": "VALID", "user": uname, "broker_margin": m_val, "message": msg}
            _verify_cache[tok] = {"ts": time.time(), "res": res}
            return res
        err_body = ""
        try:
            err_body = (r.json() or {}).get("message") or ""
        except Exception:
            pass
        msg = err_body or f"INVALID token (HTTP {r.status_code})"
        st["token_status"] = "INVALID"
        st["last_verify_msg"] = msg
        res = {"valid": False, "status": "INVALID", "message": msg}
        _verify_cache[tok] = {"ts": time.time(), "res": res}
        return res
    except requests.Timeout:
        msg = "Upstox verify timeout (4s). Try again."
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "TIMEOUT", "message": msg}
    except Exception as e:
        msg = f"Verify error: {e}"
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "INVALID", "message": msg}


def step_engine_if_due():
    with _state_lock:
        now_dt = ist_now()
        mkt_open, mkt_code = is_market_open(now_dt)
        st["market_status"] = mkt_code
        today_s = now_dt.strftime("%Y-%m-%d")
        if not st.get("active_session_date"):
            st["active_session_date"] = today_s
        if mkt_open and (st.get("armed") or st.get("armed_date") == today_s) and not st.get("stopped_for_day") and not st.get("running"):
            st["armed"] = True
            st["armed_date"] = today_s
            st["running"] = True
            add_log("09:15 Market Open -> Auto-Engaging Armed Bot")


def _maybe_keepalive():
    global _last_keepalive_ts
    url = (os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("APP_URL") or "").strip()
    if not url or (time.time() - _last_keepalive_ts) < 60:
        return
    _last_keepalive_ts = time.time()
    try:
        _http_session.get(url.rstrip("/") + "/api/health", timeout=5)
    except Exception:
        pass


def _background_loop():
    while True:
        try:
            step_engine_if_due()
            _maybe_keepalive()
        except Exception:
            pass
        time.sleep(5.0)


def start_background_worker():
    global _bg_started
    if not _bg_started:
        _bg_started = True
        threading.Thread(target=_background_loop, daemon=True).start()


init_db()
load_runtime_snapshot()
_, _init_mkt = is_market_open()
st["market_status"] = _init_mkt
if not st.get("active_session_date"):
    st["active_session_date"] = ist_now().strftime("%Y-%m-%d")
start_background_worker()


@app.route("/api/health")
def api_health():
    return jsonify({
        "ok": True,
        "ts": ist_now().strftime("%Y-%m-%d %H:%M:%S"),
        "running": bool(st.get("running")),
        "armed": bool(st.get("armed")),
        "armed_date": st.get("armed_date") or "",
        "stopped_for_day": bool(st.get("stopped_for_day")),
        "market_status": st.get("market_status"),
        "keepalive_interval_sec": 60,
    })


@app.route("/api/status")
def api_status():
    with _state_lock:
        cfg["lot_size"] = get_lot_size(cfg["index"])
        return jsonify({"config": cfg, "state": st, "lot_sizes": LOT_SIZES})


@app.route("/api/verify-token", methods=["POST"])
def api_verify_token():
    b = request.get_json(force=True) or {}
    _update_credentials(b)
    tok = str(b.get("upstox_access_token") or cfg.get("upstox_access_token") or os.environ.get("UPSTOX_ACCESS_TOKEN") or "").strip()
    if tok:
        cfg["upstox_access_token"] = tok
    res = dict(validate_upstox_token(tok))
    save_runtime_snapshot()
    res.update({
        "credentials_locked": bool(cfg.get("credentials_locked", False)),
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "lot_size": cfg["lot_size"],
        "prev_close": cfg["prev_close"],
        "ref_line": cfg["ref_line"],
        "strike": st["fixed_strike"],
        "broker_margin": st.get("broker_margin"),
    })
    return jsonify(res)


@app.route("/api/upstox/auth-url", methods=["POST"])
def api_upstox_auth_url():
    b = request.get_json(force=True) or {}
    _update_credentials(b)
    if not cfg.get("upstox_api_key"):
        return jsonify({"ok": False, "error": "Upstox API Key required"})
    url = f"https://api.upstox.com/v2/login/authorization/dialog?response_type=code&client_id={requests.utils.quote(cfg['upstox_api_key'], safe='')}&redirect_uri={requests.utils.quote(cfg['upstox_redirect_uri'], safe='')}"
    return jsonify({"ok": True, "auth_url": url})


@app.route("/api/upstox/exchange-code", methods=["POST"])
def api_upstox_exchange_code():
    b = request.get_json(force=True) or {}
    code = str(b.get("code") or "").strip()
    api_key = str(b.get("upstox_api_key") or cfg.get("upstox_api_key") or "").strip()
    api_secret = str(b.get("upstox_api_secret") or cfg.get("upstox_api_secret") or "").strip()
    redirect_uri = str(b.get("upstox_redirect_uri") or cfg.get("upstox_redirect_uri") or "https://127.0.0.1/callback").strip()
    if not (code and api_key and api_secret):
        return jsonify({"ok": False, "error": "API Key, Secret & Code required"})
    try:
        r = _http_session.post("https://api.upstox.com/v2/login/authorization/token", data={"code": code, "client_id": api_key, "client_secret": api_secret, "redirect_uri": redirect_uri, "grant_type": "authorization_code"}, timeout=6)
        r.raise_for_status()
        tok = str((r.json() or {}).get("access_token") or "").strip()
        if not tok:
            return jsonify({"ok": False, "error": "No access_token returned"})
        cfg.update({"upstox_api_key": api_key, "upstox_api_secret": api_secret, "upstox_redirect_uri": redirect_uri, "upstox_access_token": tok})
        v = validate_upstox_token(tok)
        save_runtime_snapshot()
        return jsonify({"ok": True, "access_token": tok, "token_status": v.get("status"), "user": v.get("user", ""), "message": v.get("message", ""), "broker_margin": st.get("broker_margin")})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    for k in [
        "mode", "index", "timeframe_min", "lots", "prev_close", "ref_line",
        "target_profit", "max_loss", "init_sl_pts", "trail_step_pts",
        "trail_active_after", "trail_profit_step", "flip_buffer_pts",
        "max_flips_per_day", "arm_time", "open_time", "close_time",
        "manual_locked", "ce_instrument_key", "pe_instrument_key"
    ]:
        if k in b:
            cfg[k] = b[k]
    _update_credentials(b)
    cfg["index"] = norm_idx(cfg["index"])
    cfg["lot_size"] = get_lot_size(cfg["index"])
    st["fixed_strike"] = get_rounded_strike(cfg.get("prev_close"), cfg["index"])
    save_runtime_snapshot()
    return jsonify({"status": "ok", "config": cfg, "lot_size": cfg["lot_size"], "broker_margin": st.get("broker_margin"), "token_status": st["token_status"]})


@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    with _state_lock:
        mkt_open, mkt_code = is_market_open()
        st["market_status"] = mkt_code
        today_s = ist_now().strftime("%Y-%m-%d")
        if cmd == "start":
            if mkt_code == "WEEKEND_CLOSED":
                return jsonify({"status": "market_closed", "running": False, "state": st, "config": cfg})
            st["active_session_date"] = today_s
            st["armed_date"] = today_s
            st["armed"] = True
            st["stopped_for_day"] = False
            st["stop_reason"] = ""
            st["running"] = bool(mkt_open)
            add_log(f"Armed Once for {today_s}")
        elif cmd == "stop":
            st["running"] = False
            st["armed"] = False
            st["stopped_for_day"] = True
            st["stop_reason"] = "MANUAL_EXIT_DAY_CLOSED"
        elif cmd == "reset":
            st["position"] = None
            st["flips_today"] = 0
            st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = 0.0
            st["today_trades"] = []
            st["stopped_for_day"] = False
            st["stop_reason"] = ""
        save_runtime_snapshot()
        return jsonify({"status": "ok", "running": st["running"], "state": st, "config": cfg})


@app.route("/api/paper-report")
def api_paper_report():
    mode_u = (request.args.get("mode") or "PAPER").upper().strip()
    with _db_conn() as conn:
        t_rows = conn.execute("SELECT session_date, logged_at, mode, index_name, action, contract, entry_price, exit_price, pnl, note FROM trade_journal WHERE mode = ? ORDER BY id DESC LIMIT 500", (mode_u,)).fetchall()
    trades = [dict(r) for r in t_rows]
    total_pnl = round(sum(float(t.get("pnl") or 0.0) for t in trades if t.get("pnl") is not None), 2)
    return jsonify({"ok": True, "mode": mode_u, "total_pnl": total_pnl, "trades": trades})


@app.route("/api/backtest", methods=["POST"])
def api_bt():
    return jsonify({"ok": True, "data_source": "READY", "overall_pnl": 0.0, "total_trades": 0, "win_days": 0, "loss_days": 0, "sharpe_ratio": 0.0, "daily": []})


@app.route("/")
def home():
    p = os.path.join(BASE_DIR, "templates", "index.html")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            return make_response(f.read(), 200)
    return make_response("<h3>FlipCore Running</h3>", 200)
