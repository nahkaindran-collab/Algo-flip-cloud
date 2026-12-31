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
    "replay_done_date": "",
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
_last_zero_flips_warn_ts = 0.0
_http_session = requests.Session()
_state_lock = threading.RLock()
_engine_lock = threading.Lock()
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
    with _state_lock:
        st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {msg}")
        st["logs"] = st["logs"][:150]


def save_runtime_snapshot():
    try:
        with _state_lock:
            now_s = ist_now().strftime("%Y-%m-%d %H:%M:%S")
            cfg_copy = dict(cfg)
            snap_st = {k: st.get(k) for k in (
                "running", "armed", "armed_date", "stopped_for_day", "stop_reason",
                "active_session_date", "replay_done_date", "fixed_strike", "prev_day_close",
                "first_candle_close", "active_expiry", "broker_margin", "token_status",
                "token_user", "last_verify_msg", "position", "active_side", "flips_today",
                "active_contract", "entry_price", "peak_price", "trail_sl_price",
                "peak_pnl", "trail_pnl_floor", "current_option_ltp", "index_ltp",
                "realized_pnl", "unrealized_pnl", "total_pnl", "pending_side",
                "pending_bar_id", "last_evaluated_bar", "today_trades", "logs"
            )}
        with _db_conn() as conn:
            conn.execute("INSERT INTO bot_runtime_store (k, v, updated_at) VALUES ('cfg', ?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at", (json.dumps(cfg_copy), now_s))
            conn.execute("INSERT INTO bot_runtime_store (k, v, updated_at) VALUES ('st', ?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at", (json.dumps(snap_st), now_s))
        tmp_path = BACKUP_JSON_PATH + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"cfg": cfg_copy, "st": snap_st, "updated_at": now_s}, f)
        os.replace(tmp_path, BACKUP_JSON_PATH)
    except Exception:
        pass


def load_runtime_snapshot():
    with _state_lock:
        try:
            today_s = ist_now().strftime("%Y-%m-%d")
            saved_cfg, saved_st = None, None
            with _db_conn() as conn:
                r_cfg = conn.execute("SELECT v FROM bot_runtime_store WHERE k = 'cfg'").fetchone()
                r_st = conn.execute("SELECT v FROM bot_runtime_store WHERE k = 'st'").fetchone()
            if r_cfg and r_cfg["v"]:
                saved_cfg = json.loads(r_cfg["v"])
            if r_st and r_st["v"]:
                saved_st = json.loads(r_st["v"])
            if (not saved_cfg or not saved_st) and os.path.exists(BACKUP_JSON_PATH):
                with open(BACKUP_JSON_PATH, "r", encoding="utf-8") as f:
                    bak = json.load(f)
                saved_cfg = saved_cfg or bak.get("cfg")
                saved_st = saved_st or bak.get("st")
            if isinstance(saved_cfg, dict):
                for k, v in saved_cfg.items():
                    if k in ("upstox_api_key", "upstox_api_secret", "upstox_access_token") and not str(v or "").strip() and str(cfg.get(k) or "").strip():
                        continue
                    cfg[k] = v
            for ek, ck in (("UPSTOX_API_KEY", "upstox_api_key"), ("UPSTOX_API_SECRET", "upstox_api_secret"), ("UPSTOX_ACCESS_TOKEN", "upstox_access_token")):
                ev = (os.environ.get(ek) or "").strip()
                if ev and not str(cfg.get(ck) or "").strip():
                    cfg[ck] = ev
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


def persist_trade_event(ev):
    try:
        now_s = ist_now().strftime("%Y-%m-%d %H:%M:%S")
        sess_d = st.get("active_session_date") or ist_now().strftime("%Y-%m-%d")
        mode_s = (cfg.get("mode") or "PAPER").upper()
        idx_s = norm_idx(cfg.get("index"))
        exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
        strike_i = int(st.get("fixed_strike") or 0)
        with _db_conn() as conn:
            conn.execute("""
                INSERT INTO trade_journal (session_date, logged_at, mode, index_name, expiry, strike, contract, action, entry_price, exit_price, pnl, spot_price, ref_price, note)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (sess_d, now_s, mode_s, idx_s, exp_s, strike_i, ev.get("strike") or "", ev.get("action") or "", ev.get("entry_price"), ev.get("exit_price"), ev.get("pnl"), float(st.get("index_ltp") or 0.0), float(cfg.get("ref_line") or 0.0), ev.get("note") or ""))
    except Exception as e:
        add_log(f"DB trade save error: {e}")


def persist_daily_session(save_snap=True):
    try:
        now_s = ist_now().strftime("%Y-%m-%d %H:%M:%S")
        with _state_lock:
            sess_d = st.get("active_session_date") or ist_now().strftime("%Y-%m-%d")
            mode_s = (cfg.get("mode") or "PAPER").upper()
            idx_s = norm_idx(cfg.get("index"))
            exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
            strike_i = int(st.get("fixed_strike") or 0)
            ref_v = float(cfg.get("ref_line") or 0.0)
            r_pnl = float(st.get("realized_pnl") or 0.0)
            u_pnl = float(st.get("unrealized_pnl") or 0.0)
            t_pnl = float(st.get("total_pnl") or 0.0)
            t_cnt = len(st.get("today_trades") or [])
            s_rsn = st.get("stop_reason") or ("RUNNING" if st.get("running") else ("ARMED" if st.get("armed") else "IDLE"))
        with _db_conn() as conn:
            conn.execute("""
                INSERT INTO daily_sessions (session_date, mode, index_name, expiry, strike, ref_line, realized_pnl, unrealized_pnl, total_pnl, trades_count, stop_reason, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_date, mode, index_name) DO UPDATE SET
                    expiry=excluded.expiry, strike=excluded.strike, ref_line=excluded.ref_line,
                    realized_pnl=excluded.realized_pnl, unrealized_pnl=excluded.unrealized_pnl,
                    total_pnl=excluded.total_pnl, trades_count=excluded.trades_count,
                    stop_reason=excluded.stop_reason, updated_at=excluded.updated_at
            """, (sess_d, mode_s, idx_s, exp_s, strike_i, ref_v, r_pnl, u_pnl, t_pnl, t_cnt, s_rsn, now_s))
        if save_snap:
            save_runtime_snapshot()
    except Exception as e:
        add_log(f"DB session save error: {e}")


def load_today_trades_from_db(session_date_str, mode_str="PAPER", idx_str="NIFTY"):
    try:
        with _db_conn() as conn:
            rows = conn.execute("""
                SELECT logged_at, action, contract, entry_price, exit_price, pnl, note
                FROM trade_journal WHERE session_date = ? AND mode = ? AND index_name = ? ORDER BY id DESC LIMIT 100
            """, (session_date_str, mode_str.upper(), norm_idx(idx_str))).fetchall()
            return [{"time": str(r["logged_at"] or "")[-8:], "action": r["action"], "strike": r["contract"], "entry_price": r["entry_price"], "exit_price": r["exit_price"], "pnl": r["pnl"], "note": r["note"]} for r in rows]
    except Exception:
        return []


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


def format_expiry_label(exp_str):
    if not exp_str:
        return "--"
    try:
        dt = datetime.strptime(str(exp_str)[:10], "%Y-%m-%d").date()
        day = dt.day
        suffix = "th" if 11 <= day <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(day % 10, "th")
        return f"{day}{suffix} {dt.strftime('%b').upper()}"
    except Exception:
        return str(exp_str)


def format_contract_name(idx, exp_str, strike_v, side_v):
    exp_lbl = format_expiry_label(exp_str)
    if exp_lbl and exp_lbl != "--":
        return f"{norm_idx(idx)} {exp_lbl} {int(strike_v)} {side_v}"
    return f"{int(strike_v)}{side_v}"


def estimate_expiry_for_date(idx, d_obj):
    idx = norm_idx(idx)
    target_wd = 3 if idx in ("NIFTY", "BANKNIFTY") else 4
    return d_obj + timedelta(days=(target_wd - d_obj.weekday()) % 7)


def _num(v):
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).replace(",", "").replace("₹", "").strip())
    except Exception:
        return None


def record_today_event(action, contract_s, entry_px, exit_px=None, pnl=None, note="", event_time=None):
    ev = {
        "time": event_time or ist_now().strftime("%H:%M:%S"),
        "action": action,
        "strike": contract_s,
        "entry_price": round(float(entry_px), 2) if entry_px is not None else None,
        "exit_price": round(float(exit_px), 2) if exit_px is not None else None,
        "pnl": round(float(pnl), 2) if pnl is not None else None,
        "note": note,
    }
    with _state_lock:
        st["today_trades"].insert(0, ev)
        st["today_trades"] = st["today_trades"][:100]
    persist_trade_event(ev)
    persist_daily_session(save_snap=True)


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
        st["broker_margin_status"] = "NO_TOKEN"
        return 0.0
    if not force and (time.time() - _last_margin_ts) < 20.0:
        return st.get("broker_margin", 0.0)
    _last_margin_ts = time.time()
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = _http_session.get("https://api.upstox.com/v2/user/get-funds-and-margin", headers=headers, timeout=3)
        if r.status_code == 200:
            m_val = _extract_margin(r.json() or {})
            if m_val is not None:
                st["broker_margin"] = m_val
                st["broker_margin_status"] = "LIVE"
                return m_val
    except Exception:
        pass
    return st.get("broker_margin", 0.0)


def _sync_market_snapshot_on_verify(token, resolve_keys_too=True):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    if not tok:
        return
    today_s = ist_now().strftime("%Y-%m-%d")
    idx = norm_idx(cfg.get("index"))
    idx_key = UPSTOX_IDX_KEYS.get(idx, "")
    try:
        fetch_broker_margin(tok, force=True)
        if idx_key:
            ltp_m = fetch_upstox_ltp_map([idx_key], tok)
            if ltp_m.get(idx_key) is not None:
                with _state_lock:
                    st["index_ltp"] = round(float(ltp_m[idx_key]), 2)
            d_cs = [c for c in fetch_upstox_historical(idx_key, unit="days", days=15, token=tok) if c["date"] < today_s]
            if d_cs:
                prev_c = round(float(d_cs[-1]["close"]), 2)
                with _state_lock:
                    st["prev_day_close"] = prev_c
                    cfg["prev_close"] = prev_c
                    st["fixed_strike"] = get_rounded_strike(prev_c, idx)
            refresh_current_day_chart(force=True, update_ref=not bool(cfg.get("manual_locked")))
            if resolve_keys_too and int(st.get("fixed_strike") or 0) > 0:
                try:
                    resolve_option_keys(idx, int(st["fixed_strike"]), ref_date=ist_now().date(), apply_to_cfg=True, strict_date=False)
                except Exception:
                    pass
        save_runtime_snapshot()
    except Exception as e:
        add_log(f"Snapshot sync warning: {e}")


def validate_upstox_token(token):
    tok = (token or "").strip()
    if not tok:
        msg = "Access token is empty."
        st["token_status"] = "EMPTY"
        st["token_user"] = ""
        st["broker_margin"] = 0.0
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "EMPTY", "message": msg}
    cached = _verify_cache.get(tok)
    if cached and (time.time() - cached["ts"]) < 30.0:
        return cached["res"]
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = _http_session.get("https://api.upstox.com/v2/user/profile", headers=headers, timeout=3.5)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            uname = data.get("user_name") or data.get("user_id") or "Verified"
            st["token_status"] = "VALID"
            st["token_user"] = str(uname)
            threading.Thread(target=_sync_market_snapshot_on_verify, args=(tok, True), daemon=True).start()
            m_val = st.get("broker_margin", 0.0)
            msg = f"VALID ({uname}) | Margin syncing..."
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
        msg = "Upstox API timeout (3.5s). Please retry."
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "TIMEOUT", "message": msg}
    except Exception as e:
        msg = f"Verify error: {e}"
        st["last_verify_msg"] = msg
        return {"valid": False, "status": "INVALID", "message": msg}


def fetch_upstox_ltp_map(keys_list, token=""):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    keys = [str(k).strip() for k in (keys_list or []) if str(k).strip()]
    if not tok or not keys:
        return {}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    out = {}
    try:
        r = _http_session.get("https://api.upstox.com/v2/market-quote/ltp", params={"instrument_key": ",".join(keys)}, headers=headers, timeout=3)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            for _, obj in data.items():
                if isinstance(obj, dict):
                    ikey = str(obj.get("instrument_token") or obj.get("instrument_key") or "").strip()
                    lv = _num(obj.get("last_price"))
                    if ikey and lv is not None:
                        out[ikey] = round(lv, 2)
    except Exception:
        pass
    return out


def _already_executed_order_key(order_key):
    if not order_key:
        return False
    try:
        with _db_conn() as conn:
            return bool(conn.execute("SELECT order_id FROM executed_order_keys WHERE order_key = ?", (order_key,)).fetchone())
    except Exception:
        return False


def _mark_executed_order_key(order_key, order_id):
    if not order_key:
        return
    try:
        with _db_conn() as conn:
            conn.execute("INSERT OR IGNORE INTO executed_order_keys (order_key, order_id, created_at) VALUES (?, ?, ?)", (order_key, str(order_id or ""), ist_now().strftime("%Y-%m-%d %H:%M:%S")))
    except Exception:
        pass


def place_upstox_order(side_side, transaction_type, qty, idempotency_key=""):
    if (cfg.get("mode") or "PAPER").upper() != "LIVE":
        return True, "PAPER_MODE"
    if idempotency_key and _already_executed_order_key(idempotency_key):
        return True, "ALREADY_EXECUTED"
    tok = (cfg.get("upstox_access_token") or "").strip()
    inst_key = (cfg.get("ce_instrument_key") if side_side == "CE" else cfg.get("pe_instrument_key") or "").strip()
    if not tok or not inst_key:
        err_msg = f"MISSING_TOKEN_OR_{side_side}_KEY"
        record_today_event("ORDER_FAILED", side_side, None, None, None, err_msg)
        return False, err_msg
    payload = {"quantity": int(qty), "product": "I", "validity": "DAY", "price": 0, "tag": "FLIPCORE", "instrument_token": inst_key, "order_type": "MARKET", "transaction_type": transaction_type, "disclosed_quantity": 0, "trigger_price": 0, "is_amo": False}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json", "Content-Type": "application/json"}
    try:
        resp = _http_session.post("https://api.upstox.com/v2/order/place", json=payload, headers=headers, timeout=5)
        body = resp.json() if resp.content else {}
        oid = (body.get("data") or {}).get("order_id")
        if resp.status_code in (200, 201) and body.get("status") == "success" and oid:
            _mark_executed_order_key(idempotency_key, oid)
            add_log(f"LIVE {transaction_type} {side_side} qty={qty} oid={oid}")
            threading.Thread(target=fetch_broker_margin, args=(tok, True), daemon=True).start()
            return True, oid
        err_code = ""
        errs = body.get("errors")
        if isinstance(errs, list) and errs:
            err_code = str((errs[0] or {}).get("errorCode") or (errs[0] or {}).get("error_code") or "").strip()
        err_msg = body.get("message") or f"HTTP {resp.status_code}"
        detail = f"{transaction_type} HTTP {resp.status_code}" + (f" [{err_code}]" if err_code else "") + f" {err_msg}"
        if resp.status_code == 403:
            with _state_lock:
                st["pending_side"] = None
                st["pending_bar_id"] = ""
                st["running"] = False
                st["armed"] = False
                st["stopped_for_day"] = True
                st["stop_reason"] = "UPSTOX_403_BLOCKED"
            add_log(f"Circuit breaker tripped: {detail} (bot paused to prevent retry loop)")
            persist_daily_session(save_snap=True)
        recent = (st.get("today_trades") or [])[:1]
        if not (recent and recent[0].get("action") == "ORDER_FAILED" and recent[0].get("note") == detail):
            record_today_event("ORDER_FAILED", side_side, None, None, None, detail)
        return False, detail
    except Exception as e:
        record_today_event("ORDER_FAILED", side_side, None, None, None, f"{transaction_type} {e}")
        return False, str(e)
def _load_instruments(idx):
    idx = norm_idx(idx)
    url = INST_URLS[idx]
    cached = _inst_cache.get(url)
    if cached and (time.time() - cached["ts"]) < 3600:
        return cached["rows"]
    resp = _http_session.get(url, timeout=10)
    resp.raise_for_status()
    rows = list(csv.DictReader(io.StringIO(gzip.decompress(resp.content).decode("utf-8", errors="ignore"))))
    _inst_cache[url] = {"ts": time.time(), "rows": rows}
    return rows


def resolve_option_keys(idx, strike, ref_date=None, apply_to_cfg=True, strict_date=False):
    idx = norm_idx(idx)
    strike_num = float(strike or 0.0)
    if strike_num <= 0:
        return {"ok": False, "error": "Strike is 0", "lot_size": get_lot_size(idx), "expiry": "", "ce_instrument_key": "", "pe_instrument_key": ""}
    anchor_d = ref_date or ist_now().date()
    today_d = ist_now().date()
    rows = _load_instruments(idx)
    candidates = []
    for r in rows:
        it = (r.get("instrument_type") or r.get("option_type") or "").strip().upper()
        tsym = (r.get("tradingsymbol") or "").strip().upper()
        side = it if it in ("CE", "PE") else ("CE" if tsym.endswith("CE") else ("PE" if tsym.endswith("PE") else ""))
        if not side:
            continue
        st_v = None
        for k in ("strike", "strike_price", "strikeprice", "strike_val"):
            st_v = _num(r.get(k))
            if st_v is not None:
                break
        if st_v is None or abs(st_v - strike_num) > 0.05:
            continue
        sym_name = (r.get("name") or r.get("underlying_symbol") or r.get("asset_symbol") or "").strip().upper()
        if idx == "NIFTY" and not ((sym_name == "NIFTY" or tsym.startswith("NIFTY")) and "BANKNIFTY" not in tsym and "FINNIFTY" not in tsym and "MIDCPNIFTY" not in tsym):
            continue
        if idx == "BANKNIFTY" and not (sym_name == "BANKNIFTY" or tsym.startswith("BANKNIFTY")):
            continue
        if idx == "SENSEX" and not (sym_name in ("SENSEX", "BSX") or tsym.startswith("SENSEX")):
            continue
        exp_dt = None
        for k in ("expiry", "expiry_date", "exp_date"):
            raw_d = (r.get(k) or "").strip()[:10]
            for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"):
                try:
                    exp_dt = datetime.strptime(raw_d, fmt).date()
                    break
                except Exception:
                    pass
            if exp_dt:
                break
        if exp_dt and exp_dt >= anchor_d:
            candidates.append((exp_dt, side, r))
    if not candidates:
        return {"ok": False, "error": f"No active contract for {idx} {int(strike_num)}", "lot_size": get_lot_size(idx), "expiry": estimate_expiry_for_date(idx, anchor_d).strftime("%Y-%m-%d"), "ce_instrument_key": "", "pe_instrument_key": ""}
    chosen_exp = min(x[0] for x in candidates)
    if strict_date and anchor_d < today_d and (chosen_exp - anchor_d).days > 10:
        return {"ok": False, "error": "Expired contract", "lot_size": get_lot_size(idx), "expiry": estimate_expiry_for_date(idx, anchor_d).strftime("%Y-%m-%d"), "ce_instrument_key": "", "pe_instrument_key": ""}
    exp_str = chosen_exp.strftime("%Y-%m-%d")
    ce_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "CE"), None)
    pe_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "PE"), None)
    ce_key = (ce_row.get("instrument_key") or "").strip() if ce_row else ""
    pe_key = (pe_row.get("instrument_key") or "").strip() if pe_row else ""
    pulled_lot = get_lot_size(idx)
    for src_row in (ce_row, pe_row):
        lv = _num((src_row or {}).get("lot_size"))
        if lv and lv > 0:
            pulled_lot = int(lv)
            break
    if apply_to_cfg:
        LOT_SIZES[idx] = pulled_lot
        cfg["lot_size"] = pulled_lot
        cfg["active_expiry"] = exp_str
        st["active_expiry"] = exp_str
        if ce_key:
            cfg["ce_instrument_key"] = ce_key
        if pe_key:
            cfg["pe_instrument_key"] = pe_key
        save_runtime_snapshot()
    return {"ok": bool(ce_key or pe_key), "expiry": exp_str, "lot_size": pulled_lot, "ce_instrument_key": ce_key, "pe_instrument_key": pe_key}


def _parse_upstox_candles(raw_candles):
    out = []
    for item in (raw_candles or []):
        if not isinstance(item, list) or len(item) < 5:
            continue
        dt_obj = datetime.fromisoformat(str(item[0]).replace("Z", "+00:00"))
        dt_ist = (dt_obj - dt_obj.utcoffset()).replace(tzinfo=None) + timedelta(hours=5, minutes=30) if dt_obj.tzinfo else dt_obj
        out.append({"date": dt_ist.strftime("%Y-%m-%d"), "time": dt_ist.strftime("%H:%M"), "open": round(float(item[1]), 2), "high": round(float(item[2]), 2), "low": round(float(item[3]), 2), "close": round(float(item[4]), 2)})
    out.sort(key=lambda x: f"{x['date']} {x['time']}")
    return out


def fetch_today_intraday_1m(inst_key, token=""):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    today_s = ist_now().strftime("%Y-%m-%d")
    if not tok or not inst_key:
        return []
    enc_key = requests.utils.quote(inst_key, safe="")
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    for u in (f"https://api.upstox.com/v2/historical-candle/intraday/{enc_key}/1minute", f"https://api.upstox.com/v3/historical-candle/intraday/{enc_key}/1minute"):
        try:
            r = _http_session.get(u, headers=headers, timeout=3)
            if r.status_code == 200:
                body = r.json() or {}
                data = body.get("data") or {}
                raw_c = data.get("candles") if isinstance(data, dict) else body.get("candles")
                parsed = [x for x in _parse_upstox_candles(raw_c or []) if x["date"] == today_s]
                if parsed:
                    return parsed
        except Exception:
            pass
    return []


def _resample_from_0915(candles, tf_min):
    tf = max(1, int(tf_min or 1))
    if not candles:
        return []
    session_cs = [c for c in candles if (9 * 60 + 15) <= hhmm_to_min(c.get("time"), 555) <= (15 * 60 + 30)]
    src_cs = session_cs if session_cs else candles
    if tf <= 1:
        return [dict(x) for x in src_cs]
    start_m = 9 * 60 + 15
    grouped, cur_b, cur_g = [], None, []
    for c in src_cs:
        tm_m = hhmm_to_min(c.get("time"), start_m)
        b = (tm_m - start_m) // tf
        if b != cur_b and cur_g:
            grouped.append({"date": cur_g[0]["date"], "time": cur_g[0]["time"], "open": round(float(cur_g[0]["open"]), 2), "high": round(max(float(x.get("high", x["close"])) for x in cur_g), 2), "low": round(min(float(x.get("low", x["close"])) for x in cur_g), 2), "close": round(float(cur_g[-1]["close"]), 2)})
            cur_g = []
        cur_b = b
        cur_g.append(c)
    if cur_g:
        grouped.append({"date": cur_g[0]["date"], "time": cur_g[0]["time"], "open": round(float(cur_g[0]["open"]), 2), "high": round(max(float(x.get("high", x["close"])) for x in cur_g), 2), "low": round(min(float(x.get("low", x["close"])) for x in cur_g), 2), "close": round(float(cur_g[-1]["close"]), 2)})
    return grouped


def _is_candle_closed(bar_time_s, tf_min, now_dt=None):
    dt = now_dt or ist_now()
    start_m = 9 * 60 + 15
    bar_m = hhmm_to_min(bar_time_s, start_m)
    tf = max(1, int(tf_min or 1))
    end_m = bar_m + tf
    cur_m = dt.hour * 60 + dt.minute
    return cur_m >= end_m


def _compute_signals(candles, ref_price, buffer_pts=0.0):
    sigs = []
    if not candles or len(candles) < 2 or float(ref_price or 0.0) <= 0:
        return sigs
    buf = abs(float(buffer_pts or 0.0))
    side, pending = 0, None
    for i in range(1, len(candles)):
        c = candles[i]
        if pending is not None:
            sigs.append({"time": c["time"], "side": pending, "price": round(float(c.get("open", c["close"])), 2)})
            side = 1 if pending == "CE" else -1
            pending = None
        cl = float(c["close"])
        if cl > (ref_price + buf) and side != 1:
            pending = "CE"
        elif cl < (ref_price - buf) and side != -1:
            pending = "PE"
    return sigs


def _record_live_1m_tick(date_s, spot_val):
    global _live_1m_today
    if spot_val is None or float(spot_val) <= 0:
        return
    px = round(float(spot_val), 2)
    tm = ist_now().strftime("%H:%M")
    _live_1m_today = [x for x in _live_1m_today if x["date"] == date_s]
    if _live_1m_today and _live_1m_today[-1]["time"] == tm:
        last = _live_1m_today[-1]
        last["high"] = round(max(last["high"], px), 2)
        last["low"] = round(min(last["low"], px), 2)
        last["close"] = px
    else:
        open_px = _live_1m_today[-1]["close"] if _live_1m_today else px
        _live_1m_today.append({"date": date_s, "time": tm, "open": round(open_px, 2), "high": round(max(open_px, px), 2), "low": round(min(open_px, px), 2), "close": px})


def _fetch_upstox_range_chunk(enc_key, interval_path, from_s, to_s, headers):
    for u in (f"https://api.upstox.com/v2/historical-candle/{enc_key}/{interval_path}/{to_s}/{from_s}", f"https://api.upstox.com/v3/historical-candle/{enc_key}/{interval_path}/{to_s}/{from_s}"):
        try:
            r = _http_session.get(u, headers=headers, timeout=4)
            if r.status_code == 200:
                body = r.json() or {}
                data = body.get("data") or {}
                candles = data.get("candles") if isinstance(data, dict) else body.get("candles")
                return _parse_upstox_candles(candles or [])
        except Exception:
            pass
    return []


def fetch_upstox_historical(inst_key, unit="minutes", interval="1", days=5, token="", bypass_cache=False):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    if not tok or not inst_key:
        return []
    days_clamped = max(1, min(int(days or 1), 1825))
    cache_key = (tok[-12:], inst_key, unit, str(interval), days_clamped)
    cached = _hist_cache.get(cache_key)
    if not bypass_cache and cached and (time.time() - cached["ts"]) < 300:
        return cached["rows"]
    enc_key = requests.utils.quote(inst_key, safe="")
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    iv_paths = ["day"] if unit == "days" else (["1minute", "1minutes"] if str(interval) == "1" else [f"{interval}minute"])
    chunk_days = 365 if unit == "days" else 30
    span = max(14, int(days_clamped * 1.45) + 10)
    end_d = ist_now().date()
    start_d = end_d - timedelta(days=span)
    ranges = []
    cur_end = end_d
    while cur_end >= start_d:
        cur_start = max(start_d, cur_end - timedelta(days=chunk_days))
        ranges.append((cur_start.strftime("%Y-%m-%d"), cur_end.strftime("%Y-%m-%d")))
        cur_end = cur_start - timedelta(days=1)
    merged = {}
    for iv in iv_paths:
        rows_all = []
        with ThreadPoolExecutor(max_workers=min(5, max(1, len(ranges)))) as pool:
            futs = [pool.submit(_fetch_upstox_range_chunk, enc_key, iv, fs, ts, headers) for fs, ts in ranges]
            for fut in as_completed(futs):
                rows_all.extend(fut.result())
        if rows_all:
            for item in rows_all:
                merged[f"{item['date']} {item['time']}"] = item
            break
    result = sorted(merged.values(), key=lambda x: f"{x['date']} {x['time']}")
    _hist_cache[cache_key] = {"ts": time.time(), "rows": result}
    return result


def refresh_current_day_chart(force=False, update_ref=False):
    global _last_chart_sync_ts
    if not force and (time.time() - _last_chart_sync_ts) < 10.0 and st.get("chart_candles"):
        return
    _last_chart_sync_ts = time.time()
    now_dt = ist_now()
    today_s = now_dt.strftime("%Y-%m-%d")
    idx = norm_idx(cfg.get("index"))
    idx_key = UPSTOX_IDX_KEYS.get(idx, "")
    tf_min = max(1, min(int(cfg.get("timeframe_min") or 1), 240))
    tok = (cfg.get("upstox_access_token") or "").strip()
    today_1m = []
    hist_1m = []
    daily_cs = []

    if tok and idx_key:
        ltp_m = fetch_upstox_ltp_map([idx_key], tok)
        if ltp_m.get(idx_key) is not None:
            st["index_ltp"] = round(float(ltp_m[idx_key]), 2)
            _record_live_1m_tick(today_s, float(ltp_m[idx_key]))
        today_1m = fetch_today_intraday_1m(idx_key, tok)
        daily_cs = fetch_upstox_historical(idx_key, unit="days", days=20, token=tok)
        prev_days = [c for c in daily_cs if c["date"] < today_s]
        if prev_days:
            prev_c = round(float(prev_days[-1]["close"]), 2)
            st["prev_day_close"] = prev_c
            cfg["prev_close"] = prev_c
            basis_px = float(cfg.get("prev_close") or prev_c)
            st["fixed_strike"] = get_rounded_strike(basis_px, idx)

    merged = {f"{x['date']} {x['time']}": x for x in today_1m}
    for x in _live_1m_today:
        if x["date"] == today_s:
            merged[f"{x['date']} {x['time']}"] = x
    day_1m = sorted(merged.values(), key=lambda x: f"{x['date']} {x['time']}")
    res_bars = _resample_from_0915(day_1m, tf_min)

    display_date = today_s
    is_fallback_session = False

    if not res_bars and tok and idx_key:
        hist_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=10, token=tok)
        by_day = {}
        for c in hist_1m:
            if c["date"] < today_s:
                by_day.setdefault(c["date"], []).append(c)
        if by_day:
            last_trade_day = sorted(by_day.keys())[-1]
            res_bars = _resample_from_0915(by_day[last_trade_day], tf_min)
            if res_bars:
                display_date = last_trade_day
                is_fallback_session = True
                prev_prior = [c for c in daily_cs if c["date"] < last_trade_day]
                if prev_prior:
                    prev_c = round(float(prev_prior[-1]["close"]), 2)
                    st["prev_day_close"] = prev_c
                    if float(cfg.get("prev_close") or 0.0) <= 0:
                        cfg["prev_close"] = prev_c
                if int(st.get("fixed_strike") or 0) <= 0:
                    basis_px = float(cfg.get("prev_close") or st.get("prev_day_close") or res_bars[0]["close"])
                    st["fixed_strike"] = get_rounded_strike(basis_px, idx)
                if float(st.get("index_ltp") or 0.0) <= 0:
                    st["index_ltp"] = round(float(res_bars[-1]["close"]), 2)

    if res_bars:
        if float(st.get("index_ltp") or 0.0) <= 0:
            st["index_ltp"] = round(float(res_bars[-1]["close"]), 2)
        first_close = round(float(res_bars[0]["close"]), 2)
        st["first_candle_close"] = first_close
        if is_fallback_session:
            active_ref = first_close if (not cfg.get("manual_locked") or float(cfg.get("ref_line") or 0.0) <= 0) else float(cfg.get("ref_line"))
        else:
            if update_ref or (not cfg.get("manual_locked")) or float(cfg.get("ref_line") or 0.0) <= 0:
                cfg["ref_line"] = first_close
            active_ref = float(cfg.get("ref_line") or first_close)
    else:
        first_close = 0.0
        if float(cfg.get("ref_line") or 0.0) <= 0 and float(cfg.get("prev_close") or st.get("prev_day_close") or 0.0) > 0:
            cfg["ref_line"] = round(float(cfg.get("prev_close") or st.get("prev_day_close")), 2)
        active_ref = float(cfg.get("ref_line") or 0.0)

    exp_lbl = format_expiry_label(cfg.get("active_expiry") or st.get("active_expiry"))
    buf_pts = abs(float(cfg.get("flip_buffer_pts") or 0.0))
    prev_c_disp = float(cfg.get("prev_close") or st.get("prev_day_close") or 0.0)
    sigs = _compute_signals(res_bars, active_ref, buf_pts)

    if not is_fallback_session and (st.get("today_trades") or []):
        bar_times = {c["time"] for c in res_bars}
        seen_keys = {(s["time"], s["side"], s.get("tag", "")) for s in sigs}
        for tr in reversed(st.get("today_trades") or []):
            tm = str(tr.get("time") or "")[:5]
            act = str(tr.get("action") or "").upper()
            note = str(tr.get("note") or "")
            side_lbl = "CE" if "CE" in note or "CE" in str(tr.get("strike") or "") else ("PE" if "PE" in note or "PE" in str(tr.get("strike") or "") else "")
            if tm in bar_times and side_lbl in ("CE", "PE"):
                tag = "EXIT" if "EXIT" in act else "ENTRY"
                k = (tm, side_lbl, tag)
                if k not in seen_keys:
                    seen_keys.add(k)
                    px_ref = tr.get("exit_price") if tag == "EXIT" else tr.get("entry_price")
                    bar_obj = next((c for c in res_bars if c["time"] == tm), None)
                    spot_px = float(bar_obj["close"]) if bar_obj else float(st.get("index_ltp") or active_ref)
                    sigs.append({"time": tm, "side": side_lbl, "price": round(spot_px, 2), "tag": tag, "opt_price": px_ref})

    with _state_lock:
        st["chart_date"] = display_date
        st["active_session_date"] = today_s
        st["chart_candles"] = res_bars
        st["chart_signals"] = sigs
        prefix = f"Last Session {display_date} (Prev/Weekend)" if is_fallback_session else f"Session {display_date}"
        st["key_basis_note"] = f"{prefix} | {tf_min}m 1st Close {first_close:.2f} | Ref {active_ref:.2f} | Prev Close {prev_c_disp:.2f} | Strike {st.get('fixed_strike', 0)} | Expiry {exp_lbl}"


def compute_trail_sl(entry_px, peak_px, cur_sl_px, init_sl_pts, step_pts):
    entry_px = float(entry_px)
    peak_px = max(float(peak_px), entry_px)
    init_sl = abs(float(init_sl_pts or 0.0))
    step = abs(float(step_pts or 0.0))
    base_sl = round(entry_px - init_sl, 2) if init_sl > 0 else 0.0
    new_sl = max(base_sl, round(float(cur_sl_px or 0.0), 2))
    if step > 0:
        steps_gained = int((max(0.0, peak_px - entry_px) + 1e-9) // step)
        if steps_gained > 0:
            stepped_sl = round((entry_px - init_sl) + (steps_gained * step), 2) if init_sl > 0 else round(entry_px + ((steps_gained - 1) * step), 2)
            new_sl = max(new_sl, stepped_sl)
    return round(max(0.0, new_sl), 2)


def _update_trailing_profit(cur_tot_pnl):
    active_after = abs(float(cfg.get("trail_active_after") or 0.0))
    p_step = abs(float(cfg.get("trail_profit_step") or 0.0))
    if active_after <= 0 or p_step <= 0:
        return None
    if cur_tot_pnl > float(st.get("peak_pnl") or 0.0):
        st["peak_pnl"] = round(cur_tot_pnl, 2)
    pk = float(st.get("peak_pnl") or 0.0)
    if pk >= active_after:
        steps_over = int((pk - active_after) // p_step)
        locked_floor = round(active_after + (steps_over * p_step), 2)
        prev_floor = st.get("trail_pnl_floor")
        st["trail_pnl_floor"] = round(max(locked_floor, float(prev_floor)), 2) if prev_floor is not None else locked_floor
        return st["trail_pnl_floor"]
    return st.get("trail_pnl_floor")


def _ensure_option_keys_ready(idx_now, fixed_st):
    if fixed_st <= 0:
        return
    ce_k = (cfg.get("ce_instrument_key") or "").strip()
    pe_k = (cfg.get("pe_instrument_key") or "").strip()
    if ce_k and pe_k and (cfg.get("active_expiry") or st.get("active_expiry")):
        return
    try:
        res = resolve_option_keys(idx_now, fixed_st, ref_date=ist_now().date(), apply_to_cfg=True, strict_date=False)
        if res.get("ok"):
            add_log(f"Auto-resolved {idx_now} {fixed_st} keys (Exp: {res.get('expiry')})")
    except Exception:
        pass


def _build_option_bar_lookup(opt_bars, tf_min):
    res = _resample_from_0915(opt_bars, tf_min)
    by_time, ordered = {}, []
    for b in res:
        tm_m = hhmm_to_min(b.get("time"), 555)
        item = (tm_m, b["time"], float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]))
        by_time[b["time"]] = item
        ordered.append(item)
    return by_time, ordered


def _get_leg_bar(tm_s, by_time, ordered):
    if tm_s in by_time:
        return by_time[tm_s]
    if not ordered:
        return None
    target_m = hhmm_to_min(tm_s, 555)
    best = None
    for item in ordered:
        if item[0] <= target_m:
            best = item
    return best if best is not None else ordered[0]


def _replay_missed_session_today(today_s, now_dt):
    if (cfg.get("mode") or "PAPER").upper() != "PAPER":
        return False
    if st.get("replay_done_date") == today_s or st.get("today_trades"):
        return False
    tok = (cfg.get("upstox_access_token") or "").strip()
    if not tok:
        return False
    idx_now = norm_idx(cfg.get("index"))
    idx_key = UPSTOX_IDX_KEYS.get(idx_now, "")
    tf_min = max(1, min(int(cfg.get("timeframe_min") or 1), 240))
    fixed_st = int(st.get("fixed_strike") or 0)
    _ensure_option_keys_ready(idx_now, fixed_st)
    ce_k = (cfg.get("ce_instrument_key") or "").strip()
    pe_k = (cfg.get("pe_instrument_key") or "").strip()
    exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
    if not (idx_key and ce_k and pe_k):
        return False
    idx_1m = fetch_today_intraday_1m(idx_key, tok)
    cs = _resample_from_0915(idx_1m, tf_min)
    if len(cs) < 3:
        return False
    ce_1m = fetch_today_intraday_1m(ce_k, tok)
    pe_1m = fetch_today_intraday_1m(pe_k, tok)
    ce_by_tm, ce_ord = _build_option_bar_lookup(ce_1m, tf_min)
    pe_by_tm, pe_ord = _build_option_bar_lookup(pe_1m, tf_min)
    if not (ce_ord and pe_ord):
        return False
    use_1st = not bool(cfg.get("manual_locked")) or float(cfg.get("ref_line") or 0.0) <= 0
    ref_d = round(float(cs[0]["close"]), 2) if use_1st else round(float(cfg.get("ref_line")), 2)
    qty = max(1, int(cfg.get("lots") or 1)) * get_lot_size(idx_now)
    tgt = abs(float(cfg.get("target_profit") or 0.0))
    ml = -abs(float(cfg.get("max_loss") or 0.0))
    init_sl_pts = abs(float(cfg.get("init_sl_pts") or 0.0))
    trail_step_pts = abs(float(cfg.get("trail_step_pts") or 0.0))
    trail_active_after = abs(float(cfg.get("trail_active_after") or 0.0))
    trail_profit_step = abs(float(cfg.get("trail_profit_step") or 0.0))
    buf_pts = abs(float(cfg.get("flip_buffer_pts") or 0.0))
    max_flips = max(0, int(cfg.get("max_flips_per_day") or 0))
    if max_flips <= 0:
        st["replay_done_date"] = today_s
        return False

    def _leg_book(s_v):
        return (ce_by_tm, ce_ord) if s_v == "CE" else (pe_by_tm, pe_ord)

    pos, side_i, pending = None, 0, None
    flips_cnt = 0
    ent = peak_px = trail_sl = 0.0
    realized_day = peak_day_pnl = 0.0
    day_trail_floor = None
    locked = False
    stop_rsn = ""
    last_bar_id = f"{cs[-1]['date']} {cs[-1]['time']}"

    for i in range(1, len(cs)):
        if locked:
            break
        c = cs[i]
        tm_s, sp_c = c["time"], float(c["close"])
        if pending is not None:
            nxt, pending = pending, None
            nxt_by_tm, nxt_ord = _leg_book(nxt)
            nxt_bar = _get_leg_bar(tm_s, nxt_by_tm, nxt_ord)
            if nxt_bar:
                fill_px = round(float(nxt_bar[2]), 2)
                if pos and pos != nxt:
                    prev_by_tm, prev_ord = _leg_book(pos)
                    prev_bar = _get_leg_bar(tm_s, prev_by_tm, prev_ord)
                    ex_px = round(float(prev_bar[2]), 2) if prev_bar else ent
                    leg_pnl = round((ex_px - ent) * qty, 2)
                    realized_day = round(realized_day + leg_pnl, 2)
                    prev_c = format_contract_name(idx_now, exp_s, fixed_st, pos)
                    record_today_event("FLIP_EXIT", prev_c, ent, ex_px, leg_pnl, f"Replay Flip -> {nxt}", event_time=f"{tm_s}:00")
                    pos = None
                flips_cnt += 1
                pos, side_i = nxt, (1 if nxt == "CE" else -1)
                ent = peak_px = fill_px
                trail_sl = compute_trail_sl(ent, peak_px, 0.0, init_sl_pts, trail_step_pts)
                new_c = format_contract_name(idx_now, exp_s, fixed_st, nxt)
                record_today_event("ENTRY", new_c, ent, None, None, f"Replay #{flips_cnt} ({tf_min}m)", event_time=f"{tm_s}:00")
        if pos:
            cur_by_tm, cur_ord = _leg_book(pos)
            cur_bar = _get_leg_bar(tm_s, cur_by_tm, cur_ord)
            if cur_bar:
                _, _, _, bar_hi, bar_lo, _ = cur_bar
                peak_px = max(peak_px, bar_hi)
                hi_pnl = round(realized_day + (bar_hi - ent) * qty, 2)
                peak_day_pnl = max(peak_day_pnl, hi_pnl)
                if trail_active_after > 0 and trail_profit_step > 0 and peak_day_pnl >= trail_active_after:
                    steps_v = int((peak_day_pnl - trail_active_after) // trail_profit_step)
                    fl = round(trail_active_after + (steps_v * trail_profit_step), 2)
                    day_trail_floor = max(fl, day_trail_floor) if day_trail_floor is not None else fl
                c_name = format_contract_name(idx_now, exp_s, fixed_st, pos)
                if tgt > 0 and hi_pnl >= tgt:
                    ex_px = round(min(bar_hi, ent + (max(0.0, tgt - realized_day) / qty)), 2)
                    leg_pnl = round(tgt - realized_day, 2)
                    realized_day = round(realized_day + leg_pnl, 2)
                    record_today_event("EXIT_CAP", c_name, ent, ex_px, leg_pnl, "Replay Target Hit", event_time=f"{tm_s}:00")
                    pos, locked, stop_rsn = None, True, "DAY_CAP_HIT"
                    break
                if day_trail_floor is not None and (realized_day + (bar_lo - ent) * qty) <= day_trail_floor:
                    ex_px = round(max(bar_lo, ent + ((day_trail_floor - realized_day) / qty)), 2)
                    leg_pnl = round(day_trail_floor - realized_day, 2)
                    realized_day = round(realized_day + leg_pnl, 2)
                    record_today_event("EXIT_CAP", c_name, ent, ex_px, leg_pnl, "Replay Trailing Profit Hit", event_time=f"{tm_s}:00")
                    pos, locked, stop_rsn = None, True, "DAY_CAP_HIT"
                    break
                if ml < 0 and (realized_day + (bar_lo - ent) * qty) <= ml:
                    ex_px = round(max(0.05, ent + ((ml - realized_day) / qty)), 2)
                    leg_pnl = round(ml - realized_day, 2)
                    realized_day = round(realized_day + leg_pnl, 2)
                    record_today_event("EXIT_CAP", c_name, ent, ex_px, leg_pnl, "Replay Max Loss Hit", event_time=f"{tm_s}:00")
                    pos, locked, stop_rsn = None, True, "DAY_CAP_HIT"
                    break
                if init_sl_pts > 0 or trail_step_pts > 0:
                    trail_sl = compute_trail_sl(ent, peak_px, trail_sl, init_sl_pts, trail_step_pts)
                    if trail_sl > 0 and bar_lo <= trail_sl:
                        leg_pnl = round((trail_sl - ent) * qty, 2)
                        realized_day = round(realized_day + leg_pnl, 2)
                        record_today_event("SL_EXIT", c_name, ent, trail_sl, leg_pnl, "Replay Trail SL", event_time=f"{tm_s}:00")
                        pos, trail_sl, peak_px = None, 0.0, 0.0
        if flips_cnt < max_flips:
            if sp_c > (ref_d + buf_pts) and side_i != 1:
                pending = "CE"
            elif sp_c < (ref_d - buf_pts) and side_i != -1:
                pending = "PE"

    with _state_lock:
        st["replay_done_date"] = today_s
        st["flips_today"] = flips_cnt
        st["realized_pnl"] = round(realized_day, 2)
        st["peak_pnl"] = round(peak_day_pnl, 2)
        st["trail_pnl_floor"] = day_trail_floor
        st["active_side"] = side_i
        st["last_evaluated_bar"] = last_bar_id
        st["pending_side"] = pending
        st["pending_bar_id"] = last_bar_id if pending else ""
        if locked:
            st["position"] = None
            st["active_contract"] = ""
            st["unrealized_pnl"] = 0.0
            st["total_pnl"] = st["realized_pnl"]
            st["running"] = False
            st["armed"] = False
            st["stopped_for_day"] = True
            st["stop_reason"] = stop_rsn or "DAY_CAP_HIT"
        elif pos:
            cur_by_tm, cur_ord = _leg_book(pos)
            last_opt_close = float(cur_ord[-1][5]) if cur_ord else ent
            st["position"] = pos
            st["active_contract"] = format_contract_name(idx_now, exp_s, fixed_st, pos)
            st["entry_price"] = ent
            st["peak_price"] = peak_px
            st["trail_sl_price"] = trail_sl
            st["current_option_ltp"] = round(last_opt_close, 2)
            st["unrealized_pnl"] = round((last_opt_close - ent) * qty, 2)
            st["total_pnl"] = round(st["realized_pnl"] + st["unrealized_pnl"], 2)
        else:
            st["position"] = None
            st["active_contract"] = ""
            st["unrealized_pnl"] = 0.0
            st["total_pnl"] = st["realized_pnl"]

    add_log(f"Caught up missed window (09:15->{now_dt.strftime('%H:%M')}): Flips={flips_cnt}, Realized={st['realized_pnl']}")
    persist_daily_session(save_snap=True)
    return True


def step_engine_if_due():
    if not _engine_lock.acquire(blocking=False):
        return
    global _last_zero_flips_warn_ts
    try:
        now_dt = ist_now()
        mkt_open, mkt_code = is_market_open(now_dt)
        today_s = now_dt.strftime("%Y-%m-%d")
        with _state_lock:
            st["market_status"] = mkt_code
            if st.get("active_session_date") and st.get("active_session_date") != today_s:
                st["active_session_date"] = today_s
                st["replay_done_date"] = ""
                st["stopped_for_day"] = False
                st["stop_reason"] = ""
                st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = st["peak_pnl"] = 0.0
                st["trail_pnl_floor"] = None
                st["flips_today"] = 0
                st["position"] = None
                st["active_side"] = 0
                st["active_contract"] = ""
                st["pending_side"] = None
                st["pending_bar_id"] = ""
                st["last_evaluated_bar"] = ""
                st["today_trades"] = []
                if st.get("armed_date") != today_s:
                    st["armed"] = False
                    st["running"] = False
            elif not st.get("active_session_date"):
                st["active_session_date"] = today_s
            if float(cfg.get("prev_close") or 0.0) > 0:
                new_st = get_rounded_strike(cfg.get("prev_close"), cfg.get("index"))
                if new_st != st.get("fixed_strike") and st.get("position") is None:
                    st["fixed_strike"] = new_st
            should_engage = mkt_open and (st.get("armed") or st.get("armed_date") == today_s) and not st.get("stopped_for_day") and not st.get("running")
            if should_engage:
                st["armed"] = True
                st["armed_date"] = today_s
                st["running"] = True

        if should_engage:
            add_log("09:15 Market Open -> Auto-Engaging Armed Bot")
            cur_min = now_dt.hour * 60 + now_dt.minute
            open_min = hhmm_to_min(cfg.get("open_time", "09:15"), 555)
            if cur_min > open_min + max(1, int(cfg.get("timeframe_min") or 1)):
                _replay_missed_session_today(today_s, now_dt)

        if st.get("running") or mkt_open or (st.get("token_status") == "VALID" and (time.time() - float(_last_chart_sync_ts or 0.0)) > 45.0):
            refresh_current_day_chart(force=False, update_ref=not cfg.get("manual_locked"))

        cur_min = now_dt.hour * 60 + now_dt.minute
        close_min = hhmm_to_min(cfg.get("close_time", "15:25"), 925)
        if cur_min > close_min and (st.get("running") or st.get("position") in ("CE", "PE")):
            qty = max(1, int(cfg.get("lots") or 1)) * get_lot_size(cfg.get("index"))
            exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
            is_live_mode = (cfg.get("mode") or "PAPER").upper() == "LIVE"
            if st.get("position") in ("CE", "PE"):
                ex_side = st["position"]
                ex_contract = st.get("active_contract") or format_contract_name(cfg["index"], exp_s, st["fixed_strike"], ex_side)
                ex_entry = round(float(st["entry_price"]), 2)
                ex_px = round(float(st.get("current_option_ltp") or ex_entry), 2)
                ok_sell, _ = place_upstox_order(ex_side, "SELL", qty, f"{today_s}:{cfg['index']}:EOD_SELL:{ex_side}")
                if not is_live_mode or ok_sell:
                    leg_pnl = round((ex_px - ex_entry) * qty, 2)
                    record_today_event("EOD_EXIT", ex_contract, ex_entry, ex_px, leg_pnl, "Auto Market Close Exit")
                    with _state_lock:
                        st["realized_pnl"] = round(float(st["realized_pnl"]) + leg_pnl, 2)
                        st["unrealized_pnl"] = 0.0
                        st["total_pnl"] = st["realized_pnl"]
                        st["position"] = None
                        st["active_contract"] = ""
            with _state_lock:
                st["running"] = False
                st["armed"] = False
                st["stopped_for_day"] = True
                st["stop_reason"] = "AUTO_EXIT_EOD"
            persist_daily_session(save_snap=True)
            return

        if st["stopped_for_day"]:
            st["running"] = False
            return
        if not mkt_open or not st["running"]:
            return
        if (time.time() - float(st.get("last_tick_ts") or 0.0)) < 3.0:
            return
        st["last_tick_ts"] = time.time()
        tok = (cfg.get("upstox_access_token") or "").strip()
        idx_now = norm_idx(cfg["index"])
        idx_key = UPSTOX_IDX_KEYS.get(idx_now, "")
        fixed_st = int(st["fixed_strike"] or 0)
        _ensure_option_keys_ready(idx_now, fixed_st)
        ce_k = (cfg.get("ce_instrument_key") or "").strip()
        pe_k = (cfg.get("pe_instrument_key") or "").strip()
        exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
        max_flips = max(0, int(cfg.get("max_flips_per_day") or 0))
        is_live_mode = (cfg.get("mode") or "PAPER").upper() == "LIVE"
        ltp_map = fetch_upstox_ltp_map([k for k in (idx_key, ce_k, pe_k) if k], tok) if tok else {}
        live_spot = ltp_map.get(idx_key)
        live_ce_p = ltp_map.get(ce_k)
        live_pe_p = ltp_map.get(pe_k)
        if live_spot is not None:
            st["index_ltp"] = round(float(live_spot), 2)
            _record_live_1m_tick(today_s, live_spot)
        res_bars = st.get("chart_candles") or []
        latest_bar_id = f"{res_bars[-1]['date']} {res_bars[-1]['time']}" if res_bars else ""
        qty = max(1, int(cfg["lots"])) * get_lot_size(idx_now)
        init_sl_pts = abs(float(cfg.get("init_sl_pts") or 0.0))
        trail_step_pts = abs(float(cfg.get("trail_step_pts") or 0.0))
        if st["pending_side"]:
            side = st["pending_side"]
            p_bar = st.get("pending_bar_id") or latest_bar_id or "tick"
            opt_p = live_ce_p if side == "CE" else live_pe_p
            if opt_p is not None and float(opt_p) > 0:
                new_entry_px = round(float(opt_p), 2)
                new_contract = format_contract_name(idx_now, exp_s, fixed_st, side)
                prev_side = st["position"]
                if prev_side and prev_side != side:
                    prev_contract = st.get("active_contract") or format_contract_name(idx_now, exp_s, fixed_st, prev_side)
                    prev_entry_px = round(float(st["entry_price"]), 2)
                    prev_exit_px = round(float(st.get("current_option_ltp") or prev_entry_px), 2)
                    ok_sell, sell_ref = place_upstox_order(prev_side, "SELL", qty, f"{today_s}:{idx_now}:{p_bar}:FLIP_SELL:{prev_side}")
                    if is_live_mode and not ok_sell:
                        return
                    leg_pnl = round((prev_exit_px - prev_entry_px) * qty, 2)
                    with _state_lock:
                        st["realized_pnl"] = round(float(st["realized_pnl"]) + leg_pnl, 2)
                        st["unrealized_pnl"] = 0.0
                        st["total_pnl"] = st["realized_pnl"]
                    record_today_event("FLIP_EXIT", prev_contract, prev_entry_px, prev_exit_px, leg_pnl, f"Flip -> {new_contract} ({sell_ref})")
                ok_buy, buy_ref = place_upstox_order(side, "BUY", qty, f"{today_s}:{idx_now}:{p_bar}:BUY:{side}")
                if is_live_mode and not ok_buy:
                    return
                with _state_lock:
                    st["pending_side"] = None
                    st["pending_bar_id"] = ""
                    st["flips_today"] = int(st.get("flips_today") or 0) + 1
                    st["position"] = side
                    st["active_side"] = 1 if side == "CE" else -1
                    st["active_contract"] = new_contract
                    st["entry_price"] = new_entry_px
                    st["peak_price"] = new_entry_px
                    st["current_option_ltp"] = new_entry_px
                    st["trail_sl_price"] = compute_trail_sl(new_entry_px, new_entry_px, 0.0, init_sl_pts, trail_step_pts)
                record_today_event("ENTRY", new_contract, new_entry_px, None, None, f"{cfg.get('mode')} #{st['flips_today']} ({buy_ref})")
        cur_opt_ltp = live_ce_p if st["position"] == "CE" else (live_pe_p if st["position"] == "PE" else None)
        with _state_lock:
            if cur_opt_ltp is not None and float(cur_opt_ltp) > 0:
                st["current_option_ltp"] = round(float(cur_opt_ltp), 2)
            if st["position"] in ("CE", "PE") and cur_opt_ltp is not None:
                st["unrealized_pnl"] = round((float(cur_opt_ltp) - float(st["entry_price"])) * qty, 2)
                if float(cur_opt_ltp) > float(st.get("peak_price") or 0.0):
                    st["peak_price"] = round(float(cur_opt_ltp), 2)
                st["trail_sl_price"] = compute_trail_sl(st["entry_price"], st["peak_price"], st["trail_sl_price"], init_sl_pts, trail_step_pts)
            elif st["position"] is None:
                st["unrealized_pnl"] = 0.0
            st["total_pnl"] = round(float(st["realized_pnl"]) + float(st["unrealized_pnl"]), 2)
            trail_floor = _update_trailing_profit(st["total_pnl"])
            tgt = abs(float(cfg.get("target_profit") or 0.0))
            ml = -abs(float(cfg.get("max_loss") or 0.0))
            hit_tgt = tgt > 0 and st["total_pnl"] >= tgt
            hit_ml = ml < 0 and st["total_pnl"] <= ml
            hit_trail = trail_floor is not None and st["total_pnl"] <= float(trail_floor)
            hit_sl = st["position"] in ("CE", "PE") and float(st.get("trail_sl_price") or 0.0) > 0 and float(st.get("current_option_ltp") or 0.0) <= float(st.get("trail_sl_price"))
        if hit_sl and not (hit_tgt or hit_ml or hit_trail):
            ex_side = st["position"]
            ex_contract = st.get("active_contract") or format_contract_name(idx_now, exp_s, fixed_st, ex_side)
            ex_entry = round(float(st["entry_price"]), 2)
            ex_px = round(float(st.get("current_option_ltp") or ex_entry), 2)
            ok_sl, _ = place_upstox_order(ex_side, "SELL", qty, f"{today_s}:{idx_now}:{latest_bar_id}:SL_SELL:{ex_side}")
            if not is_live_mode or ok_sl:
                leg_pnl = round((ex_px - ex_entry) * qty, 2)
                with _state_lock:
                    st["realized_pnl"] = round(float(st["realized_pnl"]) + leg_pnl, 2)
                    st["unrealized_pnl"] = 0.0
                    st["total_pnl"] = st["realized_pnl"]
                    st["position"] = None
                    st["active_contract"] = ""
                    st["trail_sl_price"] = 0.0
                    st["peak_price"] = 0.0
                record_today_event("SL_EXIT", ex_contract, ex_entry, ex_px, leg_pnl, "Live Trail SL Hit")
        if hit_tgt or hit_ml or hit_trail:
            if st["position"] in ("CE", "PE"):
                ex_side = st["position"]
                ex_contract = st.get("active_contract") or format_contract_name(idx_now, exp_s, fixed_st, ex_side)
                ex_entry = round(float(st["entry_price"]), 2)
                ex_px = round(float(st.get("current_option_ltp") or ex_entry), 2)
                ok_cap, _ = place_upstox_order(ex_side, "SELL", qty, f"{today_s}:{idx_now}:CAP_SELL:{ex_side}")
                if not is_live_mode or ok_cap:
                    leg_pnl = round((ex_px - ex_entry) * qty, 2)
                    record_today_event("EXIT_CAP", ex_contract, ex_entry, ex_px, leg_pnl, "Day Cap Hit")
                    with _state_lock:
                        st["position"] = None
                        st["active_contract"] = ""
                        st["total_pnl"] = round(float(st["realized_pnl"]) + leg_pnl, 2)
            with _state_lock:
                st["realized_pnl"] = st["total_pnl"]
                st["unrealized_pnl"] = 0.0
                st["running"] = False
                st["armed"] = False
                st["stopped_for_day"] = True
                st["stop_reason"] = "DAY_CAP_HIT"
            persist_daily_session(save_snap=True)
            return
        tf_now = max(1, min(int(cfg.get("timeframe_min") or 1), 240))
        closed_bars = [b for b in res_bars if _is_candle_closed(b["time"], tf_now, now_dt)]
        ref = float(closed_bars[0]["close"]) if (closed_bars and (not cfg.get("manual_locked") or float(cfg.get("ref_line") or 0.0) <= 0)) else float(cfg.get("ref_line") or 0.0)
        if ref > 0 and not cfg.get("manual_locked"):
            cfg["ref_line"] = round(ref, 2)
        buf_pts = abs(float(cfg.get("flip_buffer_pts") or 0.0))
        if max_flips <= 0 and (time.time() - _last_zero_flips_warn_ts) > 300:
            _last_zero_flips_warn_ts = time.time()
            add_log("Warning: Max Flips/Day is 0 -> Auto entries disabled")
        if ref > 0 and max_flips > 0 and len(closed_bars) >= 2:
            last_closed = closed_bars[-1]
            eval_id = f"{last_closed['date']} {last_closed['time']}"
            eval_close = float(last_closed["close"])
            if eval_id != st.get("last_evaluated_bar"):
                with _state_lock:
                    if int(st.get("flips_today") or 0) < max_flips:
                        if eval_close > (ref + buf_pts) and int(st.get("active_side") or 0) != 1:
                            st["pending_side"] = "CE"
                            st["pending_bar_id"] = eval_id
                            st["last_evaluated_bar"] = eval_id
                            add_log(f"Signal CE armed on closed {tf_now}m bar {last_closed['time']} (close {eval_close:.2f} > ref {ref:.2f})")
                        elif eval_close < (ref - buf_pts) and int(st.get("active_side") or 0) != -1:
                            st["pending_side"] = "PE"
                            st["pending_bar_id"] = eval_id
                            st["last_evaluated_bar"] = eval_id
                            add_log(f"Signal PE armed on closed {tf_now}m bar {last_closed['time']} (close {eval_close:.2f} < ref {ref:.2f})")
        persist_daily_session(save_snap=False)
    except Exception as e:
        add_log(f"Engine catch: {e}")
    finally:
        _engine_lock.release()


def _background_loop():
    while True:
        try:
            step_engine_if_due()
        except Exception:
            pass
        time.sleep(5.0)


def start_background_worker():
    global _bg_started
    if not _bg_started:
        _bg_started = True
        threading.Thread(target=_background_loop, daemon=True).start()


def calc_upstox_fno_trade_charges(entry_price, exit_price, qty, exchange="NSE"):
    buy_val = max(0.0, float(entry_price or 0.0)) * max(1, int(qty or 1))
    sell_val = max(0.0, float(exit_price or 0.0)) * max(1, int(qty or 1))
    turnover = buy_val + sell_val
    if turnover <= 0:
        return 0.0
    brokerage = 40.0
    stt = sell_val * 0.001
    txn = turnover * (0.000325 if str(exchange).upper() == "BSE" else 0.0003503)
    sebi = turnover * 0.000001
    stamp = buy_val * 0.00003
    gst = 0.18 * (brokerage + txn + sebi)
    return round(brokerage + stt + txn + sebi + stamp + gst, 2)


def calc_report_metrics(daily_rows, all_trades, overall_pnl):
    day_pnls = [float(d.get("pnl") or 0.0) for d in daily_rows]
    trade_pnls = [float(t.get("pnl") or 0.0) for t in all_trades]
    max_profit = round(max((day_pnls or [0.0]) + (trade_pnls or [0.0])), 2) if (day_pnls or trade_pnls) else 0.0
    max_loss = round(min((day_pnls or [0.0]) + (trade_pnls or [0.0])), 2) if (day_pnls or trade_pnls) else 0.0
    total_trades = len(trade_pnls)
    expectancy = round(overall_pnl / total_trades, 2) if total_trades > 0 else 0.0
    sharpe = 0.0
    series = day_pnls if len(day_pnls) >= 2 else trade_pnls
    if len(series) >= 2:
        mean_r = sum(series) / len(series)
        var_r = sum((x - mean_r) ** 2 for x in series) / (len(series) - 1)
        std_r = math.sqrt(var_r)
        if std_r > 1e-9:
            sharpe = round((mean_r / std_r) * (math.sqrt(252) if len(day_pnls) >= 2 else 1.0), 2)
    return {"sharpe_ratio": sharpe, "expectancy": expectancy, "max_profit": max_profit, "max_loss": max_loss, "total_trades": total_trades}


def _compute_day_prev_closes(all_sorted_days, by_day_1m, daily_candles, fallback_pc):
    day_close_map = {}
    for c in (daily_candles or []):
        d_s = str(c.get("date") or "").strip()
        cl_v = _num(c.get("close"))
        if d_s and cl_v is not None and cl_v > 0:
            day_close_map[d_s] = round(float(cl_v), 2)
    for ds, bars in (by_day_1m or {}).items():
        if ds not in day_close_map and bars:
            last_cl = _num(bars[-1].get("close"))
            if last_cl is not None and last_cl > 0:
                day_close_map[ds] = round(float(last_cl), 2)
    ordered_dates = sorted(set(list(day_close_map.keys()) + list(all_sorted_days)))
    prev_close_for_day = {}
    last_known = round(float(fallback_pc), 2)
    for d_s in ordered_dates:
        prev_close_for_day[d_s] = last_known
        if d_s in day_close_map:
            last_known = day_close_map[d_s]
    return {ds: prev_close_for_day.get(ds, round(float(fallback_pc), 2)) for ds in all_sorted_days}


def _backtest_single_day(ds, day_1m_bars, strike_v, exp_s, ce_bars, pe_bars, params):
    idx_code = params["idx"]
    tf_min = params["tf_min"]
    qty = params["qty"]
    exch_code = params["exch_code"]
    tgt = params["tgt"]
    ml = params["ml"]
    init_sl_pts = params["init_sl_pts"]
    trail_step_pts = params["trail_step_pts"]
    trail_active_after = params["trail_active_after"]
    trail_profit_step = params["trail_profit_step"]
    buf_pts = params.get("flip_buffer_pts", 0.0)
    max_flips = max(1, int(params.get("max_flips_per_day") or 4))
    use_1st = params["use_1st"]
    manual_ref = params["manual_ref"]
    deduct_charges = params["deduct_charges"]
    cs = _resample_from_0915(day_1m_bars, tf_min)
    if not cs:
        return None
    ce_by_tm, ce_ord = _build_option_bar_lookup(ce_bars, tf_min)
    pe_by_tm, pe_ord = _build_option_bar_lookup(pe_bars, tf_min)
    real_opt = bool(ce_ord and pe_ord)
    ref_d = round(float(cs[0]["close"]), 2) if use_1st else round(float(manual_ref or cs[0]["close"]), 2)
    start_i = 1 if use_1st else 0
    pos, side_i, pending = None, 0, None
    flips_cnt = 0
    ent = peak_px = trail_sl = 0.0
    e_tm = ""
    realized_day = peak_day_pnl = 0.0
    day_trail_floor = None
    t_list, sigs = [], []
    reason = "Intraday Exit Time" if real_opt else "Expired Contract Not in Active CSV"
    locked = False

    def _leg_book(s_v):
        return (ce_by_tm, ce_ord) if s_v == "CE" else (pe_by_tm, pe_ord)

    def _close_leg(s_v, etm, epx, xtm, xpx, tsl, rsn, override_pnl=None):
        nonlocal realized_day
        gp = round((float(xpx) - float(epx)) * qty, 2)
        cp = calc_upstox_fno_trade_charges(epx, xpx, qty, exch_code)
        np_v = round(override_pnl if override_pnl is not None else ((gp - cp) if deduct_charges else gp), 2)
        realized_day = round(realized_day + np_v, 2)
        c_disp = format_contract_name(idx_code, exp_s, strike_v, s_v)
        t_list.append({"contract": c_disp, "strike": c_disp, "expiry": exp_s, "side": s_v, "entry_time": etm, "entry_price": round(float(epx), 2), "exit_time": xtm, "exit_price": round(float(xpx), 2), "trail_sl": round(float(tsl), 2), "pnl": np_v, "reason": rsn})

    for i in range(start_i, len(cs)):
        if locked or not real_opt:
            break
        c = cs[i]
        tm_s, sp_c = c["time"], float(c["close"])
        if pending is not None:
            nxt, pending = pending, None
            nxt_by_tm, nxt_ord = _leg_book(nxt)
            nxt_bar = _get_leg_bar(tm_s, nxt_by_tm, nxt_ord)
            if nxt_bar:
                fill_px = round(float(nxt_bar[2]), 2)
                if pos and pos != nxt:
                    prev_by_tm, prev_ord = _leg_book(pos)
                    prev_bar = _get_leg_bar(tm_s, prev_by_tm, prev_ord)
                    _close_leg(pos, e_tm, ent, tm_s, round(float(prev_bar[2]), 2) if prev_bar else ent, trail_sl, f"Flip {pos} -> {nxt}")
                    pos = None
                flips_cnt += 1
                pos, side_i = nxt, (1 if nxt == "CE" else -1)
                ent = peak_px = fill_px
                trail_sl = compute_trail_sl(ent, peak_px, 0.0, init_sl_pts, trail_step_pts)
                e_tm = tm_s
                sigs.append({"time": tm_s, "side": nxt, "price": round(float(c.get("open", sp_c)), 2)})
        if pos:
            cur_by_tm, cur_ord = _leg_book(pos)
            cur_bar = _get_leg_bar(tm_s, cur_by_tm, cur_ord)
            if cur_bar:
                _, _, _, bar_hi, bar_lo, _ = cur_bar
                peak_px = max(peak_px, bar_hi)
                hi_pnl = round(realized_day + (bar_hi - ent) * qty, 2)
                peak_day_pnl = max(peak_day_pnl, hi_pnl)
                if trail_active_after > 0 and trail_profit_step > 0 and peak_day_pnl >= trail_active_after:
                    steps_v = int((peak_day_pnl - trail_active_after) // trail_profit_step)
                    fl = round(trail_active_after + (steps_v * trail_profit_step), 2)
                    day_trail_floor = max(fl, day_trail_floor) if day_trail_floor is not None else fl
                if tgt > 0 and hi_pnl >= tgt:
                    exit_px = round(min(bar_hi, ent + (max(0.0, tgt - realized_day) / qty)), 2)
                    _close_leg(pos, e_tm, ent, tm_s, exit_px, trail_sl, "Target Hit", override_pnl=round(tgt - realized_day, 2))
                    pos, reason, locked = None, "Target Hit", True
                    break
                if day_trail_floor is not None and (realized_day + (bar_lo - ent) * qty) <= day_trail_floor:
                    exit_px = round(max(bar_lo, ent + ((day_trail_floor - realized_day) / qty)), 2)
                    _close_leg(pos, e_tm, ent, tm_s, exit_px, trail_sl, "Trailing Profit Hit", override_pnl=round(day_trail_floor - realized_day, 2))
                    pos, reason, locked = None, "Trailing Profit Hit", True
                    break
                if ml < 0 and (realized_day + (bar_lo - ent) * qty) <= ml:
                    exit_px = round(max(0.05, ent + ((ml - realized_day) / qty)), 2)
                    _close_leg(pos, e_tm, ent, tm_s, exit_px, trail_sl, "Max Loss Hit", override_pnl=round(ml - realized_day, 2))
                    pos, reason, locked = None, "Max Loss Hit", True
                    break
                if init_sl_pts > 0 or trail_step_pts > 0:
                    trail_sl = compute_trail_sl(ent, peak_px, trail_sl, init_sl_pts, trail_step_pts)
                    if trail_sl > 0 and bar_lo <= trail_sl:
                        _close_leg(pos, e_tm, ent, tm_s, trail_sl, trail_sl, "Trail SL")
                        pos, trail_sl, peak_px = None, 0.0, 0.0
        if flips_cnt < max_flips:
            if sp_c > (ref_d + buf_pts) and side_i != 1:
                pending = "CE"
            elif sp_c < (ref_d - buf_pts) and side_i != -1:
                pending = "PE"
    if not locked and pos and real_opt and cs:
        last_c = cs[-1]
        cur_by_tm, cur_ord = _leg_book(pos)
        last_bar = _get_leg_bar(last_c["time"], cur_by_tm, cur_ord)
        if last_bar:
            _close_leg(pos, e_tm, ent, last_c["time"], round(float(last_bar[5]), 2), trail_sl, "Intraday Exit Time")
    if not sigs:
        sigs = _compute_signals(cs, ref_d, buf_pts)
    return {"date": ds, "strike_used": strike_v, "expiry_used": exp_s, "expiry_label": format_expiry_label(exp_s), "ref_used": ref_d, "pnl": round(realized_day, 2) if real_opt else 0.0, "trades": len(t_list), "flips": max(0, len(t_list) - 1), "trade_details": t_list, "candles": cs, "signals": sigs, "exit_reason": reason}


init_db()
load_runtime_snapshot()
_, _init_mkt = is_market_open()
st["market_status"] = _init_mkt
if not st.get("active_session_date"):
    st["active_session_date"] = ist_now().strftime("%Y-%m-%d")
st["chart_date"] = ist_now().strftime("%Y-%m-%d")
db_init_trades = load_today_trades_from_db(st["active_session_date"], cfg["mode"], cfg["index"])
if db_init_trades:
    st["today_trades"] = db_init_trades
start_background_worker()


@app.route("/api/health")
def api_health():
    start_background_worker()
    threading.Thread(target=step_engine_if_due, daemon=True).start()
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
    threading.Thread(target=step_engine_if_due, daemon=True).start()
    with _state_lock:
        cfg["lot_size"] = get_lot_size(cfg["index"])
        st_out = dict(st)
        if float(st_out.get("prev_day_close") or 0.0) <= 0 and float(cfg.get("prev_close") or 0.0) > 0:
            st_out["prev_day_close"] = float(cfg["prev_close"])
        return jsonify({"config": cfg, "state": st_out, "lot_sizes": LOT_SIZES})


@app.route("/api/chart")
def api_chart():
    threading.Thread(target=step_engine_if_due, daemon=True).start()
    with _state_lock:
        raw_candles = st.get("chart_candles") or []
        candles = []
        for c in raw_candles:
            try:
                dt_obj = datetime.strptime(f"{c['date']} {c['time']}", "%Y-%m-%d %H:%M")
                ts_sec = int((dt_obj - timedelta(hours=5, minutes=30) - datetime(1970, 1, 1)).total_seconds())
                candles.append({
                    "time": ts_sec,
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                })
            except Exception:
                continue
        return jsonify({
            "ok": True,
            "chart_date": st.get("chart_date") or "",
            "ref_line": float(cfg.get("ref_line") or st.get("first_candle_close") or 0.0),
            "spot": float(st.get("index_ltp") or 0.0),
            "candles": candles,
            "signals": st.get("chart_signals") or [],
        })


@app.route("/api/credentials-lock", methods=["POST"])
def api_credentials_lock():
    b = request.get_json(force=True) or {}
    cfg["credentials_locked"] = bool(b.get("locked", False))
    save_runtime_snapshot()
    return jsonify({"ok": True, "credentials_locked": cfg["credentials_locked"], "config": cfg})


@app.route("/api/upstox/auth-url", methods=["POST"])
def api_upstox_auth_url():
    b = request.get_json(force=True) or {}
    _update_credentials(b)
    if not cfg.get("upstox_api_key"):
        return jsonify({"ok": False, "error": "Upstox API Key required"})
    save_runtime_snapshot()
    url = f"https://api.upstox.com/v2/login/authorization/dialog?response_type=code&client_id={requests.utils.quote(cfg['upstox_api_key'], safe='')}&redirect_uri={requests.utils.quote(cfg['upstox_redirect_uri'], safe='')}"
    return jsonify({"ok": True, "auth_url": url})


@app.route("/api/upstox/exchange-code", methods=["POST"])
def api_upstox_exchange_code():
    b = request.get_json(force=True) or {}
    code = str(b.get("code") or "").strip()
    api_key = str(b.get("upstox_api_key") or cfg.get("upstox_api_key") or os.environ.get("UPSTOX_API_KEY") or "").strip()
    api_secret = str(b.get("upstox_api_secret") or cfg.get("upstox_api_secret") or os.environ.get("UPSTOX_API_SECRET") or "").strip()
    redirect_uri = str(b.get("upstox_redirect_uri") or cfg.get("upstox_redirect_uri") or "https://127.0.0.1/callback").strip()
    if not (code and api_key and api_secret):
        return jsonify({"ok": False, "error": "API Key, Secret & Code required"})
    try:
        r = _http_session.post("https://api.upstox.com/v2/login/authorization/token", data={"code": code, "client_id": api_key, "client_secret": api_secret, "redirect_uri": redirect_uri, "grant_type": "authorization_code"}, headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}, timeout=5)
        r.raise_for_status()
        tok = str((r.json() or {}).get("access_token") or "").strip()
        if not tok:
            return jsonify({"ok": False, "error": "No access_token returned"})
        cfg.update({"upstox_api_key": api_key, "upstox_api_secret": api_secret, "upstox_redirect_uri": redirect_uri, "upstox_access_token": tok})
        _hist_cache.clear()
        v = validate_upstox_token(tok)
        save_runtime_snapshot()
        return jsonify({"ok": True, "access_token": tok, "token_status": v.get("status"), "user": v.get("user", ""), "message": v.get("message", ""), "broker_margin": st.get("broker_margin")})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/verify-token", methods=["POST"])
def api_verify_token():
    b = request.get_json(force=True) or {}
    _update_credentials(b)
    tok = str(b.get("upstox_access_token") or cfg.get("upstox_access_token") or os.environ.get("UPSTOX_ACCESS_TOKEN") or "").strip()
    if tok:
        cfg["upstox_access_token"] = tok
    res = dict(validate_upstox_token(tok))
    threading.Thread(target=save_runtime_snapshot, daemon=True).start()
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


@app.route("/api/resolve-keys", methods=["POST"])
def api_resolve_keys():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    pc = float(b.get("prev_close") or cfg["prev_close"] or st.get("prev_day_close") or 0.0)
    if pc > 0 and float(cfg.get("prev_close") or 0.0) <= 0:
        cfg["prev_close"] = round(pc, 2)
    strike = get_rounded_strike(pc, idx)
    st["fixed_strike"] = strike
    try:
        return jsonify(resolve_option_keys(idx, strike, ref_date=ist_now().date(), apply_to_cfg=True, strict_date=False))
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "lot_size": get_lot_size(idx)})


@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    with _state_lock:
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
        if "credentials_locked" in b:
            cfg["credentials_locked"] = bool(b["credentials_locked"])
        cfg["manual_locked"] = bool(b.get("manual_locked", False))
        cfg["index"] = norm_idx(cfg["index"])
        if "timeframe_min" in b:
            cfg["timeframe_saved"] = True
        cfg["timeframe_min"] = max(1, min(int(cfg.get("timeframe_min") or 1), 240))
        cfg["lots"] = max(1, int(cfg.get("lots") or 1))
        cfg["lot_size"] = get_lot_size(cfg["index"])
        if "prev_close" in b:
            cfg["prev_close"] = round(float(cfg.get("prev_close") or 0.0), 2)
            cfg["manual_prev_close_override"] = False
        cfg["ref_line"] = round(float(cfg.get("ref_line") or 0.0), 2)
        cfg["target_profit"] = round(abs(float(cfg.get("target_profit") or 0.0)), 2)
        cfg["max_loss"] = round(abs(float(cfg.get("max_loss") or 0.0)), 2)
        cfg["init_sl_pts"] = round(abs(float(cfg.get("init_sl_pts") or 0.0)), 2)
        cfg["trail_step_pts"] = round(abs(float(cfg.get("trail_step_pts") or 0.0)), 2)
        cfg["trail_active_after"] = round(abs(float(cfg.get("trail_active_after") or 0.0)), 2)
        cfg["trail_profit_step"] = round(abs(float(cfg.get("trail_profit_step") or 0.0)), 2)
        cfg["flip_buffer_pts"] = round(abs(float(cfg.get("flip_buffer_pts") or 0.0)), 2)
        cfg["max_flips_per_day"] = max(0, min(int(cfg.get("max_flips_per_day") or 0), 50))
        st["fixed_strike"] = get_rounded_strike(cfg["prev_close"], cfg["index"])
        resp_cfg = dict(cfg)
    threading.Thread(target=persist_daily_session, kwargs={"save_snap": True}, daemon=True).start()
    return jsonify({"status": "ok", "config": resp_cfg, "lot_size": resp_cfg["lot_size"], "ce_instrument_key": resp_cfg["ce_instrument_key"], "pe_instrument_key": resp_cfg["pe_instrument_key"], "strike": st["fixed_strike"], "expiry": resp_cfg.get("active_expiry", ""), "broker_margin": st.get("broker_margin"), "token_status": st["token_status"]})


@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    with _state_lock:
        mkt_open, mkt_code = is_market_open()
        st["market_status"] = mkt_code
        today_s = ist_now().strftime("%Y-%m-%d")
        qty = max(1, int(cfg.get("lots") or 1)) * get_lot_size(cfg.get("index"))
        exp_s = cfg.get("active_expiry") or st.get("active_expiry") or ""
        if cmd == "start":
            if mkt_code == "WEEKEND_CLOSED":
                return jsonify({"status": "market_closed", "running": False, "state": st, "config": cfg})
            st["active_session_date"] = today_s
            st["armed_date"] = today_s
            st["armed"] = True
            st["stopped_for_day"] = False
            st["stop_reason"] = ""
            st["running"] = bool(mkt_open)
            st["last_tick_ts"] = 0.0
            if float(cfg.get("prev_close") or 0.0) > 0:
                st["fixed_strike"] = get_rounded_strike(cfg.get("prev_close"), cfg.get("index"))
            add_log(f"Armed Once for {today_s} (Mode={cfg.get('mode')}, TF={cfg.get('timeframe_min')}m, MaxFlips={cfg.get('max_flips_per_day')}, Auto @ {cfg.get('open_time')})")
            threading.Thread(target=persist_daily_session, kwargs={"save_snap": True}, daemon=True).start()
        elif cmd == "stop":
            if st["position"] in ("CE", "PE"):
                ex_side = st["position"]
                ex_contract = st.get("active_contract") or format_contract_name(cfg["index"], exp_s, st["fixed_strike"], ex_side)
                ex_entry = round(float(st["entry_price"]), 2)
                ex_px = round(float(st["current_option_ltp"] or ex_entry), 2)
                ok_sell, _ = place_upstox_order(ex_side, "SELL", qty, f"{today_s}:{cfg['index']}:MANUAL_SELL:{ex_side}")
                if (cfg.get("mode") or "PAPER").upper() != "LIVE" or ok_sell:
                    leg_pnl = round((ex_px - ex_entry) * qty, 2)
                    record_today_event("MANUAL_EXIT", ex_contract, ex_entry, ex_px, leg_pnl, "Manual Exit")
                    st["realized_pnl"] = round(float(st["realized_pnl"]) + leg_pnl, 2)
                    st["unrealized_pnl"] = 0.0
                    st["total_pnl"] = st["realized_pnl"]
                    st["position"] = None
                    st["active_contract"] = ""
            st["running"] = False
            st["armed"] = False
            st["stopped_for_day"] = True
            st["stop_reason"] = "MANUAL_EXIT_DAY_CLOSED"
            threading.Thread(target=persist_daily_session, kwargs={"save_snap": True}, daemon=True).start()
        elif cmd == "reset":
            st["position"] = None
            st["active_contract"] = ""
            st["active_side"] = 0
            st["flips_today"] = 0
            st["pending_side"] = None
            st["pending_bar_id"] = ""
            st["last_evaluated_bar"] = ""
            st["replay_done_date"] = ""
            st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = st["peak_pnl"] = 0.0
            st["trail_pnl_floor"] = None
            st["today_trades"] = []
            st["stopped_for_day"] = False
            st["stop_reason"] = ""
            threading.Thread(target=persist_daily_session, kwargs={"save_snap": True}, daemon=True).start()
        return jsonify({"status": "ok", "running": st["running"], "state": st, "config": cfg})


@app.route("/api/backtest", methods=["POST"])
def api_bt():
    try:
        b = request.get_json(force=True) or {}
        tf_min = max(1, min(int(b.get("timeframe_min") or cfg.get("timeframe_min") or 1), 240))
        deduct_charges = bool(b.get("deduct_charges", False))
        idx = norm_idx(b.get("index") or cfg["index"])
        exch_code = "BSE" if idx == "SENSEX" else "NSE"
        lots = max(1, int(b.get("lots") or cfg["lots"] or 1))
        qty = lots * get_lot_size(idx)
        days = max(1, min(int(b.get("days") or 20), 365))
        tgt = round(abs(float(b.get("target_profit") if b.get("target_profit") is not None else cfg.get("target_profit") or 0.0)), 2)
        ml = round(-abs(float(b.get("max_loss") if b.get("max_loss") is not None else cfg.get("max_loss") or 0.0)), 2)
        init_sl_pts = round(abs(float(b.get("init_sl_pts") if b.get("init_sl_pts") is not None else cfg.get("init_sl_pts") or 0.0)), 2)
        trail_step_pts = round(abs(float(b.get("trail_step_pts") if b.get("trail_step_pts") is not None else cfg.get("trail_step_pts") or 0.0)), 2)
        trail_active_after = round(abs(float(b.get("trail_active_after") if b.get("trail_active_after") is not None else cfg.get("trail_active_after") or 0.0)), 2)
        trail_profit_step = round(abs(float(b.get("trail_profit_step") if b.get("trail_profit_step") is not None else cfg.get("trail_profit_step") or 0.0)), 2)
        flip_buf = round(abs(float(b.get("flip_buffer_pts") if b.get("flip_buffer_pts") is not None else cfg.get("flip_buffer_pts") or 0.0)), 2)
        max_flips = max(1, int(b.get("max_flips_per_day") if b.get("max_flips_per_day") is not None else cfg.get("max_flips_per_day") or 4))
        use_1st = bool(b.get("use_day_first_candle_ref", True))
        fallback_pc = float(b.get("prev_close") or cfg.get("prev_close") or 25698.05)
        tok = (cfg.get("upstox_access_token") or os.environ.get("UPSTOX_ACCESS_TOKEN") or "").strip()
        idx_key = UPSTOX_IDX_KEYS.get(idx, "")
        if not tok or not idx_key:
            return jsonify({"ok": False, "error": "Verify Upstox token first.", "overall_pnl": 0.0, "monthly": [], "daily": []})
        by_day_1m = {}
        for c in fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=days, token=tok):
            by_day_1m.setdefault(c["date"], []).append(c)
        today_live = fetch_today_intraday_1m(idx_key, tok)
        if today_live:
            by_day_1m[today_live[0]["date"]] = today_live
        if not by_day_1m:
            return jsonify({"ok": False, "error": "No historical candles returned.", "overall_pnl": 0.0, "monthly": [], "daily": []})
        daily_candles = fetch_upstox_historical(idx_key, unit="days", days=days + 15, token=tok)
        all_sorted_days = sorted(by_day_1m.keys())
        day_prev_closes = _compute_day_prev_closes(all_sorted_days, by_day_1m, daily_candles, fallback_pc)
        sel_days = all_sorted_days[-days:]
        try:
            _load_instruments(idx)
        except Exception:
            pass
        day_meta, opt_keys = {}, set()
        for ds in sel_days:
            pc_for_day = day_prev_closes.get(ds, fallback_pc)
            strike_v = get_rounded_strike(pc_for_day, idx)
            day_dt = datetime.strptime(ds, "%Y-%m-%d").date()
            try:
                ki = resolve_option_keys(idx, strike_v, ref_date=day_dt, apply_to_cfg=False, strict_date=True)
                if ki.get("ok"):
                    ce_k, pe_k = ki.get("ce_instrument_key") or "", ki.get("pe_instrument_key") or ""
                    day_meta[ds] = (strike_v, ki.get("expiry") or "", pc_for_day, ce_k, pe_k)
                    if ce_k:
                        opt_keys.add(ce_k)
                    if pe_k:
                        opt_keys.add(pe_k)
                else:
                    day_meta[ds] = (strike_v, ki.get("expiry") or "", pc_for_day, "", "")
            except Exception:
                day_meta[ds] = (strike_v, "", pc_for_day, "", "")
        opt_map = {}
        if opt_keys:
            def _fetch_opt_all(ok_key):
                rows_h = fetch_upstox_historical(ok_key, "minutes", "1", min(days, 60), tok)
                rows_t = fetch_today_intraday_1m(ok_key, tok)
                if rows_t:
                    merged_o = {f"{x['date']} {x['time']}": x for x in rows_h}
                    for x in rows_t:
                        merged_o[f"{x['date']} {x['time']}"] = x
                    return sorted(merged_o.values(), key=lambda x: f"{x['date']} {x['time']}")
                return rows_h
            with ThreadPoolExecutor(max_workers=min(5, len(opt_keys))) as pool:
                futs = {pool.submit(_fetch_opt_all, k): k for k in opt_keys}
                for fut in as_completed(futs):
                    opt_map[futs[fut]] = fut.result()
        bt_params = {"idx": idx, "tf_min": tf_min, "qty": qty, "exch_code": exch_code, "tgt": tgt, "ml": ml, "init_sl_pts": init_sl_pts, "trail_step_pts": trail_step_pts, "trail_active_after": trail_active_after, "trail_profit_step": trail_profit_step, "flip_buffer_pts": flip_buf, "max_flips_per_day": max_flips, "use_1st": use_1st, "manual_ref": b.get("ref_line") or cfg.get("ref_line"), "deduct_charges": deduct_charges}
        daily, monthly_d, all_trades_flat = [], {}, []
        gross_all, w_days, l_days = 0.0, 0, 0
        for ds in sel_days:
            strike_v, exp_s, pc_for_day, ce_k, pe_k = day_meta[ds]
            res_day = _backtest_single_day(ds, by_day_1m[ds], strike_v, exp_s, [x for x in opt_map.get(ce_k, []) if x["date"] == ds], [x for x in opt_map.get(pe_k, []) if x["date"] == ds], bt_params)
            if not res_day:
                continue
            dpnl = res_day["pnl"]
            gross_all = round(gross_all + dpnl, 2)
            if dpnl > 0:
                w_days += 1
            elif dpnl < 0:
                l_days += 1
            res_day["prev_close_used"] = pc_for_day
            res_day["cum_pnl"] = gross_all
            daily.append(res_day)
            all_trades_flat.extend(res_day["trade_details"])
            mk = ds[:7]
            m = monthly_d.setdefault(mk, {"month": mk, "pnl": 0.0, "win_days": 0, "loss_days": 0, "trades": 0})
            m["pnl"] = round(m["pnl"] + dpnl, 2)
            m["trades"] += res_day["trades"]
            if dpnl > 0:
                m["win_days"] += 1
            elif dpnl < 0:
                m["loss_days"] += 1
        m_list, m_cum = [], 0.0
        for mk in sorted(monthly_d.keys()):
            m_cum = round(m_cum + monthly_d[mk]["pnl"], 2)
            monthly_d[mk]["cum_pnl"] = m_cum
            m_list.append(monthly_d[mk])
        metrics = calc_report_metrics(daily, all_trades_flat, gross_all)
        try:
            with _db_conn() as conn:
                conn.execute("INSERT INTO backtest_runs (created_at, index_name, days, timeframe_min, overall_pnl, total_trades, win_days, loss_days) VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (ist_now().strftime("%Y-%m-%d %H:%M:%S"), idx, days, tf_min, gross_all, metrics["total_trades"], w_days, l_days))
        except Exception:
            pass
        return jsonify({"ok": True, "data_source": f"UPSTOX_{tf_min}M_STRICT_EXPIRY", "overall_pnl": gross_all, "sharpe_ratio": metrics["sharpe_ratio"], "expectancy": metrics["expectancy"], "max_profit": metrics["max_profit"], "max_loss_metric": metrics["max_loss"], "total_trades": metrics["total_trades"], "win_days": w_days, "loss_days": l_days, "monthly": m_list, "daily": daily})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "overall_pnl": 0.0, "monthly": [], "daily": []}), 200


@app.route("/api/paper-report")
def api_paper_report():
    mode_u = (request.args.get("mode") or "PAPER").upper().strip()
    idx_q = (request.args.get("index") or "ALL").upper().strip()
    show_all = (request.args.get("all") or "0").strip() in ("1", "true", "yes")
    days_clamped = max(1, min(request.args.get("days", 365, type=int) or 365, 3650))
    cutoff_s = "1970-01-01" if show_all else (ist_now().date() - timedelta(days=days_clamped)).strftime("%Y-%m-%d")
    where_sql = "WHERE mode = ? AND session_date >= ?"
    params = [mode_u, cutoff_s]
    if idx_q != "ALL" and idx_q in LOT_SIZES:
        where_sql += " AND index_name = ?"
        params.append(idx_q)
    with _db_conn() as conn:
        t_rows = conn.execute(f"SELECT id, session_date, logged_at, mode, index_name, expiry, strike, contract, action, entry_price, exit_price, pnl, spot_price, ref_price, note FROM trade_journal {where_sql} ORDER BY session_date DESC, id DESC LIMIT 3000", params).fetchall()
        s_rows = conn.execute(f"SELECT session_date, mode, index_name, expiry, strike, ref_line, realized_pnl, unrealized_pnl, total_pnl, trades_count, stop_reason FROM daily_sessions {where_sql} ORDER BY session_date DESC LIMIT 1000", params).fetchall()
    trades = [dict(r) for r in t_rows]
    sessions = [dict(r) for r in s_rows]
    closed_pnls = [float(t["pnl"]) for t in trades if t.get("pnl") is not None]
    total_pnl = round(sum(float(s.get("total_pnl") or 0.0) for s in sessions), 2) if sessions else round(sum(closed_pnls), 2)
    return jsonify({"ok": True, "mode": mode_u, "days": "ALL" if show_all else days_clamped, "total_pnl": total_pnl, "trades": trades, "sessions": sessions})


@app.route("/")
def home():
    start_background_worker()
    p = os.path.join(BASE_DIR, "templates", "index.html")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            return make_response(f.read(), 200)
    return make_response("<h3>FlipCore Running</h3>", 200)
