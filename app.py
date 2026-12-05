from flask import Flask, request, jsonify, make_response
from datetime import datetime, timedelta
import csv, gzip, io, os, time, requests

app = Flask(__name__)

LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 20}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100}
YAHOO_SYMS = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "SENSEX": "^BSESN"}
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
    "timeframe_min": 1,
    "lots": 1,
    "lot_size": LOT_SIZES["NIFTY"],
    "prev_close": 25648.45,
    "ref_line": 25598.25,
    "target_profit": 0.0,
    "max_loss": 0.0,
    "init_sl_pts": 0.0,
    "trail_step_pts": 0.0,
    "arm_time": "09:00",
    "open_time": "09:15",
    "close_time": "15:25",
    "upstox_api_key": os.environ.get("UPSTOX_API_KEY", ""),
    "upstox_api_secret": os.environ.get("UPSTOX_API_SECRET", ""),
    "upstox_redirect_uri": os.environ.get("UPSTOX_REDIRECT_URI", "https://127.0.0.1/callback"),
    "upstox_access_token": os.environ.get("UPSTOX_ACCESS_TOKEN", ""),
    "ce_instrument_key": "",
    "pe_instrument_key": "",
}

st = {
    "running": False,
    "stopped_for_day": False,
    "stop_reason": "",
    "market_status": "CLOSED",
    "fixed_strike": 25650,
    "position": None,
    "entry_price": 0.0,
    "peak_price": 0.0,
    "trail_sl_price": 0.0,
    "current_option_ltp": 0.0,
    "index_ltp": 25598.25,
    "realized_pnl": 0.0,
    "unrealized_pnl": 0.0,
    "total_pnl": 0.0,
    "data_source": "READY",
    "token_status": "UNVERIFIED",
    "token_user": "",
    "ce_symbol": "",
    "pe_symbol": "",
    "last_tick_ts": 0.0,
    "ce_sim_p": 135.0,
    "pe_sim_p": 135.0,
    "pending_side": None,
    "logs": [],
}

_inst_cache = {}


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def hhmm_to_min(hhmm_str, default_min):
    try:
        parts = str(hhmm_str).strip().split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except Exception:
        return default_min


def is_market_open(now_dt=None):
    dt = now_dt or ist_now()
    if dt.weekday() >= 5:
        return False, "WEEKEND_CLOSED"
    cur_m = dt.hour * 60 + dt.minute
    arm_m = hhmm_to_min(cfg.get("arm_time", "09:00"), 9 * 60)
    open_m = hhmm_to_min(cfg.get("open_time", "09:15"), 9 * 60 + 15)
    close_m = hhmm_to_min(cfg.get("close_time", "15:25"), 15 * 60 + 25)
    if cur_m < arm_m:
        return False, "BEFORE_0900"
    if cur_m < open_m:
        return False, "PRE_OPEN_ARMED"
    if cur_m > close_m:
        return False, "AFTER_MARKET"
    return True, "OPEN"


def add_log(m):
    st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {m}")
    st["logs"] = st["logs"][:160]


def norm_idx(idx):
    u = (idx or "NIFTY").upper().strip()
    return u if u in LOT_SIZES else "NIFTY"


def get_lot_size(idx):
    return int(LOT_SIZES[norm_idx(idx)])


def get_strike(pc, idx):
    idx = norm_idx(idx)
    step = STRIKE_STEPS[idx]
    return int(round(float(pc) / step) * step)


def compute_trail_sl(entry_px, peak_px, cur_sl_px, init_sl_pts, step_pts):
    entry_px = float(entry_px)
    peak_px = max(float(peak_px), entry_px)
    init_sl = abs(float(init_sl_pts or 0.0))
    step = abs(float(step_pts or 0.0))

    base_sl = round(entry_px - init_sl, 2) if init_sl > 0 else 0.0
    new_sl = max(base_sl, round(float(cur_sl_px or 0.0), 2))

    if step > 0:
        adv_pts = max(0.0, peak_px - entry_px)
        steps_gained = int((adv_pts + 1e-9) // step)
        if steps_gained > 0:
            stepped_sl = (
                round((entry_px - init_sl) + (steps_gained * step), 2)
                if init_sl > 0
                else round(entry_px + ((steps_gained - 1) * step), 2)
            )
            if stepped_sl > new_sl:
                new_sl = stepped_sl

    return round(max(0.0, new_sl), 2)


def validate_upstox_token(token):
    tok = (token or "").strip()
    if not tok:
        st["token_status"] = "EMPTY"
        st["token_user"] = ""
        return {"valid": False, "status": "EMPTY", "message": "Token empty"}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = requests.get("https://api.upstox.com/v2/user/profile", headers=headers, timeout=6)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            uname = data.get("user_name") or data.get("user_id") or "Verified"
            st["token_status"] = "VALID"
            st["token_user"] = str(uname)
            add_log(f"Upstox Token Verified: {uname}")
            return {"valid": True, "status": "VALID", "user": uname}

        q = requests.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": "NSE_INDEX|Nifty 50"},
            headers=headers,
            timeout=6,
        )
        if q.status_code == 200:
            st["token_status"] = "VALID"
            st["token_user"] = "Analytics"
            add_log("Upstox Analytics Token Verified (Read-Only Data)")
            return {"valid": True, "status": "VALID", "user": "Analytics"}

        st["token_status"] = "INVALID"
        st["token_user"] = ""
        add_log(f"Upstox Token Invalid (Profile HTTP {r.status_code}, Quote HTTP {q.status_code})")
        return {"valid": False, "status": "INVALID", "message": f"HTTP {q.status_code}"}
    except Exception as e:
        st["token_status"] = "INVALID"
        st["token_user"] = ""
        add_log(f"Token check failed: {e}")
        return {"valid": False, "status": "INVALID", "message": str(e)}


def place_upstox_order(side_side, transaction_type, qty):
    if (cfg.get("mode") or "PAPER").upper() != "LIVE":
        return True, "PAPER_MODE"
    tok = (cfg.get("upstox_access_token") or "").strip()
    inst_key = (cfg.get("ce_instrument_key") if side_side == "CE" else cfg.get("pe_instrument_key") or "").strip()
    if not tok:
        add_log("LIVE order blocked: Access Token missing")
        return False, "NO_TOKEN"
    if not inst_key:
        add_log(f"LIVE order blocked: {side_side} instrument key missing")
        return False, "NO_INST_KEY"

    payload = {
        "quantity": int(qty),
        "product": "I",
        "validity": "DAY",
        "price": 0,
        "tag": "FLIPCORE",
        "instrument_token": inst_key,
        "order_type": "MARKET",
        "transaction_type": transaction_type,
        "disclosed_quantity": 0,
        "trigger_price": 0,
        "is_amo": False,
    }
    headers = {
        "Authorization": f"Bearer {tok}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    try:
        resp = requests.post("https://api.upstox.com/v2/order/place", json=payload, headers=headers, timeout=8)
        body = resp.json() if resp.content else {}
        if resp.status_code in (200, 201) and (body.get("status") == "success" or (body.get("data") or {}).get("order_id")):
            oid = (body.get("data") or {}).get("order_id") or "OK"
            add_log(f"LIVE UPSTOX ORDER SUCCESS: {transaction_type} {side_side} Qty={qty} OrderID={oid}")
            return True, oid
        err_detail = body.get("message") or (body.get("errors") or [{}])[0].get("message") or f"HTTP {resp.status_code}"
        add_log(f"LIVE UPSTOX ORDER FAILED ({transaction_type} {side_side} Qty={qty}): {err_detail}")
        return False, err_detail
    except Exception as e:
        add_log(f"LIVE UPSTOX ORDER ERROR: {e}")
        return False, str(e)


def _load_instruments(idx):
    idx = norm_idx(idx)
    url = INST_URLS[idx]
    cached = _inst_cache.get(url)
    if cached and (time.time() - cached["ts"]) < 3600:
        return cached["rows"]
    resp = requests.get(url, timeout=8)
    resp.raise_for_status()
    raw = gzip.decompress(resp.content).decode("utf-8", errors="ignore")
    rows = list(csv.DictReader(io.StringIO(raw)))
    _inst_cache[url] = {"ts": time.time(), "rows": rows}
    return rows


def resolve_option_keys(idx, strike):
    idx = norm_idx(idx)
    strike_num = float(strike)
    today_d = ist_now().date()
    rows = _load_instruments(idx)
    name_targets = {
        "NIFTY": {"NIFTY"},
        "BANKNIFTY": {"BANKNIFTY"},
        "SENSEX": {"SENSEX", "BSX"},
    }[idx]
    seg_targets = {"NSE_FO"} if idx in ("NIFTY", "BANKNIFTY") else {"BSE_FO"}

    candidates = []
    for r in rows:
        seg = (r.get("exchange") or r.get("segment") or "").strip().upper()
        if seg not in seg_targets:
            continue
        inst_type = (r.get("instrument_type") or "").strip().upper()
        if inst_type not in ("CE", "PE"):
            continue
        sym_name = (r.get("name") or r.get("underlying_symbol") or "").strip().upper()
        tsym = (r.get("tradingsymbol") or "").strip().upper()
        if sym_name not in name_targets and not tsym.startswith(idx):
            continue
        try:
            st_val = float(r.get("strike") or r.get("strike_price") or 0)
        except Exception:
            continue
        if abs(st_val - strike_num) > 0.01:
            continue
        exp_raw = (r.get("expiry") or "").strip()[:10]
        try:
            exp_dt = datetime.strptime(exp_raw, "%Y-%m-%d").date()
        except Exception:
            continue
        if exp_dt < today_d:
            continue
        candidates.append((exp_dt, inst_type, r))

    if not candidates:
        return {"ok": False, "error": f"No active CE/PE found for {idx} {int(strike_num)}", "lot_size": get_lot_size(idx)}

    nearest_exp = min(x[0] for x in candidates)
    ce_row = next((x[2] for x in candidates if x[0] == nearest_exp and x[1] == "CE"), None)
    pe_row = next((x[2] for x in candidates if x[0] == nearest_exp and x[1] == "PE"), None)

    ce_key = (ce_row.get("instrument_key") or "").strip() if ce_row else ""
    pe_key = (pe_row.get("instrument_key") or "").strip() if pe_row else ""
    ce_sym = (ce_row.get("tradingsymbol") or "").strip() if ce_row else ""
    pe_sym = (pe_row.get("tradingsymbol") or "").strip() if pe_row else ""

    pulled_lot = get_lot_size(idx)
    for src_row in (ce_row, pe_row):
        if src_row:
            raw_lot = (src_row.get("lot_size") or "").strip()
            if raw_lot.isdigit() and int(raw_lot) > 0:
                pulled_lot = int(raw_lot)
                break

    LOT_SIZES[idx] = pulled_lot
    cfg["lot_size"] = pulled_lot

    if ce_key:
        cfg["ce_instrument_key"] = ce_key
    if pe_key:
        cfg["pe_instrument_key"] = pe_key
    st["ce_symbol"] = ce_sym
    st["pe_symbol"] = pe_sym

    return {
        "ok": bool(ce_key and pe_key),
        "expiry": nearest_exp.strftime("%Y-%m-%d"),
        "lot_size": pulled_lot,
        "ce_instrument_key": ce_key,
        "pe_instrument_key": pe_key,
        "ce_symbol": ce_sym,
        "pe_symbol": pe_sym,
    }


def _parse_upstox_candles(raw_candles):
    out = []
    for item in (raw_candles or []):
        if not isinstance(item, list) or len(item) < 5:
            continue
        ts_str, o_v, h_v, l_v, c_v = item[0], item[1], item[2], item[3], item[4]
        dt_obj = datetime.fromisoformat(str(ts_str).replace("Z", "+00:00"))
        if dt_obj.tzinfo is not None:
            dt_ist = (dt_obj - dt_obj.utcoffset()).replace(tzinfo=None) + timedelta(hours=5, minutes=30)
        else:
            dt_ist = dt_obj
        out.append({
            "date": dt_ist.strftime("%Y-%m-%d"),
            "time": dt_ist.strftime("%H:%M"),
            "open": round(float(o_v), 2),
            "high": round(float(h_v), 2),
            "low": round(float(l_v), 2),
            "close": round(float(c_v), 2),
        })
    out.sort(key=lambda x: f"{x['date']} {x['time']}")
    return out


def fetch_upstox_historical(inst_key, unit="minutes", interval="1", days=5, token=""):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    if not tok or not inst_key:
        return []
    to_d = ist_now().date().strftime("%Y-%m-%d")
    from_d = (ist_now().date() - timedelta(days=max(10, days * 2 + 7))).strftime("%Y-%m-%d")
    enc_key = requests.utils.quote(inst_key, safe="")
    if unit == "days":
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{to_d}/{from_d}"
    else:
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{interval}minute/{to_d}/{from_d}"
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    r = requests.get(url, headers=headers, timeout=8)
    r.raise_for_status()
    candles = (((r.json() or {}).get("data") or {}).get("candles")) or []
    return _parse_upstox_candles(candles)


def get_yahoo_candles(idx, interval="1m", rng="5d"):
    idx = norm_idx(idx)
    sym = YAHOO_SYMS[idx]
    u = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(sym)}"
    r = requests.get(u, params={"interval": interval, "range": rng}, headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
    r.raise_for_status()
    res = ((r.json().get("chart") or {}).get("result") or [])
    if not res:
        return []
    ts_l = res[0].get("timestamp") or []
    q = (((res[0].get("indicators") or {}).get("quote") or [{}])[0])
    op_l, cl_l = q.get("open") or [], q.get("close") or []
    out = []
    for i, ts in enumerate(ts_l):
        if i < len(cl_l) and cl_l[i] is not None:
            o_v = op_l[i] if i < len(op_l) and op_l[i] is not None else cl_l[i]
            d = datetime.utcfromtimestamp(ts) + timedelta(hours=5, minutes=30)
            out.append({"date": d.strftime("%Y-%m-%d"), "time": d.strftime("%H:%M"), "open": round(float(o_v), 2), "close": round(float(cl_l[i]), 2)})
    return out


def _extract_0915_close(cs, fallback_ref):
    for x in cs:
        if str(x.get("time") or "").strip() == "09:15" and x.get("close") is not None:
            return round(float(x["close"]), 2), True
    return round(float(fallback_ref), 2), False


def _lock_day(reason_tag, capped_pnl, qty):
    if st["position"] in ("CE", "PE"):
        place_upstox_order(st["position"], "SELL", qty)
    st["realized_pnl"] = round(float(capped_pnl), 2)
    st["unrealized_pnl"] = 0.0
    st["total_pnl"] = round(float(capped_pnl), 2)
    st["position"] = None
    st["pending_side"] = None
    st["trail_sl_price"] = 0.0
    st["peak_price"] = 0.0
    st["running"] = False
    st["stopped_for_day"] = True
    st["stop_reason"] = f"{reason_tag}: Rs.{st['total_pnl']:.2f} (Day Locked)"
    add_log(f"{st['stop_reason']} - All legs closed, no more trades today")


def step_engine_if_due():
    mkt_open, mkt_code = is_market_open()
    st["market_status"] = mkt_code

    if st["stopped_for_day"]:
        st["running"] = False
        return

    if not mkt_open or not st["running"]:
        return

    now_t = time.time()
    if now_t - float(st.get("last_tick_ts") or 0.0) < 2.0:
        return
    st["last_tick_ts"] = now_t

    try:
        ref = float(cfg["ref_line"])
        cur_spot = float(st.get("index_ltp") or ref)
        mv = -6.5 if cur_spot <= ref else 6.5
        new_spot = round(cur_spot + mv, 2)
        st["index_ltp"] = new_spot

        ce_p = max(5.0, round(float(st.get("ce_sim_p") or 135.0) + mv * 0.5, 2))
        pe_p = max(5.0, round(float(st.get("pe_sim_p") or 135.0) - mv * 0.5, 2))
        st["ce_sim_p"] = ce_p
        st["pe_sim_p"] = pe_p

        idx_now = norm_idx(cfg["index"])
        lot_sz = get_lot_size(idx_now)
        cfg["lot_size"] = lot_sz
        qty = max(1, int(cfg["lots"])) * lot_sz
        init_sl_pts = abs(float(cfg.get("init_sl_pts") or 0.0))
        trail_step_pts = abs(float(cfg.get("trail_step_pts") or 0.0))

        if st["position"] in ("CE", "PE"):
            cur_px = ce_p if st["position"] == "CE" else pe_p
            if cur_px > float(st.get("peak_price") or 0.0):
                st["peak_price"] = cur_px
            prev_sl = float(st.get("trail_sl_price") or 0.0)
            new_sl = compute_trail_sl(st["entry_price"], st["peak_price"], prev_sl, init_sl_pts, trail_step_pts)
            if new_sl > prev_sl:
                st["trail_sl_price"] = new_sl
                add_log(f"TRAIL SL STEP-UP ({st['position']}): SL moved {prev_sl:.2f} -> {new_sl:.2f} (Peak {st['peak_price']:.2f})")

            st["current_option_ltp"] = cur_px
            if st["trail_sl_price"] > 0 and cur_px <= st["trail_sl_price"]:
                place_upstox_order(st["position"], "SELL", qty)
                leg_pnl = round((st["trail_sl_price"] - st["entry_price"]) * qty, 2)
                st["realized_pnl"] = round(st["realized_pnl"] + leg_pnl, 2)
                st["unrealized_pnl"] = 0.0
                st["total_pnl"] = st["realized_pnl"]
                add_log(f"EXIT {st['position']} @ Trail SL {st['trail_sl_price']:.2f} (Leg P&L Rs.{leg_pnl:.2f} | Day P&L Rs.{st['total_pnl']:.2f})")
                st["position"] = None
                st["trail_sl_price"] = 0.0
                st["peak_price"] = 0.0

        if st["position"] == "CE":
            st["current_option_ltp"] = ce_p
            st["unrealized_pnl"] = round((ce_p - st["entry_price"]) * qty, 2)
        elif st["position"] == "PE":
            st["current_option_ltp"] = pe_p
            st["unrealized_pnl"] = round((pe_p - st["entry_price"]) * qty, 2)
        else:
            st["unrealized_pnl"] = 0.0

        st["total_pnl"] = round(st["realized_pnl"] + st["unrealized_pnl"], 2)

        tgt = abs(float(cfg.get("target_profit") or 0.0))
        ml = -abs(float(cfg.get("max_loss") or 0.0))
        if tgt > 0 and st["total_pnl"] >= tgt:
            _lock_day("Target Hit", tgt, qty)
            return
        if ml < 0 and st["total_pnl"] <= ml:
            _lock_day("Max Loss Hit", ml, qty)
            return

        if st["pending_side"]:
            side = st["pending_side"]
            st["pending_side"] = None
            opt_p = ce_p if side == "CE" else pe_p
            if st["position"] and st["position"] != side:
                flip_pnl = round(st["realized_pnl"] + st["unrealized_pnl"], 2)
                if tgt > 0 and flip_pnl >= tgt:
                    _lock_day("Target Hit on Flip", tgt, qty)
                    return
                if ml < 0 and flip_pnl <= ml:
                    _lock_day("Max Loss Hit on Flip", ml, qty)
                    return
                place_upstox_order(st["position"], "SELL", qty)
                st["realized_pnl"] = flip_pnl
                st["unrealized_pnl"] = 0.0
                st["total_pnl"] = flip_pnl
                add_log(f"EXIT {st['position']} @ {st['current_option_ltp']:.2f} -> Flip {side} (Cum P&L Rs.{flip_pnl:.2f})")
            place_upstox_order(side, "BUY", qty)
            st["position"] = side
            st["entry_price"] = opt_p
            st["peak_price"] = opt_p
            st["current_option_ltp"] = opt_p
            st["trail_sl_price"] = compute_trail_sl(opt_p, opt_p, 0.0, init_sl_pts, trail_step_pts)
            add_log(f"OPEN BUY {side} {st['fixed_strike']} @ {opt_p:.2f} | Init Trail SL {st['trail_sl_price']:.2f} (Step {trail_step_pts} pts)")

        if new_spot > ref and st["position"] != "CE":
            st["pending_side"] = "CE"
        elif new_spot < ref and st["position"] != "PE":
            st["pending_side"] = "PE"
    except Exception as e:
        add_log(f"Engine tick error: {e}")


def sync_ref(idx):
    idx = norm_idx(idx)
    cfg["lot_size"] = get_lot_size(idx)
    pc = None
    ref_v = None
    src = st.get("data_source") or "READY"

    try:
        idx_key = UPSTOX_IDX_KEYS.get(idx, "")
        if cfg.get("upstox_access_token") and idx_key:
            u_1d = fetch_upstox_historical(idx_key, unit="days", days=10)
            today_s = ist_now().strftime("%Y-%m-%d")
            past = [x for x in u_1d if x["date"] < today_s]
            if past:
                pc = round(float(past[-1]["close"]), 2)
            u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=5)
            tm1 = [x for x in u_1m if x["date"] == today_s]
            if not tm1 and u_1m:
                tm1 = [x for x in u_1m if x["date"] == u_1m[-1]["date"]]
            if tm1:
                c915, found915 = _extract_0915_close(tm1, tm1[0]["close"])
                ref_v = c915 if found915 else round(float(tm1[0]["close"]), 2)
            if pc is not None or ref_v is not None:
                src = "UPSTOX_API"
    except Exception as e:
        add_log(f"Upstox sync note ({e}), trying Yahoo")

    if pc is None or ref_v is None:
        try:
            d1 = get_yahoo_candles(idx, "1d", "10d")
            today_s = ist_now().strftime("%Y-%m-%d")
            past = [x for x in d1 if x["date"] < today_s]
            if pc is None and past:
                pc = round(float(past[-1]["close"]), 2)
            m1 = get_yahoo_candles(idx, "1m", "5d")
            tm1 = [x for x in m1 if x["date"] == today_s]
            if not tm1 and m1:
                tm1 = [x for x in m1 if x["date"] == m1[-1]["date"]]
            if ref_v is None and tm1:
                c915, found915 = _extract_0915_close(tm1, tm1[0]["close"])
                ref_v = c915 if found915 else round(float(tm1[0]["close"]), 2)
            if pc is not None or ref_v is not None:
                src = "YAHOO_FEED"
        except Exception as e:
            add_log(f"{idx} Sync note ({e})")

    if pc is not None:
        cfg["prev_close"] = round(float(pc), 2)
    st["fixed_strike"] = get_strike(cfg["prev_close"], idx)
    if ref_v is not None:
        cfg["ref_line"] = round(float(ref_v), 2)
        st["index_ltp"] = round(float(ref_v), 2)
    st["data_source"] = src

    key_info = {}
    try:
        key_info = resolve_option_keys(idx, st["fixed_strike"])
        if key_info.get("ok"):
            add_log(f"{idx} Lot={cfg['lot_size']} | {st['fixed_strike']} Keys ({key_info.get('expiry')}): CE={cfg['ce_instrument_key']} | PE={cfg['pe_instrument_key']}")
    except Exception as e:
        add_log(f"Key auto-pull note: {e}")

    add_log(f"{idx} Sync [{src}] -> Lot={cfg['lot_size']} | PrevClose={cfg['prev_close']:.2f} | 09:15 Ref={cfg['ref_line']:.2f} | Strike={st['fixed_strike']}")
    return {
        "prev_close": round(float(cfg["prev_close"]), 2),
        "ref_line": round(float(cfg["ref_line"]), 2),
        "strike": st["fixed_strike"],
        "lot_size": cfg["lot_size"],
        "source": st["data_source"],
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "expiry": key_info.get("expiry", ""),
    }


_, _init_mkt = is_market_open()
st["market_status"] = _init_mkt
add_log(f"Algo terminal initialized - NIFTY Lot={LOT_SIZES['NIFTY']} | Market={_init_mkt} | Arm {cfg['arm_time']} / Open {cfg['open_time']}")


@app.route("/api/status")
def api_status():
    step_engine_if_due()
    cfg["lot_size"] = get_lot_size(cfg["index"])
    return jsonify({"config": cfg, "state": st, "lot_sizes": LOT_SIZES})


@app.route("/api/upstox/auth-url", methods=["POST"])
def api_upstox_auth_url():
    b = request.get_json(force=True) or {}
    api_key = str(b.get("upstox_api_key") or cfg.get("upstox_api_key") or "").strip()
    redirect_uri = str(b.get("upstox_redirect_uri") or cfg.get("upstox_redirect_uri") or "https://127.0.0.1/callback").strip()
    if api_key:
        cfg["upstox_api_key"] = api_key
    if redirect_uri:
        cfg["upstox_redirect_uri"] = redirect_uri
    if not cfg.get("upstox_api_key"):
        return jsonify({"ok": False, "error": "Upstox API Key required"})
    auth_url = (
        f"https://api.upstox.com/v2/login/authorization/dialog"
        f"?response_type=code&client_id={requests.utils.quote(cfg['upstox_api_key'], safe='')}"
        f"&redirect_uri={requests.utils.quote(cfg['upstox_redirect_uri'], safe='')}"
    )
    add_log("Generated Upstox OAuth Login URL")
    return jsonify({"ok": True, "auth_url": auth_url})


@app.route("/api/upstox/exchange-code", methods=["POST"])
def api_upstox_exchange_code():
    b = request.get_json(force=True) or {}
    code = str(b.get("code") or "").strip()
    api_key = str(b.get("upstox_api_key") or cfg.get("upstox_api_key") or "").strip()
    api_secret = str(b.get("upstox_api_secret") or cfg.get("upstox_api_secret") or "").strip()
    redirect_uri = str(b.get("upstox_redirect_uri") or cfg.get("upstox_redirect_uri") or "https://127.0.0.1/callback").strip()
    if not (code and api_key and api_secret):
        return jsonify({"ok": False, "error": "API Key, API Secret, and Auth Code required"})
    try:
        r = requests.post(
            "https://api.upstox.com/v2/login/authorization/token",
            data={
                "code": code,
                "client_id": api_key,
                "client_secret": api_secret,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            },
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            timeout=8,
        )
        r.raise_for_status()
        data = r.json() or {}
        tok = str(data.get("access_token") or "").strip()
        if not tok:
            return jsonify({"ok": False, "error": "No access_token in response"})
        cfg["upstox_api_key"] = api_key
        cfg["upstox_api_secret"] = api_secret
        cfg["upstox_redirect_uri"] = redirect_uri
        cfg["upstox_access_token"] = tok
        v = validate_upstox_token(tok)
        return jsonify({"ok": True, "access_token": tok, "token_status": v.get("status"), "user": v.get("user", "")})
    except Exception as e:
        add_log(f"Code exchange failed: {e}")
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/verify-token", methods=["POST"])
def api_verify_token():
    b = request.get_json(force=True) or {}
    if "upstox_api_key" in b:
        cfg["upstox_api_key"] = str(b.get("upstox_api_key") or "").strip()
    if "upstox_api_secret" in b:
        cfg["upstox_api_secret"] = str(b.get("upstox_api_secret") or "").strip()
    tok = str(b.get("upstox_access_token") or cfg.get("upstox_access_token") or "").strip()
    cfg["upstox_access_token"] = tok
    res = validate_upstox_token(tok)
    if res.get("valid"):
        try:
            info = resolve_option_keys(cfg["index"], st["fixed_strike"])
            res["ce_instrument_key"] = cfg["ce_instrument_key"]
            res["pe_instrument_key"] = cfg["pe_instrument_key"]
            res["lot_size"] = cfg["lot_size"]
            res["expiry"] = info.get("expiry", "")
        except Exception:
            pass
    return jsonify(res)


@app.route("/api/sync-market", methods=["POST"])
def api_sync():
    b = request.get_json(force=True) or {}
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    if b.get("prev_close"):
        cfg["prev_close"] = round(float(b.get("prev_close")), 2)
    cfg["index"] = norm_idx(b.get("index") or cfg["index"])
    cfg["lot_size"] = get_lot_size(cfg["index"])
    st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
    res = sync_ref(cfg["index"])
    return jsonify(res)


@app.route("/api/resolve-keys", methods=["POST"])
def api_resolve_keys():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    pc = float(b.get("prev_close") or cfg["prev_close"])
    strike = get_strike(pc, idx)
    st["fixed_strike"] = strike
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    try:
        info = resolve_option_keys(idx, strike)
        if info.get("ok"):
            add_log(f"Auto Keys ({idx} Lot={info.get('lot_size')} {strike} CE/PE): {cfg['ce_instrument_key']} | {cfg['pe_instrument_key']}")
        return jsonify(info)
    except Exception as e:
        add_log(f"Key lookup error: {e}")
        return jsonify({"ok": False, "error": str(e), "lot_size": get_lot_size(idx), "ce_instrument_key": cfg["ce_instrument_key"], "pe_instrument_key": cfg["pe_instrument_key"]})


@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    old_idx = norm_idx(cfg["index"])
    for k in [
        "mode", "index", "timeframe_min", "lots", "prev_close", "ref_line",
        "target_profit", "max_loss", "init_sl_pts", "trail_step_pts",
        "arm_time", "open_time", "close_time",
        "upstox_api_key", "upstox_api_secret", "upstox_redirect_uri",
        "upstox_access_token", "ce_instrument_key", "pe_instrument_key",
    ]:
        if k in b:
            cfg[k] = b[k]
    cfg["index"] = norm_idx(cfg["index"])
    cfg["lots"] = max(1, int(cfg.get("lots") or 1))
    cfg["lot_size"] = get_lot_size(cfg["index"])
    cfg["prev_close"] = round(float(cfg.get("prev_close") or 25648.45), 2)
    cfg["ref_line"] = round(float(cfg.get("ref_line") if cfg.get("ref_line") is not None else 25598.25), 2)
    raw_tgt = float(cfg.get("target_profit") if cfg.get("target_profit") is not None else 0.0)
    raw_ml = float(cfg.get("max_loss") if cfg.get("max_loss") is not None else 0.0)
    cfg["target_profit"] = round(abs(raw_tgt), 2) if raw_tgt != 0 else 0.0
    cfg["max_loss"] = round(-abs(raw_ml), 2) if raw_ml != 0 else 0.0
    cfg["init_sl_pts"] = round(abs(float(cfg.get("init_sl_pts") if cfg.get("init_sl_pts") is not None else 0.0)), 2)
    cfg["trail_step_pts"] = round(abs(float(cfg.get("trail_step_pts") if cfg.get("trail_step_pts") is not None else 0.0)), 2)
    st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
    st["index_ltp"] = cfg["ref_line"]
    if cfg.get("upstox_access_token"):
        validate_upstox_token(cfg["upstox_access_token"])
    if cfg["index"] != old_idx:
        sync_ref(cfg["index"])
    else:
        try:
            resolve_option_keys(cfg["index"], st["fixed_strike"])
        except Exception:
            pass
    add_log(f"Saved Config -> {cfg['mode']} {cfg['index']} Lots={cfg['lots']}x{cfg['lot_size']} Strike={st['fixed_strike']} Ref={cfg['ref_line']:.2f} Tgt={cfg['target_profit']:.2f} SL={cfg['max_loss']:.2f} InitSL={cfg['init_sl_pts']:.2f}pts TrailStep={cfg['trail_step_pts']:.2f}pts")
    return jsonify({
        "status": "ok",
        "config": cfg,
        "lot_size": cfg["lot_size"],
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "strike": st["fixed_strike"],
        "token_status": st["token_status"],
    })


@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    mkt_open, mkt_code = is_market_open()
    st["market_status"] = mkt_code
    qty = max(1, int(cfg.get("lots") or 1)) * get_lot_size(cfg.get("index"))
    if cmd == "start":
        if st["stopped_for_day"]:
            add_log("Day is locked (Target/SL hit). Use RESET DAY for a new session.")
            return jsonify({"status": "locked", "running": False, "state": st, "config": cfg})
        if (cfg.get("mode") or "PAPER").upper() == "LIVE" and st.get("token_status") != "VALID":
            if cfg.get("upstox_access_token"):
                validate_upstox_token(cfg["upstox_access_token"])
            if st.get("token_status") != "VALID":
                add_log("LIVE start warning: Verify Upstox Access Token before placing real orders.")
        if not mkt_open:
            st["running"] = False
            add_log(f"Start blocked: Market is {mkt_code} (Session runs 09:00 arm / 09:15 open to {cfg['close_time']}). Backtest works anytime.")
            return jsonify({"status": "market_closed", "running": False, "state": st, "config": cfg})
        cfg["lot_size"] = get_lot_size(cfg["index"])
        st["pending_side"] = None
        st["running"] = True
        st["last_tick_ts"] = 0.0
        if not st.get("index_ltp"):
            st["index_ltp"] = float(cfg["ref_line"])
        if not st.get("fixed_strike"):
            st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
        add_log(f"Started in {cfg['mode']} mode ({cfg['index']} Lot={cfg['lot_size']} Strike {st['fixed_strike']} Ref={cfg['ref_line']:.2f} TrailStep={cfg['trail_step_pts']:.2f}pts)")
        step_engine_if_due()
    elif cmd == "stop":
        if st["position"] in ("CE", "PE"):
            place_upstox_order(st["position"], "SELL", qty)
            st["realized_pnl"] = round(st["realized_pnl"] + st["unrealized_pnl"], 2)
            st["unrealized_pnl"] = 0.0
            st["position"] = None
        st["pending_side"] = None
        st["trail_sl_price"] = 0.0
        st["peak_price"] = 0.0
        st["running"] = False
        add_log("Stopped & exited active position")
    elif cmd == "reset":
        st["position"] = None
        st["pending_side"] = None
        st["trail_sl_price"] = 0.0
        st["peak_price"] = 0.0
        st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = 0.0
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
        add_log("Session reset for new day")
    return jsonify({"status": "ok", "running": st["running"], "state": st, "config": cfg})


@app.route("/api/backtest", methods=["POST"])
def api_bt():
    b = request.get_json(force=True) or {}

    if "index" in b and b.get("index"):
        cfg["index"] = norm_idx(b.get("index"))
    if "lots" in b and b.get("lots") is not None:
        cfg["lots"] = max(1, int(b.get("lots")))
    if "prev_close" in b and b.get("prev_close") is not None:
        cfg["prev_close"] = round(float(b.get("prev_close")), 2)
    if "ref_line" in b and b.get("ref_line") is not None:
        cfg["ref_line"] = round(float(b.get("ref_line")), 2)
    if "target_profit" in b and b.get("target_profit") is not None:
        tv = float(b.get("target_profit"))
        cfg["target_profit"] = round(abs(tv), 2) if tv != 0 else 0.0
    if "max_loss" in b and b.get("max_loss") is not None:
        mv = float(b.get("max_loss"))
        cfg["max_loss"] = round(-abs(mv), 2) if mv != 0 else 0.0
    if "init_sl_pts" in b and b.get("init_sl_pts") is not None:
        cfg["init_sl_pts"] = round(abs(float(b.get("init_sl_pts"))), 2)
    if "trail_step_pts" in b and b.get("trail_step_pts") is not None:
        cfg["trail_step_pts"] = round(abs(float(b.get("trail_step_pts"))), 2)

    idx = norm_idx(cfg["index"])
    lots = max(1, int(cfg["lots"]))
    lot_sz = get_lot_size(idx)
    cfg["lot_size"] = lot_sz
    qty = lots * lot_sz
    days = max(1, min(int(b.get("days") or 5), 60))
    tgt = round(abs(float(cfg.get("target_profit") or 0.0)), 2)
    ml = round(-abs(float(cfg.get("max_loss") or 0.0)), 2)
    init_sl_pts = round(abs(float(cfg.get("init_sl_pts") or 0.0)), 2)
    trail_step_pts = round(abs(float(cfg.get("trail_step_pts") or 0.0)), 2)
    use_1st = bool(b.get("use_day_first_candle_ref", True))
    strike_val = get_strike(float(cfg["prev_close"]), idx)
    st["fixed_strike"] = strike_val

    if not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key"):
        try:
            resolve_option_keys(idx, strike_val)
            lot_sz = get_lot_size(idx)
            cfg["lot_size"] = lot_sz
            qty = lots * lot_sz
        except Exception:
            pass

    ce_map = {}
    pe_map = {}
    opt_live_used = False
    if cfg.get("upstox_access_token") and cfg.get("ce_instrument_key") and cfg.get("pe_instrument_key"):
        try:
            ce_c = fetch_upstox_historical(cfg["ce_instrument_key"], unit="minutes", interval="1", days=days)
            pe_c = fetch_upstox_historical(cfg["pe_instrument_key"], unit="minutes", interval="1", days=days)
            for c in ce_c:
                ce_map[f"{c['date']} {c['time']}"] = c
            for c in pe_c:
                pe_map[f"{c['date']} {c['time']}"] = c
            if ce_map and pe_map:
                opt_live_used = True
        except Exception as e:
            add_log(f"Backtest option candle note: {e}")

    by_day = {}
    src = "NONE"
    errors = []

    if cfg.get("upstox_access_token") and UPSTOX_IDX_KEYS.get(idx):
        try:
            u_c = fetch_upstox_historical(UPSTOX_IDX_KEYS[idx], unit="minutes", interval="1", days=days)
            if u_c:
                src = "UPSTOX_1M_REAL_OPT" if opt_live_used else "UPSTOX_1M_REAL"
                for c in u_c:
                    by_day.setdefault(c["date"], []).append(c)
        except Exception as e:
            errors.append(f"Upstox 1m: {e}")

    if not by_day:
        try:
            y_1m = get_yahoo_candles(idx, "1m", "5d")
            if y_1m:
                src = "YAHOO_1M_REAL_OPT" if opt_live_used else "YAHOO_1M_REAL"
                for c in y_1m:
                    by_day.setdefault(c["date"], []).append(c)
        except Exception as e:
            errors.append(f"Yahoo 1m: {e}")

    if not by_day:
        try:
            y_5m = get_yahoo_candles(idx, "5m", "60d")
            if y_5m:
                src = "YAHOO_5M_REAL_OPT" if opt_live_used else "YAHOO_5M_REAL"
                for c in y_5m:
                    by_day.setdefault(c["date"], []).append(c)
        except Exception as e:
            errors.append(f"Yahoo 5m: {e}")

    if not by_day:
        err_msg = " ; ".join(errors) if errors else "No real historical candles returned by feed"
        add_log(f"Backtest aborted: {err_msg}")
        return jsonify({
            "ok": False,
            "error": err_msg,
            "index": idx,
            "lot_size": lot_sz,
            "qty": qty,
            "target_profit": tgt,
            "max_loss": ml,
            "init_sl_pts": init_sl_pts,
            "trail_step_pts": trail_step_pts,
            "data_source": "NO_REAL_DATA",
            "overall_pnl": 0.0,
            "win_days": 0,
            "loss_days": 0,
            "total_days": 0,
            "monthly": [],
            "daily": [],
        })

    sel_days = sorted(by_day.keys())[-days:]
    daily, monthly_d, overall, w_days, l_days = [], {}, 0.0, 0, 0

    def _opt_price(side, dt_str, time_str, sp_val, ref_val, use_open=False):
        k = f"{dt_str} {time_str}"
        if opt_live_used:
            row = ce_map.get(k) if side == "CE" else pe_map.get(k)
            if row:
                return round(float(row["open"] if use_open else row["close"]), 2)
        delta_pts = (sp_val - ref_val) if side == "CE" else -(sp_val - ref_val)
        return round(max(5.0, 135.0 + delta_pts * 0.5), 2)

    for ds in sel_days:
        cs = by_day[ds]
        if use_1st and cs:
            ref_d, found915 = _extract_0915_close(cs, cfg["ref_line"])
            if found915:
                idx915 = next(i for i, x in enumerate(cs) if str(x.get("time") or "").strip() == "09:15")
                start_i = idx915 + 1
            else:
                start_i = 1
        else:
            ref_d = round(float(cfg["ref_line"]), 2)
            start_i = 0

        pos = None
        pending = None
        ent = 0.0
        peak_px = 0.0
        trail_sl = 0.0
        entry_time = ""
        realized_day = 0.0
        trades = 0
        trade_list = []
        reason = "Close"
        day_locked = False

        for i in range(start_i, len(cs)):
            if day_locked:
                break
            c = cs[i]
            sp_o = c["open"]
            sp_c = c["close"]
            tm_s = c["time"]

            if pending is not None and not day_locked:
                side = pending
                pending = None
                opt_o = _opt_price(side, ds, tm_s, sp_o, ref_d, use_open=True)
                if pos is not None and pos != side:
                    raw_leg_pnl = (opt_o - ent) * qty
                    proj_pnl = realized_day + raw_leg_pnl
                    if tgt > 0 and proj_pnl >= tgt:
                        capped_leg = round(tgt - realized_day, 2)
                        realized_day = round(tgt, 2)
                        exit_px = round(ent + (capped_leg / qty if qty else 0.0), 2)
                        trade_list.append({
                            "strike": f"{strike_val}{pos}",
                            "entry_time": entry_time,
                            "entry_price": round(ent, 2),
                            "exit_time": tm_s,
                            "exit_price": exit_px,
                            "trail_sl": round(trail_sl, 2),
                            "pnl": capped_leg,
                            "reason": "Target Hit (Day Locked)",
                        })
                        pos = None
                        reason = "Target"
                        day_locked = True
                        break
                    if ml < 0 and proj_pnl <= ml:
                        capped_leg = round(ml - realized_day, 2)
                        realized_day = round(ml, 2)
                        exit_px = round(ent + (capped_leg / qty if qty else 0.0), 2)
                        trade_list.append({
                            "strike": f"{strike_val}{pos}",
                            "entry_time": entry_time,
                            "entry_price": round(ent, 2),
                            "exit_time": tm_s,
                            "exit_price": exit_px,
                            "trail_sl": round(trail_sl, 2),
                            "pnl": capped_leg,
                            "reason": "MaxLoss Hit (Day Locked)",
                        })
                        pos = None
                        reason = "MaxLoss"
                        day_locked = True
                        break

                    t_pnl = round(raw_leg_pnl, 2)
                    realized_day = round(realized_day + t_pnl, 2)
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": round(opt_o, 2),
                        "trail_sl": round(trail_sl, 2),
                        "pnl": t_pnl,
                        "reason": f"Flip to {side}",
                    })
                    pos = None

                if not day_locked and pos != side:
                    pos = side
                    ent = opt_o
                    peak_px = opt_o
                    trail_sl = compute_trail_sl(ent, peak_px, 0.0, init_sl_pts, trail_step_pts)
                    entry_time = tm_s
                    trades += 1

            if day_locked:
                break

            if pos is not None:
                cur_opt_c = _opt_price(pos, ds, tm_s, sp_c, ref_d, use_open=False)
                if cur_opt_c > peak_px:
                    peak_px = cur_opt_c
                trail_sl = compute_trail_sl(ent, peak_px, trail_sl, init_sl_pts, trail_step_pts)

                if trail_sl > 0 and cur_opt_c <= trail_sl:
                    t_pnl = round((trail_sl - ent) * qty, 2)
                    realized_day = round(realized_day + t_pnl, 2)
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": round(trail_sl, 2),
                        "trail_sl": round(trail_sl, 2),
                        "pnl": t_pnl,
                        "reason": f"Trail SL ({trail_step_pts:g}pt step)",
                    })
                    pos = None
                    pending = None
                    trail_sl = 0.0
                    peak_px = 0.0
                    reason = "Trail SL"

                    if tgt > 0 and realized_day >= tgt:
                        realized_day = round(tgt, 2)
                        day_locked = True
                        break
                    if ml < 0 and realized_day <= ml:
                        realized_day = round(ml, 2)
                        day_locked = True
                        break

            if pos is not None and not day_locked:
                cur_opt_c = _opt_price(pos, ds, tm_s, sp_c, ref_d, use_open=False)
                open_pnl = (cur_opt_c - ent) * qty
                cur_pnl = realized_day + open_pnl

                if tgt > 0 and cur_pnl >= tgt:
                    capped_leg = round(tgt - realized_day, 2)
                    realized_day = round(tgt, 2)
                    exit_px = round(ent + (capped_leg / qty if qty else 0.0), 2)
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": exit_px,
                        "trail_sl": round(trail_sl, 2),
                        "pnl": capped_leg,
                        "reason": "Target Hit (Day Locked)",
                    })
                    pos = None
                    pending = None
                    reason = "Target"
                    day_locked = True
                    break

                if ml < 0 and cur_pnl <= ml:
                    capped_leg = round(ml - realized_day, 2)
                    realized_day = round(ml, 2)
                    exit_px = round(ent + (capped_leg / qty if qty else 0.0), 2)
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": exit_px,
                        "trail_sl": round(trail_sl, 2),
                        "pnl": capped_leg,
                        "reason": "MaxLoss Hit (Day Locked)",
                    })
                    pos = None
                    pending = None
                    reason = "MaxLoss"
                    day_locked = True
                    break

            if sp_c > ref_d and pos != "CE":
                pending = "CE"
            elif sp_c < ref_d and pos != "PE":
                pending = "PE"

        if not day_locked and pos is not None and cs:
            last_c = cs[-1]
            last_opt = _opt_price(pos, ds, last_c["time"], last_c["close"], ref_d, use_open=False)
            t_pnl = round((last_opt - ent) * qty, 2)
            realized_day = round(realized_day + t_pnl, 2)
            trade_list.append({
                "strike": f"{strike_val}{pos}",
                "entry_time": entry_time,
                "entry_price": round(ent, 2),
                "exit_time": last_c["time"],
                "exit_price": round(last_opt, 2),
                "trail_sl": round(trail_sl, 2),
                "pnl": t_pnl,
                "reason": "Day End",
            })

        dpnl = round(realized_day, 2)
        overall = round(overall + dpnl, 2)
        if dpnl > 0:
            w_days += 1
        elif dpnl < 0:
            l_days += 1
        daily.append({
            "date": ds,
            "ref_used": round(ref_d, 2),
            "pnl": dpnl,
            "cum_pnl": overall,
            "trades": trades,
            "trade_details": trade_list,
            "status": "PROFIT" if dpnl > 0 else ("LOSS" if dpnl < 0 else "FLAT"),
            "exit_reason": reason,
        })
        mk = ds[:7]
        m = monthly_d.setdefault(mk, {"month": mk, "pnl": 0.0, "win_days": 0, "loss_days": 0, "trades": 0})
        m["pnl"] = round(m["pnl"] + dpnl, 2)
        m["trades"] += trades
        if dpnl > 0:
            m["win_days"] += 1
        elif dpnl < 0:
            m["loss_days"] += 1

    m_list, m_cum = [], 0.0
    for mk in sorted(monthly_d.keys()):
        m_cum = round(m_cum + monthly_d[mk]["pnl"], 2)
        monthly_d[mk]["cum_pnl"] = m_cum
        m_list.append(monthly_d[mk])

    return jsonify({
        "ok": True,
        "index": idx,
        "lots": lots,
        "lot_size": lot_sz,
        "qty": qty,
        "target_profit": tgt,
        "max_loss": ml,
        "init_sl_pts": init_sl_pts,
        "trail_step_pts": trail_step_pts,
        "data_source": src,
        "overall_pnl": overall,
        "win_days": w_days,
        "loss_days": l_days,
        "total_days": len(daily),
        "monthly": m_list,
        "daily": daily,
    })


@app.route("/")
def home():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "index.html")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            return make_response(f.read(), 200)
    return make_response("<h3>Flip Algo Running</h3>", 200)
