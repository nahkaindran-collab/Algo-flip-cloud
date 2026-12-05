from flask import Flask, request, jsonify, make_response
from datetime import datetime, timedelta
import csv, gzip, io, os, time, requests

app = Flask(__name__)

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
    "timeframe_min": 1,
    "lots": 1,
    "lot_size": LOT_SIZES["NIFTY"],
    "prev_close": 25648.45,
    "ref_line": 25598.25,
    "expiry_date": "AUTO",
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
    "armed": False,
    "stopped_for_day": False,
    "stop_reason": "",
    "market_status": "CLOSED",
    "active_session_date": "",
    "ref_session_date": "",
    "prev_close_date": "",
    "active_expiry": "",
    "available_expiries": [],
    "key_basis_note": "",
    "fixed_strike": 25650,
    "broker_margin": None,
    "broker_margin_status": "NOT_LOADED",
    "position": None,
    "entry_price": 0.0,
    "peak_price": 0.0,
    "trail_sl_price": 0.0,
    "current_option_ltp": 0.0,
    "index_ltp": 25598.25,
    "realized_pnl": 0.0,
    "unrealized_pnl": 0.0,
    "total_pnl": 0.0,
    "data_source": "UPSTOX_ONLY",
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
_last_auto_attempt_ts = 0.0
_last_margin_ts = 0.0


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def hhmm_to_min(hhmm_str, default_min):
    try:
        parts = str(hhmm_str).strip().split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except Exception:
        return default_min


def last_weekday_on_or_before(d):
    while d.weekday() >= 5:
        d = d - timedelta(days=1)
    return d


def effective_trading_session_date(now_dt=None):
    """
    Returns the active/last trading session date (YYYY-MM-DD):
    - Sat/Sun -> previous Friday (or last weekday).
    - Weekday before arm_time (default 09:00) -> previous trading weekday.
    - Weekday >= arm_time -> today's trading date.
    """
    dt = now_dt or ist_now()
    arm_m = hhmm_to_min(cfg.get("arm_time", "09:00"), 9 * 60)
    cur_m = dt.hour * 60 + dt.minute
    d = dt.date()
    if d.weekday() >= 5:
        return last_weekday_on_or_before(d).strftime("%Y-%m-%d")
    if cur_m < arm_m:
        prev_d = d - timedelta(days=1)
        return last_weekday_on_or_before(prev_d).strftime("%Y-%m-%d")
    return d.strftime("%Y-%m-%d")


def is_market_open(now_dt=None):
    dt = now_dt or ist_now()
    cur_m = dt.hour * 60 + dt.minute
    arm_m = hhmm_to_min(cfg.get("arm_time", "09:00"), 9 * 60)
    open_m = hhmm_to_min(cfg.get("open_time", "09:15"), 9 * 60 + 15)
    close_m = hhmm_to_min(cfg.get("close_time", "15:25"), 15 * 60 + 25)

    if dt.weekday() >= 5:
        st["armed"] = False
        return False, "WEEKEND_CLOSED"
    if cur_m < arm_m:
        st["armed"] = False
        return False, "BEFORE_ARM"
    st["armed"] = True
    if cur_m < open_m:
        return False, "ARMED_PRE_0915"
    if cur_m > close_m:
        return False, "AFTER_MARKET"
    return True, "OPEN"


def add_log(m):
    st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {m}")
    st["logs"] = st["logs"][:250]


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


def fetch_broker_margin(token=None, force=False):
    global _last_margin_ts
    tok = (token if token is not None else cfg.get("upstox_access_token") or "").strip()
    if not tok:
        st["broker_margin"] = None
        st["broker_margin_status"] = "NO_TOKEN"
        return None
    now_t = time.time()
    if not force and (now_t - _last_margin_ts) < 20.0 and st.get("broker_margin") is not None:
        return st["broker_margin"]
    _last_margin_ts = now_t

    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = requests.get("https://api.upstox.com/v2/user/get-funds-and-margin", headers=headers, timeout=7)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            avail_vals = []
            for seg_key in ("equity", "commodity", "derivatives"):
                seg_d = data.get(seg_key)
                if isinstance(seg_d, dict):
                    for fld in ("available_margin", "net", "opening_balance"):
                        v = seg_d.get(fld)
                        if v is not None:
                            try:
                                avail_vals.append(float(v))
                                break
                            except Exception:
                                pass
            if not avail_vals:
                for fld in ("available_margin", "net"):
                    if data.get(fld) is not None:
                        try:
                            avail_vals.append(float(data.get(fld)))
                        except Exception:
                            pass
            if avail_vals:
                tot_m = round(sum(avail_vals), 2)
                st["broker_margin"] = tot_m
                st["broker_margin_status"] = "LIVE"
                return tot_m
        st["broker_margin_status"] = f"HTTP_{r.status_code}"
    except Exception as e:
        st["broker_margin_status"] = "ERR"
        add_log(f"Upstox Margin fetch error: {e}")
    return st.get("broker_margin")


def validate_upstox_token(token):
    tok = (token or "").strip()
    if not tok:
        st["token_status"] = "EMPTY"
        st["token_user"] = ""
        st["broker_margin"] = None
        st["broker_margin_status"] = "NO_TOKEN"
        return {"valid": False, "status": "EMPTY", "message": "Token empty"}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = requests.get("https://api.upstox.com/v2/user/profile", headers=headers, timeout=6)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            uname = data.get("user_name") or data.get("user_id") or "Verified"
            st["token_status"] = "VALID"
            st["token_user"] = str(uname)
            m_val = fetch_broker_margin(tok, force=True)
            add_log(f"Upstox Token Verified: {uname}" + (f" | Margin: Rs.{m_val:.2f}" if m_val is not None else ""))
            return {"valid": True, "status": "VALID", "user": uname, "broker_margin": m_val}

        q = requests.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": "NSE_INDEX|Nifty 50"},
            headers=headers,
            timeout=6,
        )
        if q.status_code == 200:
            st["token_status"] = "VALID"
            st["token_user"] = "Analytics"
            m_val = fetch_broker_margin(tok, force=True)
            add_log("Upstox Token Verified")
            return {"valid": True, "status": "VALID", "user": "Analytics", "broker_margin": m_val}

        st["token_status"] = "INVALID"
        st["token_user"] = ""
        add_log(f"Upstox Token Invalid (HTTP {r.status_code} / {q.status_code})")
        return {"valid": False, "status": "INVALID", "message": f"HTTP {q.status_code}"}
    except Exception as e:
        st["token_status"] = "INVALID"
        st["token_user"] = ""
        add_log(f"Upstox Token check error: {e}")
        return {"valid": False, "status": "INVALID", "message": str(e)}


def place_upstox_order(side_side, transaction_type, qty):
    if (cfg.get("mode") or "PAPER").upper() != "LIVE":
        return True, "PAPER_MODE"
    tok = (cfg.get("upstox_access_token") or "").strip()
    inst_key = (cfg.get("ce_instrument_key") if side_side == "CE" else cfg.get("pe_instrument_key") or "").strip()
    if not tok:
        add_log("LIVE order blocked: Upstox Access Token missing")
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
            add_log(f"LIVE UPSTOX ORDER: {transaction_type} {side_side} Qty={qty} OrderID={oid}")
            fetch_broker_margin(tok, force=True)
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
    resp = requests.get(url, timeout=12)
    resp.raise_for_status()
    raw = gzip.decompress(resp.content).decode("utf-8", errors="ignore")
    rows = list(csv.DictReader(io.StringIO(raw)))
    _inst_cache[url] = {"ts": time.time(), "rows": rows}
    return rows


def resolve_option_keys(idx, strike, ref_date=None, preferred_expiry=None, apply_to_cfg=True):
    idx = norm_idx(idx)
    strike_num = float(strike)
    anchor_d = ref_date or ist_now().date()
    rows = _load_instruments(idx)
    name_targets = {
        "NIFTY": {"NIFTY"},
        "BANKNIFTY": {"BANKNIFTY"},
        "SENSEX": {"SENSEX", "BSX"},
    }[idx]
    seg_targets = {"NSE_FO", "NFO", "FO"} if idx in ("NIFTY", "BANKNIFTY") else {"BSE_FO", "BFO", "FO"}

    pref_exp_str = (preferred_expiry if preferred_expiry is not None else cfg.get("expiry_date") or "AUTO").strip()

    for strict_seg in (True, False):
        candidates = []
        for r in rows:
            seg = (r.get("exchange") or r.get("segment") or "").strip().upper()
            if strict_seg and seg and seg not in seg_targets:
                continue
            inst_type = (r.get("instrument_type") or r.get("option_type") or "").strip().upper()
            if inst_type not in ("CE", "PE"):
                continue
            sym_name = (r.get("name") or r.get("underlying_symbol") or r.get("asset_symbol") or "").strip().upper()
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
            if exp_dt < anchor_d:
                continue
            candidates.append((exp_dt, inst_type, r))

        if candidates:
            all_exp_strs = sorted({x[0].strftime("%Y-%m-%d") for x in candidates})
            chosen_exp = min(x[0] for x in candidates)
            if pref_exp_str and pref_exp_str.upper() != "AUTO":
                try:
                    p_dt = datetime.strptime(pref_exp_str[:10], "%Y-%m-%d").date()
                    if any(x[0] == p_dt for x in candidates):
                        chosen_exp = p_dt
                except Exception:
                    pass

            ce_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "CE"), None)
            pe_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "PE"), None)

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

            chosen_exp_str = chosen_exp.strftime("%Y-%m-%d")
            if apply_to_cfg:
                LOT_SIZES[idx] = pulled_lot
                cfg["lot_size"] = pulled_lot
                st["active_expiry"] = chosen_exp_str
                st["available_expiries"] = all_exp_strs
                if ce_key:
                    cfg["ce_instrument_key"] = ce_key
                if pe_key:
                    cfg["pe_instrument_key"] = pe_key
                st["ce_symbol"] = ce_sym
                st["pe_symbol"] = pe_sym

            return {
                "ok": bool(ce_key and pe_key),
                "expiry": chosen_exp_str,
                "available_expiries": all_exp_strs,
                "lot_size": pulled_lot,
                "ce_instrument_key": ce_key,
                "pe_instrument_key": pe_key,
                "ce_symbol": ce_sym,
                "pe_symbol": pe_sym,
            }

    return {
        "ok": False,
        "error": f"No active CE/PE found for {idx} {int(strike_num)} on/after {anchor_d}",
        "lot_size": get_lot_size(idx),
        "available_expiries": st.get("available_expiries") or [],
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
    if not tok:
        raise RuntimeError("Upstox Access Token is missing")
    if not inst_key:
        raise RuntimeError("Instrument key is missing")
    anchor_d = datetime.strptime(effective_trading_session_date(), "%Y-%m-%d").date()
    to_d = anchor_d.strftime("%Y-%m-%d")
    from_d = (anchor_d - timedelta(days=max(15, days * 2 + 12))).strftime("%Y-%m-%d")
    enc_key = requests.utils.quote(inst_key, safe="")
    if unit == "days":
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/day/{to_d}/{from_d}"
    else:
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{interval}minute/{to_d}/{from_d}"
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    r = requests.get(url, headers=headers, timeout=9)
    if r.status_code != 200 and unit == "days":
        url_alt = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{to_d}/{from_d}"
        r = requests.get(url_alt, headers=headers, timeout=9)
    if r.status_code != 200:
        raise RuntimeError(f"Upstox historical HTTP {r.status_code}")
    candles = (((r.json() or {}).get("data") or {}).get("candles")) or []
    return _parse_upstox_candles(candles)


def _extract_0915_close(cs, fallback_ref):
    for x in cs:
        tm = str(x.get("time") or "").strip()
        if tm in ("09:15", "9:15") and x.get("close") is not None:
            return round(float(x["close"]), 2), True
    return round(float(fallback_ref), 2), False


def sync_ref(idx, session_date_str=None):
    idx = norm_idx(idx)
    sess_s = session_date_str or effective_trading_session_date()
    cfg["lot_size"] = get_lot_size(idx)

    pc = None
    pc_date = ""
    ref_v = None
    ref_date_used = sess_s
    src = "UPSTOX_ONLY"
    has_token = bool((cfg.get("upstox_access_token") or "").strip())

    if has_token:
        fetch_broker_margin(cfg.get("upstox_access_token"), force=False)
        try:
            idx_key = UPSTOX_IDX_KEYS.get(idx, "")
            u_1d = fetch_upstox_historical(idx_key, unit="days", days=15)
            past_days = [x for x in u_1d if x["date"] < sess_s]
            if past_days:
                pc = round(float(past_days[-1]["close"]), 2)
                pc_date = past_days[-1]["date"]

            u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=7)
            day_1m = [x for x in u_1m if x["date"] == sess_s]
            if not day_1m:
                prior_1m_dates = sorted({x["date"] for x in u_1m if x["date"] <= sess_s})
                if prior_1m_dates:
                    ref_date_used = prior_1m_dates[-1]
                    day_1m = [x for x in u_1m if x["date"] == ref_date_used]
            if day_1m:
                c915, found915 = _extract_0915_close(day_1m, day_1m[0]["close"])
                ref_v = c915 if found915 else round(float(day_1m[0]["close"]), 2)
                src = "UPSTOX_1M"
            elif u_1d:
                src = "UPSTOX_1D"
        except Exception as e:
            src = "UPSTOX_ERR"
            add_log(f"Upstox {idx} sync error: {e}")
    else:
        src = "NO_UPSTOX_TOKEN"

    if pc is not None:
        cfg["prev_close"] = round(float(pc), 2)
        st["prev_close_date"] = pc_date
    st["fixed_strike"] = get_strike(cfg["prev_close"], idx)

    if ref_v is not None:
        cfg["ref_line"] = round(float(ref_v), 2)
        st["index_ltp"] = round(float(ref_v), 2)
        st["ref_session_date"] = ref_date_used

    st["data_source"] = src
    st["active_session_date"] = sess_s
    st["key_basis_note"] = (
        f"Session {sess_s} | RefDate {st['ref_session_date'] or sess_s} (09:15 1m Close {cfg['ref_line']:.2f}) | "
        f"PrevClose {st['prev_close_date'] or 'Prior'} {cfg['prev_close']:.2f} -> Strike {st['fixed_strike']} | "
        f"Expiry {st.get('active_expiry') or cfg.get('expiry_date') or 'AUTO'}"
    )

    key_info = {}
    try:
        sess_dt = datetime.strptime(sess_s, "%Y-%m-%d").date()
        key_info = resolve_option_keys(
            idx,
            st["fixed_strike"],
            ref_date=sess_dt,
            preferred_expiry=cfg.get("expiry_date"),
            apply_to_cfg=True,
        )
        if key_info.get("ok"):
            add_log(
                f"UPSTOX KEYS [{st['key_basis_note']}] Exp={key_info.get('expiry')} | "
                f"CE={cfg['ce_instrument_key']} | PE={cfg['pe_instrument_key']}"
            )
    except Exception as e:
        add_log(f"Option instrument lookup error: {e}")

    add_log(
        f"{idx} [{src}] Session={sess_s} RefDate={st['ref_session_date'] or sess_s} "
        f"09:15Ref={cfg['ref_line']:.2f} PrevClose={cfg['prev_close']:.2f} Strike={st['fixed_strike']}"
    )
    return {
        "prev_close": round(float(cfg["prev_close"]), 2),
        "ref_line": round(float(cfg["ref_line"]), 2),
        "strike": st["fixed_strike"],
        "lot_size": cfg["lot_size"],
        "source": st["data_source"],
        "active_session_date": st["active_session_date"],
        "ref_session_date": st["ref_session_date"],
        "key_basis_note": st["key_basis_note"],
        "expiry": key_info.get("expiry", st.get("active_expiry", "")),
        "available_expiries": key_info.get("available_expiries", st.get("available_expiries", [])),
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "broker_margin": st.get("broker_margin"),
    }


def auto_sync_session_if_needed():
    global _last_auto_attempt_ts
    sess_s = effective_trading_session_date()
    need_rollover = (st.get("active_session_date") != sess_s)
    need_keys = (not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key") or not st.get("available_expiries"))

    if not need_rollover and not need_keys:
        return

    now_t = time.time()
    if not need_rollover and (now_t - _last_auto_attempt_ts) < 25.0:
        return
    _last_auto_attempt_ts = now_t

    if need_rollover and st.get("active_session_date"):
        add_log(f"Session Rollover ({st.get('active_session_date')} -> {sess_s}): Refreshing 09:15 Ref, Strike & CE/PE Keys...")
        cfg["ce_instrument_key"] = ""
        cfg["pe_instrument_key"] = ""
        st["ce_symbol"] = ""
        st["pe_symbol"] = ""
        st["stopped_for_day"] = False
        st["stop_reason"] = ""

    sync_ref(cfg["index"], session_date_str=sess_s)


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
    auto_sync_session_if_needed()
    if cfg.get("upstox_access_token") and st.get("token_status") == "VALID":
        fetch_broker_margin(cfg.get("upstox_access_token"), force=False)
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


_, _init_mkt = is_market_open()
st["market_status"] = _init_mkt
add_log(f"Upstox-Only Algo Terminal initialized - NIFTY Lot={LOT_SIZES['NIFTY']} | Market={_init_mkt} | Arm {cfg['arm_time']} / Open {cfg['open_time']}")
try:
    auto_sync_session_if_needed()
except Exception:
    pass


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
        sync_info = sync_ref(cfg["index"])
        return jsonify({
            "ok": True,
            "access_token": tok,
            "token_status": v.get("status"),
            "user": v.get("user", ""),
            "broker_margin": st.get("broker_margin"),
            "expiry": sync_info.get("expiry", ""),
            "available_expiries": sync_info.get("available_expiries", []),
            "ce_instrument_key": cfg["ce_instrument_key"],
            "pe_instrument_key": cfg["pe_instrument_key"],
        })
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
            sync_info = sync_ref(cfg["index"])
            res["ce_instrument_key"] = cfg["ce_instrument_key"]
            res["pe_instrument_key"] = cfg["pe_instrument_key"]
            res["lot_size"] = cfg["lot_size"]
            res["prev_close"] = cfg["prev_close"]
            res["ref_line"] = cfg["ref_line"]
            res["strike"] = st["fixed_strike"]
            res["broker_margin"] = st.get("broker_margin")
            res["expiry"] = sync_info.get("expiry", "")
            res["available_expiries"] = sync_info.get("available_expiries", [])
        except Exception:
            pass
    return jsonify(res)


@app.route("/api/sync-market", methods=["POST"])
def api_sync():
    b = request.get_json(force=True) or {}
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    if "expiry_date" in b and b.get("expiry_date"):
        cfg["expiry_date"] = str(b.get("expiry_date")).strip()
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
    if "expiry_date" in b and b.get("expiry_date"):
        cfg["expiry_date"] = str(b.get("expiry_date")).strip()
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    try:
        sess_dt = datetime.strptime(effective_trading_session_date(), "%Y-%m-%d").date()
        info = resolve_option_keys(idx, strike, ref_date=sess_dt, preferred_expiry=cfg.get("expiry_date"), apply_to_cfg=True)
        if info.get("ok"):
            add_log(f"Upstox Keys ({idx} Exp={info.get('expiry')} Lot={info.get('lot_size')} {strike} CE/PE): {cfg['ce_instrument_key']} | {cfg['pe_instrument_key']}")
        return jsonify(info)
    except Exception as e:
        add_log(f"Key lookup error: {e}")
        return jsonify({
            "ok": False,
            "error": str(e),
            "lot_size": get_lot_size(idx),
            "available_expiries": st.get("available_expiries") or [],
            "ce_instrument_key": cfg["ce_instrument_key"],
            "pe_instrument_key": cfg["pe_instrument_key"],
        })


@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    old_idx = norm_idx(cfg["index"])
    old_exp = str(cfg.get("expiry_date") or "AUTO")
    for k in [
        "mode", "index", "timeframe_min", "lots", "prev_close", "ref_line", "expiry_date",
        "target_profit", "max_loss", "init_sl_pts", "trail_step_pts",
        "arm_time", "open_time", "close_time",
        "upstox_api_key", "upstox_api_secret", "upstox_redirect_uri",
        "upstox_access_token", "ce_instrument_key", "pe_instrument_key",
    ]:
        if k in b:
            cfg[k] = b[k]
    cfg["index"] = norm_idx(cfg["index"])
    cfg["expiry_date"] = str(cfg.get("expiry_date") or "AUTO").strip() or "AUTO"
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
    if cfg["index"] != old_idx or cfg["expiry_date"] != old_exp or not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key"):
        sync_ref(cfg["index"])
    else:
        try:
            sess_dt = datetime.strptime(effective_trading_session_date(), "%Y-%m-%d").date()
            resolve_option_keys(cfg["index"], st["fixed_strike"], ref_date=sess_dt, preferred_expiry=cfg.get("expiry_date"), apply_to_cfg=True)
        except Exception:
            pass
    add_log(f"Saved Config -> {cfg['mode']} {cfg['index']} Exp={cfg['expiry_date']} Lots={cfg['lots']}x{cfg['lot_size']} Strike={st['fixed_strike']} Ref={cfg['ref_line']:.2f}")
    return jsonify({
        "status": "ok",
        "config": cfg,
        "lot_size": cfg["lot_size"],
        "expiry": st.get("active_expiry", ""),
        "available_expiries": st.get("available_expiries", []),
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "strike": st["fixed_strike"],
        "broker_margin": st.get("broker_margin"),
        "token_status": st["token_status"],
    })


@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    auto_sync_session_if_needed()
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
            add_log(f"Start blocked: Market is {mkt_code} (Arm {cfg['arm_time']} / Open {cfg['open_time']} to {cfg['close_time']}). Backtest works anytime.")
            return jsonify({"status": "market_closed", "running": False, "state": st, "config": cfg})
        cfg["lot_size"] = get_lot_size(cfg["index"])
        st["pending_side"] = None
        st["running"] = True
        st["last_tick_ts"] = 0.0
        if not st.get("index_ltp"):
            st["index_ltp"] = float(cfg["ref_line"])
        if not st.get("fixed_strike"):
            st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
        add_log(f"Started in {cfg['mode']} mode ({cfg['index']} Exp={st.get('active_expiry') or cfg.get('expiry_date')} Lot={cfg['lot_size']} Strike {st['fixed_strike']} Ref={cfg['ref_line']:.2f})")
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
    if "expiry_date" in b and b.get("expiry_date"):
        cfg["expiry_date"] = str(b.get("expiry_date")).strip()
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
    pref_exp = str(cfg.get("expiry_date") or "AUTO").strip()

    if not (cfg.get("upstox_access_token") or "").strip():
        return jsonify({
            "ok": False,
            "error": "Upstox Access Token required for Upstox-only backtest (Yahoo disabled)",
            "index": idx,
            "lot_size": lot_sz,
            "qty": qty,
            "data_source": "NO_UPSTOX_TOKEN",
            "overall_pnl": 0.0,
            "win_days": 0,
            "loss_days": 0,
            "total_days": 0,
            "monthly": [],
            "daily": [],
        })

    by_day = {}
    daily_close_map = {}
    src = "UPSTOX_1M_ONLY"

    try:
        idx_key = UPSTOX_IDX_KEYS[idx]
        u_c = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=days)
        for c in u_c:
            by_day.setdefault(c["date"], []).append(c)
        u_1d = fetch_upstox_historical(idx_key, unit="days", days=days + 6)
        for dc in u_1d:
            daily_close_map[dc["date"]] = round(float(dc["close"]), 2)
    except Exception as e:
        add_log(f"Upstox backtest fetch error: {e}")
        return jsonify({
            "ok": False,
            "error": str(e),
            "index": idx,
            "lot_size": lot_sz,
            "qty": qty,
            "data_source": "UPSTOX_ERR",
            "overall_pnl": 0.0,
            "win_days": 0,
            "loss_days": 0,
            "total_days": 0,
            "monthly": [],
            "daily": [],
        })

    if not by_day:
        return jsonify({
            "ok": False,
            "error": "No Upstox 1-minute historical candles returned",
            "index": idx,
            "lot_size": lot_sz,
            "qty": qty,
            "data_source": "UPSTOX_EMPTY",
            "overall_pnl": 0.0,
            "win_days": 0,
            "loss_days": 0,
            "total_days": 0,
            "monthly": [],
            "daily": [],
        })

    all_sorted_days = sorted(by_day.keys())
    for d_key in all_sorted_days:
        if d_key not in daily_close_map and by_day[d_key]:
            daily_close_map[d_key] = round(float(by_day[d_key][-1]["close"]), 2)

    sel_days = all_sorted_days[-days:]
    daily, monthly_d, overall, w_days, l_days = [], {}, 0.0, 0, 0
    real_opt_days = 0
    strike_opt_cache = {}

    def _get_real_option_maps(day_str, day_strike):
        cache_k = (day_str, day_strike, pref_exp)
        if cache_k in strike_opt_cache:
            return strike_opt_cache[cache_k]
        res_pair = ({}, {}, False, "", "", "")
        try:
            d_obj = datetime.strptime(day_str, "%Y-%m-%d").date()
            k_info = resolve_option_keys(idx, day_strike, ref_date=d_obj, preferred_expiry=pref_exp, apply_to_cfg=False)
            ce_k = k_info.get("ce_instrument_key") or ""
            pe_k = k_info.get("pe_instrument_key") or ""
            exp_u = k_info.get("expiry") or ""
            if ce_k and pe_k:
                ce_c = fetch_upstox_historical(ce_k, unit="minutes", interval="1", days=days)
                pe_c = fetch_upstox_historical(pe_k, unit="minutes", interval="1", days=days)
                c_map = {f"{x['date']} {x['time']}": x for x in ce_c}
                p_map = {f"{x['date']} {x['time']}": x for x in pe_c}
                if c_map and p_map:
                    res_pair = (c_map, p_map, True, ce_k, pe_k, exp_u)
        except Exception:
            pass
        strike_opt_cache[cache_k] = res_pair
        return res_pair

    for ds in sel_days:
        cs = by_day[ds]
        prior_dates = [d for d in sorted(daily_close_map.keys()) if d < ds]
        day_prev_close = daily_close_map[prior_dates[-1]] if prior_dates else float(cfg["prev_close"])
        strike_val = get_strike(day_prev_close, idx)
        ce_map_d, pe_map_d, opt_real_d, ce_k_used, pe_k_used, exp_used = _get_real_option_maps(ds, strike_val)
        if opt_real_d:
            real_opt_days += 1

        def _opt_price(side, dt_str, time_str, use_open=False):
            k = f"{dt_str} {time_str}"
            if opt_real_d:
                row = ce_map_d.get(k) if side == "CE" else pe_map_d.get(k)
                if row:
                    return round(float(row["open"] if use_open else row["close"]), 2), True
            return None, False

        if use_1st and cs:
            ref_d, found915 = _extract_0915_close(cs, cfg["ref_line"])
            if found915:
                idx915 = next(i for i, x in enumerate(cs) if str(x.get("time") or "").strip() in ("09:15", "9:15"))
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
        reason = "Close" if opt_real_d else "No Option 1m Candles"
        day_locked = False

        for i in range(start_i, len(cs)):
            if day_locked or not opt_real_d:
                break
            c = cs[i]
            sp_c = c["close"]
            tm_s = c["time"]

            if pending is not None and not day_locked:
                side = pending
                pending = None
                opt_o, ok_o = _opt_price(side, ds, tm_s, use_open=True)
                if not ok_o:
                    continue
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
                cur_opt_c, ok_c = _opt_price(pos, ds, tm_s, use_open=False)
                if ok_c:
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
                cur_opt_c, ok_c = _opt_price(pos, ds, tm_s, use_open=False)
                if ok_c:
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

        if not day_locked and pos is not None and cs and opt_real_d:
            last_c = cs[-1]
            last_opt, ok_l = _opt_price(pos, ds, last_c["time"], use_open=False)
            if ok_l:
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
            "prev_close_used": round(day_prev_close, 2),
            "strike_used": strike_val,
            "expiry_used": exp_used,
            "ce_key": ce_k_used,
            "pe_key": pe_k_used,
            "opt_feed": "UPSTOX_1M_OPT" if opt_real_d else "NO_UPSTOX_OPT_1M",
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

    src = f"UPSTOX_1M_ONLY ({real_opt_days}/{len(sel_days)}d Opt 1m)"

    return jsonify({
        "ok": True,
        "index": idx,
        "lots": lots,
        "lot_size": lot_sz,
        "qty": qty,
        "expiry": pref_exp,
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
            return make_response
