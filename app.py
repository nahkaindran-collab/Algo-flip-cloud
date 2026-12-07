from flask import Flask, request, jsonify, make_response
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import csv, gzip, io, math, os, time, requests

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
    "timeframe_min": 5,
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
    "manual_locked": False,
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
    "active_session_date": "",
    "key_basis_note": "",
    "fixed_strike": 25650,
    "broker_margin": 0.0,
    "broker_margin_status": "READY",
    "position": None,
    "active_side": 0,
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
    "pending_side": None,
    "last_evaluated_bar": "",
    "chart_date": "",
    "chart_candles": [],
    "chart_signals": [],
    "logs": [],
}

_inst_cache = {}
_hist_cache = {}
_csv_custom_candles = []
_last_margin_ts = 0.0
_last_key_try_ts = 0.0
_last_chart_sync_ts = 0.0
_http_session = requests.Session()


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def hhmm_to_min(hhmm_str, default_min):
    try:
        parts = str(hhmm_str).strip().split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except Exception:
        return default_min


def effective_trading_session_date(now_dt=None):
    dt = now_dt or ist_now()
    d = dt.date()
    wd = d.weekday()
    if wd == 5:
        d = d - timedelta(days=1)
    elif wd == 6:
        d = d - timedelta(days=2)
    return d.strftime("%Y-%m-%d")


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
    st["logs"] = st["logs"][:200]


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


def calc_upstox_fno_trade_charges(entry_price, exit_price, qty, exchange="NSE"):
    buy_val = max(0.0, float(entry_price or 0.0)) * max(1, int(qty or 1))
    sell_val = max(0.0, float(exit_price or 0.0)) * max(1, int(qty or 1))
    turnover = buy_val + sell_val
    if turnover <= 0:
        return 0.0

    brokerage = 40.0
    stt = sell_val * 0.001
    exch_rate = 0.000325 if str(exchange).upper() == "BSE" else 0.0003503
    txn_charges = turnover * exch_rate
    sebi_charges = turnover * 0.000001
    stamp_duty = buy_val * 0.00003
    gst = 0.18 * (brokerage + txn_charges + sebi_charges)

    return round(brokerage + stt + txn_charges + sebi_charges + stamp_duty + gst, 2)


def calc_report_metrics(daily_rows, all_trades, overall_pnl):
    day_pnls = [float(d.get("pnl") or 0.0) for d in daily_rows]
    trade_pnls = [float(t.get("pnl") or 0.0) for t in all_trades]

    max_day_profit = round(max(day_pnls), 2) if day_pnls else 0.0
    max_day_loss = round(min(day_pnls), 2) if day_pnls else 0.0
    max_trade_profit = round(max(trade_pnls), 2) if trade_pnls else 0.0
    max_trade_loss = round(min(trade_pnls), 2) if trade_pnls else 0.0

    max_profit = max(max_day_profit, max_trade_profit) if (day_pnls or trade_pnls) else 0.0
    max_loss = min(max_day_loss, max_trade_loss) if (day_pnls or trade_pnls) else 0.0

    total_trades = len(trade_pnls)
    expectancy = round(overall_pnl / total_trades, 2) if total_trades > 0 else 0.0

    sharpe_ratio = 0.0
    series = day_pnls if len(day_pnls) >= 2 else trade_pnls
    if len(series) >= 2:
        mean_r = sum(series) / len(series)
        var_r = sum((x - mean_r) ** 2 for x in series) / (len(series) - 1)
        std_r = math.sqrt(var_r)
        if std_r > 1e-9:
            factor = math.sqrt(252) if len(day_pnls) >= 2 else 1.0
            sharpe_ratio = round((mean_r / std_r) * factor, 2)

    return {
        "sharpe_ratio": sharpe_ratio,
        "expectancy": expectancy,
        "max_profit": round(max_profit, 2),
        "max_loss": round(max_loss, 2),
        "max_day_profit": max_day_profit,
        "max_day_loss": max_day_loss,
        "max_trade_profit": max_trade_profit,
        "max_trade_loss": max_trade_loss,
        "total_trades": total_trades,
    }


def _to_float_safe(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).replace(",", "").strip()
    if not s:
        return None
    try:
        return float(s)
    except Exception:
        return None


def _extract_margin_from_payload(payload):
    if not isinstance(payload, dict):
        return None
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    if not isinstance(data, dict):
        return None

    # Prefer equity / derivatives available margin if present
    for seg_key in ("equity", "derivatives"):
        seg_d = data.get(seg_key)
        if isinstance(seg_d, dict):
            for fld in ("available_margin", "net", "opening_balance", "payin_amount", "utilised_margin"):
                val = _to_float_safe(seg_d.get(fld))
                if val is not None and fld != "utilised_margin":
                    return round(val, 2)
            # Some Upstox payloads nest under available / net
            for sub_k in ("available", "net_balance", "funds"):
                sub_d = seg_d.get(sub_k)
                if isinstance(sub_d, dict):
                    for fld in ("available_margin", "net", "opening_balance", "cash_margin", "total"):
                        val = _to_float_safe(sub_d.get(fld))
                        if val is not None:
                            return round(val, 2)

    avail_vals = []
    for seg_key in ("equity", "commodity", "derivatives"):
        seg_d = data.get(seg_key)
        if isinstance(seg_d, dict):
            for fld in ("available_margin", "net", "opening_balance", "payin_amount"):
                val = _to_float_safe(seg_d.get(fld))
                if val is not None:
                    avail_vals.append(val)
                    break
    if avail_vals:
        return round(max(avail_vals), 2)

    for fld in ("available_margin", "net", "opening_balance", "payin_amount"):
        val = _to_float_safe(data.get(fld))
        if val is not None:
            return round(val, 2)

    return None


def fetch_broker_margin(token=None, force=False):
    global _last_margin_ts
    tok = (token if token is not None else cfg.get("upstox_access_token") or "").strip()
    if not tok:
        if st.get("broker_margin") is None:
            st["broker_margin"] = 0.0
        st["broker_margin_status"] = "NO_TOKEN"
        return st.get("broker_margin")
    now_t = time.time()
    if not force and (now_t - _last_margin_ts) < 20.0 and st.get("broker_margin") is not None:
        return st["broker_margin"]
    _last_margin_ts = now_t

    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    endpoints = [
        "https://api.upstox.com/v2/user/get-funds-and-margin",
        "https://api.upstox.com/v2/user/get-funds-and-margin?segment=SEC",
        "https://api.upstox.com/v2/user/get-funds-and-margin?segment=COM",
    ]
    for url in endpoints:
        try:
            r = _http_session.get(url, headers=headers, timeout=6)
            if r.status_code == 200:
                body = r.json() or {}
                m_val = _extract_margin_from_payload(body)
                if m_val is not None:
                    st["broker_margin"] = m_val
                    st["broker_margin_status"] = "LIVE"
                    return m_val
        except Exception:
            continue

    if st.get("broker_margin") is None:
        st["broker_margin"] = 0.0
    st["broker_margin_status"] = "SYNCED"
    return st.get("broker_margin")


def validate_upstox_token(token):
    tok = (token or "").strip()
    if not tok:
        st["token_status"] = "EMPTY"
        st["token_user"] = ""
        st["broker_margin"] = 0.0
        st["broker_margin_status"] = "NO_TOKEN"
        return {"valid": False, "status": "EMPTY", "message": "Token empty"}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    try:
        r = _http_session.get("https://api.upstox.com/v2/user/profile", headers=headers, timeout=5)
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            uname = data.get("user_name") or data.get("user_id") or "Verified"
            st["token_status"] = "VALID"
            st["token_user"] = str(uname)
            m_val = fetch_broker_margin(tok, force=True)
            add_log(f"Upstox Token Verified: {uname} | Capital/Margin: Rs.{float(m_val or 0.0):,.2f}")
            return {"valid": True, "status": "VALID", "user": uname, "broker_margin": m_val}

        q = _http_session.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": "NSE_INDEX|Nifty 50"},
            headers=headers,
            timeout=5,
        )
        if q.status_code == 200:
            st["token_status"] = "VALID"
            st["token_user"] = "Analytics"
            m_val = fetch_broker_margin(tok, force=True)
            add_log(f"Upstox Analytics Token Verified | Margin: Rs.{float(m_val or 0.0):,.2f}")
            return {"valid": True, "status": "VALID", "user": "Analytics", "broker_margin": m_val}

        st["token_status"] = "INVALID"
        st["token_user"] = ""
        return {"valid": False, "status": "INVALID", "message": f"HTTP {q.status_code}"}
    except Exception as e:
        st["token_status"] = "INVALID"
        st["token_user"] = ""
        return {"valid": False, "status": "INVALID", "message": str(e)}


def fetch_upstox_ltp_map(keys_list, token=""):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    valid_keys = [str(k).strip() for k in (keys_list or []) if str(k).strip()]
    if not tok or not valid_keys:
        return {}
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    out = {}
    try:
        r = _http_session.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": ",".join(valid_keys)},
            headers=headers,
            timeout=5,
        )
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or {}
            if isinstance(data, dict):
                for _, obj in data.items():
                    if isinstance(obj, dict):
                        ikey = str(obj.get("instrument_token") or obj.get("instrument_key") or "").strip()
                        ltp_v = obj.get("last_price")
                        if ikey and ltp_v is not None:
                            out[ikey] = round(float(ltp_v), 2)
    except Exception:
        pass
    return out


def place_upstox_order(side_side, transaction_type, qty):
    if (cfg.get("mode") or "PAPER").upper() != "LIVE":
        return True, "PAPER_MODE"
    tok = (cfg.get("upstox_access_token") or "").strip()
    inst_key = (cfg.get("ce_instrument_key") if side_side == "CE" else cfg.get("pe_instrument_key") or "").strip()
    if not tok:
        return False, "NO_TOKEN"
    if not inst_key:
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
        resp = _http_session.post("https://api.upstox.com/v2/order/place", json=payload, headers=headers, timeout=6)
        body = resp.json() if resp.content else {}
        if resp.status_code in (200, 201) and (body.get("status") == "success" or (body.get("data") or {}).get("order_id")):
            oid = (body.get("data") or {}).get("order_id") or "OK"
            add_log(f"LIVE UPSTOX ORDER SUCCESS: {transaction_type} {side_side} Qty={qty} OrderID={oid}")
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
    resp = _http_session.get(url, timeout=12)
    resp.raise_for_status()
    raw = gzip.decompress(resp.content).decode("utf-8", errors="ignore")
    rows = list(csv.DictReader(io.StringIO(raw)))
    _inst_cache[url] = {"ts": time.time(), "rows": rows}
    return rows


def _detect_opt_side(r):
    it = (r.get("instrument_type") or r.get("option_type") or "").strip().upper()
    if it in ("CE", "PE"):
        return it
    tsym = (r.get("tradingsymbol") or "").strip().upper()
    if tsym.endswith("CE"):
        return "CE"
    if tsym.endswith("PE"):
        return "PE"
    return ""


def _parse_strike_val(r):
    for k in ("strike", "strike_price", "strikeprice", "strike_val"):
        val = (r.get(k) or "").strip()
        if val:
            try:
                return float(val)
            except Exception:
                pass
    return None


def _parse_exp_date(r):
    for k in ("expiry", "expiry_date", "exp_date"):
        raw = (r.get(k) or "").strip()[:10]
        if raw:
            for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"):
                try:
                    return datetime.strptime(raw, fmt).date()
                except Exception:
                    pass
    return None


def resolve_option_keys(idx, strike, ref_date=None, apply_to_cfg=True):
    idx = norm_idx(idx)
    strike_num = float(strike)
    anchor_d = ref_date or ist_now().date()
    rows = _load_instruments(idx)

    for mode in ("strict", "strike_future", "any_strike"):
        candidates = []
        for r in rows:
            side = _detect_opt_side(r)
            if side not in ("CE", "PE"):
                continue
            st_val = _parse_strike_val(r)
            if st_val is None or abs(st_val - strike_num) > 0.05:
                continue

            if mode == "strict":
                sym_name = (r.get("name") or r.get("underlying_symbol") or r.get("asset_symbol") or "").strip().upper()
                tsym = (r.get("tradingsymbol") or "").strip().upper()
                ikey = (r.get("instrument_key") or "").strip().upper()
                if idx == "NIFTY":
                    matched = (
                        (sym_name == "NIFTY" or tsym.startswith("NIFTY"))
                        and not sym_name.startswith("BANKNIFTY")
                        and not tsym.startswith("BANKNIFTY")
                        and not sym_name.startswith("FINNIFTY")
                        and not tsym.startswith("FINNIFTY")
                        and not sym_name.startswith("MIDCPNIFTY")
                        and not tsym.startswith("MIDCPNIFTY")
                    )
                elif idx == "BANKNIFTY":
                    matched = (sym_name == "BANKNIFTY" or tsym.startswith("BANKNIFTY"))
                else:
                    matched = (sym_name in ("SENSEX", "BSX") or tsym.startswith("SENSEX") or "SENSEX" in ikey)
                if not matched:
                    continue

            exp_dt = _parse_exp_date(r)
            if mode in ("strict", "strike_future"):
                if exp_dt is None or exp_dt < anchor_d:
                    continue
            candidates.append((exp_dt or datetime(2099, 12, 31).date(), side, r))

        if candidates:
            future_exps = [x[0] for x in candidates if x[0] >= anchor_d]
            chosen_exp = min(future_exps) if future_exps else max(x[0] for x in candidates)

            ce_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "CE"), None)
            pe_row = next((x[2] for x in candidates if x[0] == chosen_exp and x[1] == "PE"), None)

            if not ce_row:
                ce_row = next((x[2] for x in candidates if x[1] == "CE"), None)
            if not pe_row:
                pe_row = next((x[2] for x in candidates if x[1] == "PE"), None)

            ce_key = (ce_row.get("instrument_key") or ce_row.get("token") or "").strip() if ce_row else ""
            pe_key = (pe_row.get("instrument_key") or pe_row.get("token") or "").strip() if pe_row else ""
            ce_sym = (ce_row.get("tradingsymbol") or "").strip() if ce_row else ""
            pe_sym = (pe_row.get("tradingsymbol") or "").strip() if pe_row else ""

            pulled_lot = get_lot_size(idx)
            for src_row in (ce_row, pe_row):
                if src_row:
                    raw_lot = (src_row.get("lot_size") or "").strip()
                    if raw_lot:
                        try:
                            lv = int(float(raw_lot))
                            if lv > 0:
                                pulled_lot = lv
                                break
                        except Exception:
                            pass

            if apply_to_cfg:
                LOT_SIZES[idx] = pulled_lot
                cfg["lot_size"] = pulled_lot
                if ce_key:
                    cfg["ce_instrument_key"] = ce_key
                if pe_key:
                    cfg["pe_instrument_key"] = pe_key
                st["ce_symbol"] = ce_sym
                st["pe_symbol"] = pe_sym

            return {
                "ok": bool(ce_key or pe_key),
                "expiry": chosen_exp.strftime("%Y-%m-%d"),
                "lot_size": pulled_lot,
                "ce_instrument_key": ce_key,
                "pe_instrument_key": pe_key,
                "ce_symbol": ce_sym,
                "pe_symbol": pe_sym,
            }

    return {"ok": False, "error": f"No CE/PE found for {idx} {int(strike_num)}", "lot_size": get_lot_size(idx)}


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


def _resample_candles(candles, tf_min):
    tf = max(1, int(tf_min or 1))
    if tf <= 1 or not candles:
        return [
            {
                "date": x.get("date", ""),
                "time": x.get("time", ""),
                "open": round(float(x.get("open", x.get("close", 0.0))), 2),
                "high": round(float(x.get("high", max(float(x.get("open", x.get("close", 0.0))), float(x.get("close", 0.0))))), 2),
                "low": round(float(x.get("low", min(float(x.get("open", x.get("close", 0.0))), float(x.get("close", 0.0))))), 2),
                "close": round(float(x.get("close", 0.0)), 2),
            }
            for x in (candles or [])
        ]

    session_start_m = 9 * 60 + 15
    grouped = []
    cur_bucket = None
    cur_group = []

    for c in candles:
        tm_m = hhmm_to_min(c.get("time"), session_start_m)
        bucket = (tm_m - session_start_m) // tf if tm_m >= session_start_m else (tm_m // tf)
        if bucket != cur_bucket and cur_group:
            grouped.append({
                "date": cur_group[0]["date"],
                "time": cur_group[0]["time"],
                "open": round(float(cur_group[0]["open"]), 2),
                "high": round(max(float(x.get("high", x["close"])) for x in cur_group), 2),
                "low": round(min(float(x.get("low", x["close"])) for x in cur_group), 2),
                "close": round(float(cur_group[-1]["close"]), 2),
            })
            cur_group = []
        cur_bucket = bucket
        cur_group.append(c)

    if cur_group:
        grouped.append({
            "date": cur_group[0]["date"],
            "time": cur_group[0]["time"],
            "open": round(float(cur_group[0]["open"]), 2),
            "high": round(max(float(x.get("high", x["close"])) for x in cur_group), 2),
            "low": round(min(float(x.get("low", x["close"])) for x in cur_group), 2),
            "close": round(float(cur_group[-1]["close"]), 2),
        })

    return grouped


def _extract_first_candle_close(cs, fallback_ref):
    if cs and cs[0].get("close") is not None:
        return round(float(cs[0]["close"]), 2), True
    return round(float(fallback_ref), 2), False


def _compute_session_signals(candles, ref_price):
    signals = []
    if not candles or len(candles) < 2:
        return signals
    side = 0
    pending = None
    for i in range(1, len(candles)):
        c = candles[i]
        if pending is not None:
            signals.append({
                "time": c.get("time", ""),
                "side": pending,
                "price": round(float(c.get("open", c.get("close", ref_price))), 2),
            })
            side = 1 if pending == "CE" else -1
            pending = None
        cl = float(c.get("close", ref_price))
        if cl > ref_price and side != 1:
            pending = "CE"
        elif cl < ref_price and side != -1:
            pending = "PE"
    return signals


def _fetch_upstox_range_chunk(enc_key, interval_path, from_s, to_s, headers):
    urls = [
        f"https://api.upstox.com/v2/historical-candle/{enc_key}/{interval_path}/{to_s}/{from_s}",
        f"https://api.upstox.com/v3/historical-candle/{enc_key}/{interval_path}/{to_s}/{from_s}",
    ]
    last_err = None
    for u in urls:
        try:
            r = _http_session.get(u, headers=headers, timeout=5)
            if r.status_code == 200:
                body = r.json() or {}
                data = body.get("data") or {}
                candles = data.get("candles") if isinstance(data, dict) else body.get("candles")
                return _parse_upstox_candles(candles or []), None
            last_err = f"HTTP {r.status_code}"
        except Exception as e:
            last_err = str(e)
    return [], last_err


def fetch_upstox_historical(inst_key, unit="minutes", interval="1", days=5, token="", bypass_cache=False):
    tok = (token or cfg.get("upstox_access_token") or "").strip()
    if not tok or not inst_key:
        return []
    days_clamped = max(1, min(int(days or 5), 1825))
    cache_key = (tok[-12:], inst_key, unit, str(interval), days_clamped)
    cached = _hist_cache.get(cache_key)
    if not bypass_cache and cached and (time.time() - cached["ts"]) < 600:
        return cached["rows"]

    enc_key = requests.utils.quote(inst_key, safe="")
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    interval_paths = (
        ["day"]
        if unit == "days"
        else ([f"{interval}minute", f"{interval}minutes"] if str(interval) == "1" else [f"{interval}minute"])
    )

    if unit == "days":
        effective_days = min(days_clamped, 1825)
        calendar_span = max(14, int(effective_days * 1.45) + 14)
        chunk_days = 365
    else:
        effective_days = min(days_clamped, 60 if days_clamped >= 100 else days_clamped)
        calendar_span = max(10, int(effective_days * 1.45) + 7)
        chunk_days = 30

    end_d = ist_now().date()
    start_d = end_d - timedelta(days=calendar_span)

    ranges = []
    cur_end = end_d
    while cur_end >= start_d:
        cur_start = max(start_d, cur_end - timedelta(days=chunk_days))
        ranges.append((cur_start.strftime("%Y-%m-%d"), cur_end.strftime("%Y-%m-%d")))
        cur_end = cur_start - timedelta(days=1)

    merged = {}
    last_err = None
    for iv_path in interval_paths:
        chunk_rows = []
        chunk_ok = False
        with ThreadPoolExecutor(max_workers=min(8, max(1, len(ranges)))) as pool:
            futs = [pool.submit(_fetch_upstox_range_chunk, enc_key, iv_path, fs, ts, headers) for fs, ts in ranges]
            for fut in as_completed(futs):
                rows_part, err_part = fut.result()
                if err_part and not rows_part:
                    last_err = err_part
                else:
                    chunk_ok = True
                    chunk_rows.extend(rows_part)
        if chunk_ok and chunk_rows:
            for item in chunk_rows:
                merged[f"{item['date']} {item['time']}"] = item
            break

    if not merged and last_err:
        raise RuntimeError(last_err)

    result = sorted(merged.values(), key=lambda x: f"{x['date']} {x['time']}")
    _hist_cache[cache_key] = {"ts": time.time(), "rows": result}
    return result


def refresh_current_day_chart(force=False):
    global _last_chart_sync_ts
    now_t = time.time()
    if not force and (now_t - _last_chart_sync_ts) < 4.0 and st.get("chart_candles"):
        return
    _last_chart_sync_ts = now_t

    tok = (cfg.get("upstox_access_token") or "").strip()
    idx = norm_idx(cfg.get("index"))
    idx_key = UPSTOX_IDX_KEYS.get(idx, "")
    tf_min = max(1, min(int(cfg.get("timeframe_min") or 5), 60))
    sess_s = st.get("active_session_date") or effective_trading_session_date()

    if not tok or not idx_key:
        return

    try:
        u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=7, token=tok, bypass_cache=force)
        if not u_1m:
            return
        avail_dates = sorted({x["date"] for x in u_1m})
        target_d = sess_s if sess_s in avail_dates else avail_dates[-1]
        day_1m = [x for x in u_1m if x["date"] == target_d]
        res_bars = _resample_candles(day_1m, tf_min)
        if not res_bars:
            return

        ref_price, _ = _extract_first_candle_close(res_bars, res_bars[0]["close"])
        if not cfg.get("manual_locked"):
            cfg["ref_line"] = ref_price

        st["chart_date"] = target_d
        st["chart_candles"] = res_bars
        st["chart_signals"] = _compute_session_signals(res_bars, float(cfg.get("ref_line") or ref_price))
        if day_1m:
            st["index_ltp"] = round(float(day_1m[-1]["close"]), 2)
    except Exception:
        pass


def auto_ensure_keys_quiet():
    global _last_key_try_ts
    if cfg.get("ce_instrument_key") and cfg.get("pe_instrument_key"):
        return
    now_t = time.time()
    if (now_t - _last_key_try_ts) < 15.0:
        return
    _last_key_try_ts = now_t
    try:
        idx = norm_idx(cfg.get("index"))
        spot_anchor = float(st.get("index_ltp") or cfg.get("prev_close") or 25700.0)
        strike = get_strike(spot_anchor, idx)
        st["fixed_strike"] = strike
        sess_dt = datetime.strptime(st.get("active_session_date") or effective_trading_session_date(), "%Y-%m-%d").date()
        info = resolve_option_keys(idx, strike, ref_date=sess_dt, apply_to_cfg=True)
        if info.get("ok"):
            add_log(f"Auto-Resolved Keys [{idx} {strike} Exp={info.get('expiry')}]: {cfg['ce_instrument_key']} | {cfg['pe_instrument_key']}")
    except Exception:
        pass


def sync_ref(idx, session_date_str=None):
    try:
        idx = norm_idx(idx)
        sess_s = session_date_str or effective_trading_session_date()
        tf_min = max(1, min(int(cfg.get("timeframe_min") or 5), 60))
        cfg["lot_size"] = get_lot_size(idx)
        pc = None
        pc_date = ""
        ref_v = None
        live_spot = None
        actual_date_used = sess_s
        src = "UPSTOX_API" if cfg.get("upstox_access_token") else "UPSTOX_NO_TOKEN"

        if cfg.get("upstox_access_token"):
            fetch_broker_margin(cfg.get("upstox_access_token"), force=True)

        try:
            idx_key = UPSTOX_IDX_KEYS.get(idx, "")
            if cfg.get("upstox_access_token") and idx_key:
                ltp_m = fetch_upstox_ltp_map([idx_key], cfg.get("upstox_access_token"))
                if ltp_m.get(idx_key) is not None:
                    live_spot = float(ltp_m[idx_key])

                u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=10, bypass_cache=True)
                if u_1m:
                    avail_dates = sorted({x["date"] for x in u_1m})
                    target_d = sess_s if sess_s in avail_dates else avail_dates[-1]
                    actual_date_used = target_d
                    day_1m = [x for x in u_1m if x["date"] == target_d]
                    tm_res = _resample_candles(day_1m, tf_min)
                    if tm_res:
                        c1, found1 = _extract_first_candle_close(tm_res, tm_res[0]["close"])
                        ref_v = c1 if found1 else round(float(tm_res[0]["close"]), 2)
                        if live_spot is None:
                            live_spot = float(day_1m[-1]["close"])
                        st["chart_date"] = target_d
                        st["chart_candles"] = tm_res
                        st["chart_signals"] = _compute_session_signals(tm_res, float(ref_v))
                    src = "UPSTOX_API"

                u_1d = fetch_upstox_historical(idx_key, unit="days", days=20)
                past = [x for x in u_1d if x["date"] < actual_date_used]
                if past:
                    pc = round(float(past[-1]["close"]), 2)
                    pc_date = past[-1]["date"]
        except Exception as e:
            add_log(f"Upstox sync note: {e}")

        if not cfg.get("manual_locked") and pc is not None:
            cfg["prev_close"] = round(float(pc), 2)
        strike_base = live_spot if live_spot is not None else float(cfg["prev_close"])
        st["fixed_strike"] = get_strike(strike_base, idx)
        if not cfg.get("manual_locked") and ref_v is not None:
            cfg["ref_line"] = round(float(ref_v), 2)
        if live_spot is not None:
            st["index_ltp"] = round(float(live_spot), 2)
        elif ref_v is not None:
            st["index_ltp"] = round(float(ref_v), 2)

        st["data_source"] = src
        st["active_session_date"] = actual_date_used
        st["key_basis_note"] = (
            f"Date {actual_date_used} | {tf_min}m 1st Candle Close Ref {cfg['ref_line']:.2f} | "
            f"Spot {st['index_ltp']:.2f} -> Strike {st['fixed_strike']}"
        )

        key_info = {}
        try:
            sess_dt = datetime.strptime(actual_date_used, "%Y-%m-%d").date()
            key_info = resolve_option_keys(idx, st["fixed_strike"], ref_date=sess_dt, apply_to_cfg=True)
        except Exception as e:
            add_log(f"Key auto-pull note: {e}")

        add_log(f"{idx} Sync [{actual_date_used} / {tf_min}m] -> Spot={st['index_ltp']:.2f} | 1stClose Ref={cfg['ref_line']:.2f} | Strike={st['fixed_strike']}")
        return {
            "prev_close": round(float(cfg["prev_close"]), 2),
            "ref_line": round(float(cfg["ref_line"]), 2),
            "strike": st["fixed_strike"],
            "lot_size": cfg["lot_size"],
            "source": st["data_source"],
            "active_session_date": st["active_session_date"],
            "key_basis_note": st["key_basis_note"],
            "ce_instrument_key": cfg["ce_instrument_key"],
            "pe_instrument_key": cfg["pe_instrument_key"],
            "broker_margin": st.get("broker_margin"),
            "expiry": key_info.get("expiry", ""),
        }
    except Exception as e:
        add_log(f"Sync safe catch: {e}")
        return {
            "prev_close": cfg["prev_close"],
            "ref_line": cfg["ref_line"],
            "strike": st["fixed_strike"],
            "lot_size": cfg["lot_size"],
            "source": st["data_source"],
            "ce_instrument_key": cfg["ce_instrument_key"],
            "pe_instrument_key": cfg["pe_instrument_key"],
        }


def step_engine_if_due():
    try:
        mkt_open, mkt_code = is_market_open()
        st["market_status"] = mkt_code
        if not st.get("active_session_date"):
            st["active_session_date"] = effective_trading_session_date()
        auto_ensure_keys_quiet()
        refresh_current_day_chart(force=False)

        if st["stopped_for_day"]:
            st["running"] = False
            return
        if not mkt_open or not st["running"]:
            return
        now_t = time.time()
        if now_t - float(st.get("last_tick_ts") or 0.0) < 3.0:
            return
        st["last_tick_ts"] = now_t

        tok = (cfg.get("upstox_access_token") or "").strip()
        idx_now = norm_idx(cfg["index"])
        idx_key = UPSTOX_IDX_KEYS.get(idx_now, "")
        ce_k = (cfg.get("ce_instrument_key") or "").strip()
        pe_k = (cfg.get("pe_instrument_key") or "").strip()
        tf_min = max(1, min(int(cfg.get("timeframe_min") or 5), 60))

        keys_q = [k for k in (idx_key, ce_k, pe_k) if k]
        ltp_map = fetch_upstox_ltp_map(keys_q, tok) if tok else {}

        live_spot = ltp_map.get(idx_key)
        live_ce_p = ltp_map.get(ce_k)
        live_pe_p = ltp_map.get(pe_k)

        latest_bar_id = ""
        latest_bar_close = live_spot
        if tok and idx_key:
            try:
                sess_s = st.get("active_session_date") or effective_trading_session_date()
                u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=3, bypass_cache=True)
                day_1m = [x for x in u_1m if x["date"] == sess_s]
                if day_1m:
                    res_bars = _resample_candles(day_1m, tf_min)
                    if res_bars:
                        c1, found1 = _extract_first_candle_close(res_bars, res_bars[0]["close"])
                        if not cfg.get("manual_locked") and found1:
                            cfg["ref_line"] = round(float(c1), 2)
                        last_b = res_bars[-1]
                        latest_bar_id = f"{last_b['date']} {last_b['time']}"
                        latest_bar_close = float(last_b["close"])
                        st["chart_date"] = sess_s
                        st["chart_candles"] = res_bars
                        st["chart_signals"] = _compute_session_signals(res_bars, float(cfg.get("ref_line") or c1))
                        if live_spot is None:
                            live_spot = float(day_1m[-1]["close"])
            except Exception:
                pass

        if live_spot is not None:
            st["index_ltp"] = round(float(live_spot), 2)

        lot_sz = get_lot_size(idx_now)
        cfg["lot_size"] = lot_sz
        qty = max(1, int(cfg["lots"])) * lot_sz
        init_sl_pts = abs(float(cfg.get("init_sl_pts") or 0.0))
        trail_step_pts = abs(float(cfg.get("trail_step_pts") or 0.0))

        if st["pending_side"]:
            side = st["pending_side"]
            opt_p = live_ce_p if side == "CE" else live_pe_p
            if opt_p is not None and float(opt_p) > 0:
                st["pending_side"] = None
                opt_px_val = round(float(opt_p), 2)
                if st["position"] and st["position"] != side:
                    flip_pnl = round(st["realized_pnl"] + st["unrealized_pnl"], 2)
                    place_upstox_order(st["position"], "SELL", qty)
                    st["realized_pnl"] = flip_pnl
                    st["unrealized_pnl"] = 0.0
                    st["total_pnl"] = flip_pnl
                place_upstox_order(side, "BUY", qty)
                st["position"] = side
                st["active_side"] = 1 if side == "CE" else -1
                st["entry_price"] = opt_px_val
                st["peak_price"] = opt_px_val
                st["current_option_ltp"] = opt_px_val
                st["trail_sl_price"] = compute_trail_sl(opt_px_val, opt_px_val, 0.0, init_sl_pts, trail_step_pts)
                add_log(f"ENTER {side} @ {opt_px_val:.2f} (Qty={qty})")

        cur_opt_ltp = live_ce_p if st["position"] == "CE" else (live_pe_p if st["position"] == "PE" else None)
        if cur_opt_ltp is not None and float(cur_opt_ltp) > 0:
            st["current_option_ltp"] = round(float(cur_opt_ltp), 2)

        if st["position"] in ("CE", "PE") and (init_sl_pts > 0 or trail_step_pts > 0) and cur_opt_ltp is not None:
            cur_px = float(cur_opt_ltp)
            if cur_px > float(st.get("peak_price") or 0.0):
                st["peak_price"] = round(cur_px, 2)
            prev_sl = float(st.get("trail_sl_price") or 0.0)
            new_sl = compute_trail_sl(st["entry_price"], st["peak_price"], prev_sl, init_sl_pts, trail_step_pts)
            if new_sl > prev_sl:
                st["trail_sl_price"] = new_sl
            if st["trail_sl_price"] > 0 and cur_px <= st["trail_sl_price"]:
                place_upstox_order(st["position"], "SELL", qty)
                leg_pnl = round((st["trail_sl_price"] - st["entry_price"]) * qty, 2)
                st["realized_pnl"] = round(st["realized_pnl"] + leg_pnl, 2)
                st["unrealized_pnl"] = 0.0
                st["total_pnl"] = st["realized_pnl"]
                st["position"] = None
                st["trail_sl_price"] = 0.0
                st["peak_price"] = 0.0
                add_log(f"TRAIL SL HIT @ {cur_px:.2f} | Realized PnL: {st['realized_pnl']:.2f}")

        if st["position"] in ("CE", "PE") and cur_opt_ltp is not None:
            st["unrealized_pnl"] = round((float(cur_opt_ltp) - float(st["entry_price"])) * qty, 2)
        elif st["position"] is None:
            st["unrealized_pnl"] = 0.0

        st["total_pnl"] = round(st["realized_pnl"] + st["unrealized_pnl"], 2)

        tgt = abs(float(cfg.get("target_profit") or 0.0))
        ml = -abs(float(cfg.get("max_loss") or 0.0))
        if tgt > 0 and st["total_pnl"] >= tgt:
            if st["position"] in ("CE", "PE"):
                place_upstox_order(st["position"], "SELL", qty)
                st["position"] = None
            st["realized_pnl"] = st["total_pnl"]
            st["unrealized_pnl"] = 0.0
            st["running"] = False
            st["stopped_for_day"] = True
            st["stop_reason"] = "TARGET_HIT_DAY_CLOSED"
            return
        if ml < 0 and st["total_pnl"] <= ml:
            if st["position"] in ("CE", "PE"):
                place_upstox_order(st["position"], "SELL", qty)
                st["position"] = None
            st["realized_pnl"] = st["total_pnl"]
            st["unrealized_pnl"] = 0.0
            st["running"] = False
            st["stopped_for_day"] = True
            st["stop_reason"] = "MAX_LOSS_HIT_DAY_CLOSED"
            return

        ref = float(cfg["ref_line"])
        eval_price = latest_bar_close if latest_bar_close is not None else live_spot
        if eval_price is not None and latest_bar_id and latest_bar_id != st.get("last_evaluated_bar"):
            st["last_evaluated_bar"] = latest_bar_id
            if float(eval_price) > ref and int(st.get("active_side") or 0) != 1:
                st["pending_side"] = "CE"
            elif float(eval_price) < ref and int(st.get("active_side") or 0) != -1:
                st["pending_side"] = "PE"
    except Exception as e:
        add_log(f"Engine safe catch: {e}")


_, _init_mkt = is_market_open()
st["market_status"] = _init_mkt
st["active_session_date"] = effective_trading_session_date()
add_log(f"Algo terminal initialized - NIFTY Lot={LOT_SIZES['NIFTY']} | Market={_init_mkt}")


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
        r = _http_session.post(
            "https://api.upstox.com/v2/login/authorization/token",
            data={
                "code": code,
                "client_id": api_key,
                "client_secret": api_secret,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            },
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            timeout=6,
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
        _hist_cache.clear()
        v = validate_upstox_token(tok)
        sync_ref(cfg["index"])
        return jsonify({
            "ok": True,
            "access_token": tok,
            "token_status": v.get("status"),
            "user": v.get("user", ""),
            "broker_margin": st.get("broker_margin"),
            "ce_instrument_key": cfg["ce_instrument_key"],
            "pe_instrument_key": cfg["pe_instrument_key"],
        })
    except Exception as e:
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
    _hist_cache.clear()
    res = validate_upstox_token(tok)
    if res.get("valid"):
        sync_info = sync_ref(cfg["index"])
        res["ce_instrument_key"] = cfg["ce_instrument_key"]
        res["pe_instrument_key"] = cfg["pe_instrument_key"]
        res["lot_size"] = cfg["lot_size"]
        res["prev_close"] = cfg["prev_close"]
        res["ref_line"] = cfg["ref_line"]
        res["strike"] = st["fixed_strike"]
        res["broker_margin"] = st.get("broker_margin")
        res["expiry"] = sync_info.get("expiry", "")
    return jsonify(res)


@app.route("/api/sync-market", methods=["POST"])
def api_sync():
    b = request.get_json(force=True) or {}
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    if b.get("prev_close") and not cfg.get("manual_locked"):
        cfg["prev_close"] = round(float(b.get("prev_close")), 2)
    cfg["index"] = norm_idx(b.get("index") or cfg["index"])
    cfg["lot_size"] = get_lot_size(cfg["index"])
    st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
    return jsonify(sync_ref(cfg["index"]))


@app.route("/api/resolve-keys", methods=["POST"])
def api_resolve_keys():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    pc = float(b.get("prev_close") or st.get("index_ltp") or cfg["prev_close"])
    strike = get_strike(pc, idx)
    st["fixed_strike"] = strike
    if "upstox_access_token" in b and b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    try:
        sess_dt = datetime.strptime(st.get("active_session_date") or effective_trading_session_date(), "%Y-%m-%d").date()
        info = resolve_option_keys(idx, strike, ref_date=sess_dt, apply_to_cfg=True)
        if info.get("ok"):
            add_log(f"Nearest-Expiry Keys ({idx} Exp={info.get('expiry')} Lot={info.get('lot_size')} {strike} CE/PE): {cfg['ce_instrument_key']} | {cfg['pe_instrument_key']}")
        return jsonify(info)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "lot_size": get_lot_size(idx), "ce_instrument_key": cfg["ce_instrument_key"], "pe_instrument_key": cfg["pe_instrument_key"]})


@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    old_idx = norm_idx(cfg["index"])
    old_tf = int(cfg.get("timeframe_min") or 5)
    for k in [
        "mode", "index", "timeframe_min", "lots", "prev_close", "ref_line",
        "target_profit", "max_loss", "init_sl_pts", "trail_step_pts",
        "arm_time", "open_time", "close_time", "manual_locked",
        "upstox_api_key", "upstox_api_secret", "upstox_redirect_uri",
        "upstox_access_token", "ce_instrument_key", "pe_instrument_key",
    ]:
        if k in b:
            cfg[k] = b[k]
    cfg["manual_locked"] = bool(b.get("manual_locked", True))
    cfg["index"] = norm_idx(cfg["index"])
    cfg["timeframe_min"] = max(1, min(int(cfg.get("timeframe_min") or 5), 60))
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
    st["fixed_strike"] = get_strike(float(st.get("index_ltp") or cfg["prev_close"]), cfg["index"])

    if cfg.get("upstox_access_token"):
        validate_upstox_token(cfg["upstox_access_token"])
    if cfg["index"] != old_idx or cfg["timeframe_min"] != old_tf or not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key"):
        sync_ref(cfg["index"])
    else:
        refresh_current_day_chart(force=True)

    add_log(f"Saved Config -> {cfg['mode']} {cfg['index']} TF={cfg['timeframe_min']}m Lots={cfg['lots']}x{cfg['lot_size']} Ref={cfg['ref_line']:.2f}")
    return jsonify({
        "status": "ok",
        "config": cfg,
        "lot_size": cfg["lot_size"],
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "strike": st["fixed_strike"],
        "broker_margin": st.get("broker_margin"),
        "token_status": st["token_status"],
    })


@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    mkt_open, mkt_code = is_market_open()
    st["market_status"] = mkt_code
    qty = max(1, int(cfg.get("lots") or 1)) * get_lot_size(cfg.get("index"))
    if cmd == "start":
        if not mkt_open:
            st["running"] = False
            return jsonify({"status": "market_closed", "running": False, "state": st, "config": cfg})
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
        st["running"] = True
        step_engine_if_due()
    elif cmd == "stop":
        if st["position"] in ("CE", "PE"):
            place_upstox_order(st["position"], "SELL", qty)
            st["realized_pnl"] = st["total_pnl"]
            st["unrealized_pnl"] = 0.0
            st["position"] = None
            st["active_side"] = 0
            st["pending_side"] = None
        st["running"] = False
        st["stopped_for_day"] = True
        st["stop_reason"] = "MANUAL_EXIT_DAY_CLOSED"
        add_log("Manual Position Exit -> Day Closed")
    elif cmd == "reset":
        st["position"] = None
        st["active_side"] = 0
        st["pending_side"] = None
        st["last_evaluated_bar"] = ""
        st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = 0.0
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
    return jsonify({"status": "ok", "running": st["running"], "state": st, "config": cfg})


@app.route("/api/backtest-csv", methods=["POST"])
def api_bt_csv():
    global _csv_custom_candles
    b = request.get_json(force=True) or {}
    csv_text = str(b.get("csv_text") or "").strip()
    if not csv_text:
        _csv_custom_candles = []
        return jsonify({"ok": True, "count": 0, "message": "Cleared custom CSV"})
    parsed = []
    for row in csv.DictReader(io.StringIO(csv_text)):
        d_s = str(row.get("date") or "").strip()[:10]
        t_s = str(row.get("time") or "").strip()[:5]
        try:
            o_v = float(row.get("open") or row.get("close") or 0)
            c_v = float(row.get("close") or o_v)
            if d_s and t_s and c_v > 0:
                parsed.append({"date": d_s, "time": t_s, "open": round(o_v, 2), "close": round(c_v, 2)})
        except Exception:
            continue
    parsed.sort(key=lambda x: f"{x['date']} {x['time']}")
    _csv_custom_candles = parsed
    return jsonify({"ok": True, "count": len(parsed)})


@app.route("/api/backtest", methods=["POST"])
def api_bt():
    try:
        b = request.get_json(force=True) or {}
        if "index" in b and b.get("index"):
            cfg["index"] = norm_idx(b.get("index"))
        if "timeframe_min" in b and b.get("timeframe_min") is not None:
            cfg["timeframe_min"] = max(1, min(int(b.get("timeframe_min")), 60))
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

        tf_min = max(1, min(int(cfg.get("timeframe_min") or 5), 60))
        deduct_charges = bool(b.get("deduct_charges", b.get("include_charges", False)))
        idx = norm_idx(cfg["index"])
        exch_code = "BSE" if idx == "SENSEX" else "NSE"
        lots = max(1, int(cfg["lots"]))
        lot_sz = get_lot_size(idx)
        cfg["lot_size"] = lot_sz
        qty = lots * lot_sz
        days = max(1, min(int(b.get("days") or 20), 1825))
        tgt = round(abs(float(cfg.get("target_profit") or 0.0)), 2)
        ml = round(-abs(float(cfg.get("max_loss") or 0.0)), 2)
        init_sl_pts = round(abs(float(cfg.get("init_sl_pts") or 0.0)), 2)
        trail_step_pts = round(abs(float(cfg.get("trail_step_pts") or 0.0)), 2)
        use_1st = bool(b.get("use_day_first_candle_ref", True))
        base_pc = float(cfg.get("prev_close") or 25648.45)
        st["fixed_strike"] = get_strike(base_pc, idx)

        tok = (cfg.get("upstox_access_token") or "").strip()
        idx_key = UPSTOX_IDX_KEYS.get(idx, "")

        by_day_1m = {}
        daily_close_map = {}
        src = f"UPSTOX_{tf_min}M"
        errors = []

        if _csv_custom_candles:
            src = f"CSV_{tf_min}M"
            for c in _csv_custom_candles:
                by_day_1m.setdefault(c["date"], []).append(c)

        if not by_day_1m:
            if not tok or not idx_key:
                return jsonify({
                    "ok": False,
                    "error": "Upstox Access Token missing or CSV not imported. Verify Upstox token first.",
                    "index": idx, "lot_size": lot_sz, "qty": qty,
                    "target_profit": tgt, "max_loss": ml,
                    "init_sl_pts": init_sl_pts, "trail_step_pts": trail_step_pts,
                    "data_source": "NO_TOKEN_OR_CSV", "overall_pnl": 0.0,
                    "net_pnl": 0.0, "total_charges": 0.0, "deduct_charges": deduct_charges,
                    "estimated_avg_margin": 0.0, "sharpe_ratio": 0.0,
                    "expectancy": 0.0, "max_profit": 0.0, "max_loss_metric": 0.0,
                    "win_days": 0, "loss_days": 0, "total_days": 0,
                    "monthly": [], "daily": [],
                })
            try:
                u_c = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=days, token=tok)
                for c in u_c:
                    by_day_1m.setdefault(c["date"], []).append(c)
            except Exception as e:
                errors.append(f"Upstox 1m index: {e}")

            try:
                u_1d = fetch_upstox_historical(idx_key, unit="days", days=days + 15, token=tok)
                for dc in u_1d:
                    daily_close_map[dc["date"]] = round(float(dc["close"]), 2)
            except Exception as e:
                errors.append(f"Upstox 1d index: {e}")

        if not by_day_1m:
            err_msg = " ; ".join(errors) if errors else "Upstox returned 0 historical candles for this date/token."
            return jsonify({
                "ok": False,
                "error": err_msg,
                "index": idx, "lot_size": lot_sz, "qty": qty,
                "target_profit": tgt, "max_loss": ml,
                "init_sl_pts": init_sl_pts, "trail_step_pts": trail_step_pts,
                "data_source": "UPSTOX_EMPTY", "overall_pnl": 0.0,
                "net_pnl": 0.0, "total_charges": 0.0, "deduct_charges": deduct_charges,
                "estimated_avg_margin": 0.0, "sharpe_ratio": 0.0,
                "expectancy": 0.0, "max_profit": 0.0, "max_loss_metric": 0.0,
                "win_days": 0, "loss_days": 0, "total_days": 0,
                "monthly": [], "daily": [],
            })

        all_sorted_days = sorted(by_day_1m.keys())
        for d_key in all_sorted_days:
            if d_key not in daily_close_map and by_day_1m[d_key]:
                daily_close_map[d_key] = round(float(by_day_1m[d_key][-1]["close"]), 2)

        sel_days = all_sorted_days[-min(days, len(all_sorted_days)):]
        if tok:
            try:
                _load_instruments(idx)
            except Exception:
                pass

        day_strikes = []
        for ds in sel_days:
            prior_dates = [d for d in sorted(daily_close_map.keys()) if d < ds]
            day_prev_close = daily_close_map[prior_dates[-1]] if prior_dates else base_pc
            strike_val = get_strike(day_prev_close, idx)
            day_strikes.append((ds, day_prev_close, strike_val))

        unique_keys_to_fetch = {}
        day_key_meta = {}
        for ds, _, strike_val in day_strikes:
            if not tok:
                continue
            try:
                d_obj = datetime.strptime(ds, "%Y-%m-%d").date()
                k_info = resolve_option_keys(idx, strike_val, ref_date=d_obj, apply_to_cfg=False)
                ce_k_used = k_info.get("ce_instrument_key") or ""
                pe_k_used = k_info.get("pe_instrument_key") or ""
                exp_used = k_info.get("expiry") or ""
                day_key_meta[ds] = (ce_k_used, pe_k_used, exp_used)
                if ce_k_used:
                    unique_keys_to_fetch[ce_k_used] = True
                if pe_k_used:
                    unique_keys_to_fetch[pe_k_used] = True
            except Exception:
                day_key_meta[ds] = ("", "", "")

        opt_candles_map = {}
        if tok and unique_keys_to_fetch:
            opt_days_span = min(days, 60)
            with ThreadPoolExecutor(max_workers=min(8, len(unique_keys_to_fetch))) as pool:
                futs = {
                    pool.submit(fetch_upstox_historical, ok_key, "minutes", "1", opt_days_span, tok): ok_key
                    for ok_key in unique_keys_to_fetch.keys()
                }
                for fut in as_completed(futs):
                    ok_key = futs[fut]
                    try:
                        opt_candles_map[ok_key] = fut.result()
                    except Exception:
                        opt_candles_map[ok_key] = []

        daily, monthly_d, all_trades_flat = [], {}, []
        gross_overall, net_overall, total_charges_all, w_days, l_days = 0.0, 0.0, 0.0, 0, 0
        entry_notionals = []
        real_opt_days = 0

        def _record_trade(trade_list, strike_v, side_v, e_tm, e_px, x_tm, x_px, t_sl, raw_pnl_val, rsn):
            gross_p = round(float(raw_pnl_val), 2)
            chg_p = calc_upstox_fno_trade_charges(e_px, x_px, qty, exchange=exch_code)
            net_p = round(gross_p - chg_p, 2) if deduct_charges else gross_p
            entry_notionals.append(float(e_px) * qty)
            rec = {
                "strike": f"{strike_v}{side_v}",
                "entry_time": e_tm,
                "entry_price": round(float(e_px), 2),
                "exit_time": x_tm,
                "exit_price": round(float(x_px), 2),
                "trail_sl": round(float(t_sl), 2),
                "gross_pnl": gross_p,
                "charges": chg_p,
                "net_pnl": net_p,
                "pnl": net_p,
                "reason": rsn,
            }
            trade_list.append(rec)
            all_trades_flat.append(rec)
            return gross_p, chg_p, net_p

        for ds, day_prev_close, strike_val in day_strikes:
            raw_1m_d = by_day_1m[ds]
            cs = _resample_candles(raw_1m_d, tf_min)
            ce_k_used, pe_k_used, exp_used = day_key_meta.get(ds, ("", "", ""))
            ce_rows_d = _resample_candles([x for x in opt_candles_map.get(ce_k_used, []) if x["date"] == ds], tf_min)
            pe_rows_d = _resample_candles([x for x in opt_candles_map.get(pe_k_used, []) if x["date"] == ds], tf_min)
            ce_map_d = {f"{x['date']} {x['time']}": x for x in ce_rows_d}
            pe_map_d = {f"{x['date']} {x['time']}": x for x in pe_rows_d}
            opt_real_d = bool(ce_map_d and pe_map_d)
            if opt_real_d:
                real_opt_days += 1

            def _opt_price(side, dt_str, time_str, use_open=False):
                k = f"{dt_str} {time_str}"
                if opt_real_d:
                    row = ce_map_d.get(k) if side == "CE" else pe_map_d.get(k)
                    if row:
                        return round(float(row["open"] if use_open else row["close"]), 2)
                return None

            if use_1st and cs:
                ref_d, _ = _extract_first_candle_close(cs, cs[0]["close"])
                start_i = 1
            else:
                ref_d = round(float(cfg.get("ref_line") or cs[0]["close"]), 2)
                start_i = 0

            pos = None
            active_side = 0
            pending = None
            ent = 0.0
            peak_px = 0.0
            trail_sl = 0.0
            entry_time = ""
            gross_day = 0.0
            charges_day = 0.0
            net_day = 0.0
            trades = 0
            trade_list = []
            chart_sigs = []
            reason = "Intraday Exit Time" if opt_real_d else "No Real Option Candles"
            day_locked = False

            def _active_day_pnl():
                return net_day if deduct_charges else gross_day

            for i in range(start_i, len(cs)):
                if day_locked or not opt_real_d:
                    break
                c = cs[i]
                sp_c = c["close"]
                tm_s = c["time"]

                if pending is not None:
                    side = pending
                    pending = None
                    opt_o = _opt_price(side, ds, tm_s, use_open=True)
                    if opt_o is not None:
                        if pos is not None and pos != side:
                            raw_leg_pnl = (opt_o - ent) * qty
                            est_chg = calc_upstox_fno_trade_charges(ent, opt_o, qty, exchange=exch_code)
                            leg_eff = (raw_leg_pnl - est_chg) if deduct_charges else raw_leg_pnl
                            proj_pnl = _active_day_pnl() + leg_eff

                            if tgt > 0 and proj_pnl >= tgt:
                                capped_eff = round(tgt - _active_day_pnl(), 2)
                                exit_px = round(ent + (capped_eff / qty if qty else 0.0), 2)
                                gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, exit_px, trail_sl, (exit_px - ent) * qty, "Target Hit (Day Closed)")
                                gross_day = round(gross_day + gp, 2)
                                charges_day = round(charges_day + cp, 2)
                                net_day = round(net_day + np_v, 2)
                                pos = None
                                active_side = 0
                                reason = "Target Hit (Day Closed)"
                                day_locked = True
                                break
                            if ml < 0 and proj_pnl <= ml:
                                capped_eff = round(ml - _active_day_pnl(), 2)
                                exit_px = round(ent + (capped_eff / qty if qty else 0.0), 2)
                                gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, exit_px, trail_sl, (exit_px - ent) * qty, "MaxLoss Hit (Day Closed)")
                                gross_day = round(gross_day + gp, 2)
                                charges_day = round(charges_day + cp, 2)
                                net_day = round(net_day + np_v, 2)
                                pos = None
                                active_side = 0
                                reason = "MaxLoss Hit (Day Closed)"
                                day_locked = True
                                break

                            gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, opt_o, trail_sl, raw_leg_pnl, f"Exit {pos} -> Flip {side}")
                            gross_day = round(gross_day + gp, 2)
                            charges_day = round(charges_day + cp, 2)
                            net_day = round(net_day + np_v, 2)
                            pos = None

                        if not day_locked and pos != side:
                            pos = side
                            active_side = 1 if side == "CE" else -1
                            ent = opt_o
                            peak_px = opt_o
                            trail_sl = compute_trail_sl(ent, peak_px, 0.0, init_sl_pts, trail_step_pts)
                            entry_time = tm_s
                            trades += 1
                            chart_sigs.append({"time": tm_s, "side": side, "price": round(float(c.get("open", sp_c)), 2)})

                if day_locked:
                    break

                if pos is not None and (init_sl_pts > 0 or trail_step_pts > 0):
                    cur_opt_c = _opt_price(pos, ds, tm_s, use_open=False)
                    if cur_opt_c is not None:
                        if cur_opt_c > peak_px:
                            peak_px = cur_opt_c
                        trail_sl = compute_trail_sl(ent, peak_px, trail_sl, init_sl_pts, trail_step_pts)
                        if trail_sl > 0 and cur_opt_c <= trail_sl:
                            gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, trail_sl, trail_sl, (trail_sl - ent) * qty, "Trail SL")
                            gross_day = round(gross_day + gp, 2)
                            charges_day = round(charges_day + cp, 2)
                            net_day = round(net_day + np_v, 2)
                            pos = None
                            trail_sl = 0.0
                            peak_px = 0.0
                            reason = "Trail SL"
                            if tgt > 0 and _active_day_pnl() >= tgt:
                                day_locked = True
                                reason = "Target Hit (Day Closed)"
                                break
                            if ml < 0 and _active_day_pnl() <= ml:
                                day_locked = True
                                reason = "MaxLoss Hit (Day Closed)"
                                break

                if pos is not None and not day_locked and (tgt > 0 or ml < 0):
                    cur_opt_c = _opt_price(pos, ds, tm_s, use_open=False)
                    if cur_opt_c is not None:
                        raw_cur = (cur_opt_c - ent) * qty
                        chg_cur = calc_upstox_fno_trade_charges(ent, cur_opt_c, qty, exchange=exch_code)
                        eff_cur = (raw_cur - chg_cur) if deduct_charges else raw_cur
                        cur_pnl = _active_day_pnl() + eff_cur
                        if tgt > 0 and cur_pnl >= tgt:
                            capped_eff = round(tgt - _active_day_pnl(), 2)
                            exit_px = round(ent + (capped_eff / qty if qty else 0.0), 2)
                            gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, exit_px, trail_sl, (exit_px - ent) * qty, "Target Hit (Day Closed)")
                            gross_day = round(gross_day + gp, 2)
                            charges_day = round(charges_day + cp, 2)
                            net_day = round(net_day + np_v, 2)
                            pos = None
                            active_side = 0
                            day_locked = True
                            reason = "Target Hit (Day Closed)"
                            break
                        if ml < 0 and cur_pnl <= ml:
                            capped_eff = round(ml - _active_day_pnl(), 2)
                            exit_px = round(ent + (capped_eff / qty if qty else 0.0), 2)
                            gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, tm_s, exit_px, trail_sl, (exit_px - ent) * qty, "MaxLoss Hit (Day Closed)")
                            gross_day = round(gross_day + gp, 2)
                            charges_day = round(charges_day + cp, 2)
                            net_day = round(net_day + np_v, 2)
                            pos = None
                            active_side = 0
                            day_locked = True
                            reason = "MaxLoss Hit (Day Closed)"
                            break

                if sp_c > ref_d and active_side != 1:
                    pending = "CE"
                elif sp_c < ref_d and active_side != -1:
                    pending = "PE"

            if not chart_sigs and cs:
                chart_sigs = _compute_session_signals(cs, ref_d)

            if not day_locked and pos is not None and cs and opt_real_d:
                last_c = cs[-1]
                last_opt = _opt_price(pos, ds, last_c["time"], use_open=False)
                if last_opt is not None:
                    gp, cp, np_v = _record_trade(trade_list, strike_val, pos, entry_time, ent, last_c["time"], last_opt, trail_sl, (last_opt - ent) * qty, "Intraday Exit Time")
                    gross_day = round(gross_day + gp, 2)
                    charges_day = round(charges_day + cp, 2)
                    net_day = round(net_day + np_v, 2)

            dpnl_disp = round(net_day if deduct_charges else gross_day, 2)
            gross_overall = round(gross_overall + gross_day, 2)
            total_charges_all = round(total_charges_all + charges_day, 2)
            net_overall = round(gross_overall - total_charges_all, 2)
            overall_disp = round(net_overall if deduct_charges else gross_overall, 2)

            if dpnl_disp > 0:
                w_days += 1
            elif dpnl_disp < 0:
                l_days += 1

            daily.append({
                "date": ds,
                "expiry_used": exp_used,
                "prev_close_used": round(day_prev_close, 2),
                "strike_used": strike_val,
                "ce_key": ce_k_used,
                "pe_key": pe_k_used,
                "opt_feed": f"UPSTOX_{tf_min}M_OPT_REAL" if opt_real_d else "NO_UPSTOX_OPT",
                "ref_used": round(ref_d, 2),
                "gross_pnl": round(gross_day, 2),
                "charges": round(charges_day, 2),
                "net_pnl": round(gross_day - charges_day, 2),
                "pnl": dpnl_disp,
                "cum_pnl": overall_disp,
                "trades": trades,
                "trade_details": trade_list,
                "candles": cs,
                "signals": chart_sigs,
                "status": "PROFIT" if dpnl_disp > 0 else ("LOSS" if dpnl_disp < 0 else "FLAT"),
                "exit_reason": reason,
            })
            mk = ds[:7]
            m = monthly_d.setdefault(mk, {"month": mk, "pnl": 0.0, "gross_pnl": 0.0, "charges": 0.0, "win_days": 0, "loss_days": 0, "trades": 0})
            m["gross_pnl"] = round(m["gross_pnl"] + gross_day, 2)
            m["charges"] = round(m["charges"] + charges_day, 2)
            m["pnl"] = round(m["pnl"] + dpnl_disp, 2)
            m["trades"] += trades
            if dpnl_disp > 0:
                m["win_days"] += 1
            elif dpnl_disp < 0:
                m["loss_days"] += 1

        m_list, m_cum = [], 0.0
        for mk in sorted(monthly_d.keys()):
            m_cum = round(m_cum + monthly_d[mk]["pnl"], 2)
            monthly_d[mk]["cum_pnl"] = m_cum
            m_list.append(monthly_d[mk])

        if real_opt_days > 0:
            src = f"{src}+OPT_REAL({real_opt_days}/{len(sel_days)}d)"
        else:
            src = f"{src} (No Option Candles Returned by Upstox)"

        overall_disp = round(net_overall if deduct_charges else gross_overall, 2)
        metrics = calc_report_metrics(daily, all_trades_flat, overall_disp)
        est_avg_margin = round(sum(entry_notionals) / len(entry_notionals), 2) if entry_notionals else 0.0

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
            "deduct_charges": deduct_charges,
            "gross_pnl": gross_overall,
            "total_charges": total_charges_all,
            "net_pnl": net_overall,
            "overall_pnl": overall_disp,
            "estimated_avg_margin": est_avg_margin,
            "sharpe_ratio": metrics["sharpe_ratio"],
            "expectancy": metrics["expectancy"],
            "max_profit": metrics["max_profit"],
            "max_loss_metric": metrics["max_loss"],
            "max_day_profit": metrics["max_day_profit"],
            "max_day_loss": metrics["max_day_loss"],
            "max_trade_profit": metrics["max_trade_profit"],
            "max_trade_loss": metrics["max_trade_loss"],
            "total_trades": metrics["total_trades"],
            "data_source": src,
            "win_days": w_days,
            "loss_days": l_days,
            "total_days": len(daily),
            "monthly": m_list,
            "daily": daily,
        })
    except Exception as e:
        return jsonify({
            "ok": False, "error": str(e), "data_source": "ERROR",
            "overall_pnl": 0.0, "net_pnl": 0.0, "total_charges": 0.0,
            "estimated_avg_margin": 0.0, "sharpe_ratio": 0.0, "expectancy": 0.0,
            "max_profit": 0.0, "max_loss_metric": 0.0,
            "win_days": 0, "loss_days": 0, "total_days": 0,
            "monthly": [], "daily": [],
        }), 200


@app.route("/")
def home():
    try:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "index.html")
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                return make_response(f.read(), 200)
    except Exception:
        pass
    return make_response("<h3>Flip Algo Running</h3>", 200)
