from flask import Flask, request, jsonify, make_response
from datetime import datetime, timedelta
import csv, gzip, io, os, random, threading, time, requests

app = Flask(__name__)

LOT_SIZES = {"NIFTY": 75, "BANKNIFTY": 30, "SENSEX": 20}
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
    "mode": "PAPER", "index": "NIFTY", "lots": 1, "lot_size": 75,
    "prev_close": 25648.45, "ref_line": 25596.3,
    "target_profit": 500.0, "max_loss": -2000.0,
    "upstox_access_token": "", "ce_instrument_key": "", "pe_instrument_key": ""
}

st = {
    "running": False, "stopped_for_day": False, "stop_reason": "",
    "fixed_strike": 25650, "position": None, "entry_price": 0.0,
    "current_option_ltp": 0.0, "index_ltp": 25596.3,
    "realized_pnl": 0.0, "unrealized_pnl": 0.0, "total_pnl": 0.0,
    "data_source": "READY", "ce_symbol": "", "pe_symbol": "", "logs": []
}

_inst_cache = {}
_sync_lock = threading.Lock()

def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)

def add_log(m):
    st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {m}")
    st["logs"] = st["logs"][:80]

def norm_idx(idx):
    u = (idx or "NIFTY").upper().strip()
    return u if u in LOT_SIZES else "NIFTY"

def get_strike(pc, idx):
    idx = norm_idx(idx)
    step = STRIKE_STEPS[idx]
    return int(round(float(pc) / step) * step)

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

def resolve_option_keys(idx, strike, token=""):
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
        return {"ok": False, "error": f"No active CE/PE found for {idx} {int(strike_num)}"}

    nearest_exp = min(x[0] for x in candidates)
    ce_row = next((x[2] for x in candidates if x[0] == nearest_exp and x[1] == "CE"), None)
    pe_row = next((x[2] for x in candidates if x[0] == nearest_exp and x[1] == "PE"), None)

    ce_key = (ce_row.get("instrument_key") or "").strip() if ce_row else ""
    pe_key = (pe_row.get("instrument_key") or "").strip() if pe_row else ""
    ce_sym = (ce_row.get("tradingsymbol") or "").strip() if ce_row else ""
    pe_sym = (pe_row.get("tradingsymbol") or "").strip() if pe_row else ""

    if ce_key:
        cfg["ce_instrument_key"] = ce_key
    if pe_key:
        cfg["pe_instrument_key"] = pe_key
    st["ce_symbol"] = ce_sym
    st["pe_symbol"] = pe_sym

    return {
        "ok": bool(ce_key and pe_key),
        "expiry": nearest_exp.strftime("%Y-%m-%d"),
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
    from_d = (ist_now().date() - timedelta(days=max(7, days * 2 + 5))).strftime("%Y-%m-%d")
    enc_key = requests.utils.quote(inst_key, safe="")
    if unit == "days":
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{to_d}/{from_d}"
    else:
        url = f"https://api.upstox.com/v2/historical-candle/{enc_key}/{interval}minute/{to_d}/{from_d}"
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/json"}
    r = requests.get(url, headers=headers, timeout=6)
    r.raise_for_status()
    candles = (((r.json() or {}).get("data") or {}).get("candles")) or []
    return _parse_upstox_candles(candles)

def get_yahoo_candles(idx, interval="1m", rng="5d"):
    idx = norm_idx(idx)
    sym = YAHOO_SYMS[idx]
    u = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(sym)}"
    r = requests.get(u, params={"interval": interval, "range": rng}, headers={"User-Agent": "Mozilla/5.0"}, timeout=6)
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

def sync_ref(idx):
    idx = norm_idx(idx)
    cfg["lot_size"] = LOT_SIZES[idx]
    pc = None
    ref_v = None
    src = st.get("data_source") or "READY"

    with _sync_lock:
        try:
            idx_key = UPSTOX_IDX_KEYS.get(idx, "")
            if cfg.get("upstox_access_token") and idx_key:
                u_1d = fetch_upstox_historical(idx_key, unit="days", days=10)
                today_s = ist_now().strftime("%Y-%m-%d")
                past = [x for x in u_1d if x["date"] < today_s]
                if past:
                    pc = past[-1]["close"]
                u_1m = fetch_upstox_historical(idx_key, unit="minutes", interval="1", days=5)
                tm1 = [x for x in u_1m if x["date"] == today_s]
                if not tm1 and u_1m:
                    tm1 = [x for x in u_1m if x["date"] == u_1m[-1]["date"]]
                if tm1:
                    o915 = [x for x in tm1 if x["time"] == "09:15"]
                    ref_v = o915[0]["close"] if o915 else tm1[0]["close"]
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
                    pc = past[-1]["close"]
                m1 = get_yahoo_candles(idx, "1m", "5d")
                tm1 = [x for x in m1 if x["date"] == today_s]
                if not tm1 and m1:
                    tm1 = [x for x in m1 if x["date"] == m1[-1]["date"]]
                if ref_v is None and tm1:
                    o915 = [x for x in tm1 if x["time"] == "09:15"]
                    ref_v = o915[0]["close"] if o915 else tm1[0]["close"]
                if pc is not None or ref_v is not None:
                    src = "YAHOO_FEED"
                else:
                    src = "READY"
            except Exception as e:
                src = "READY"
                add_log(f"{idx} Sync note ({e})")

        if pc is not None:
            cfg["prev_close"] = float(pc)
            st["fixed_strike"] = get_strike(cfg["prev_close"], idx)
        else:
            st["fixed_strike"] = get_strike(cfg["prev_close"], idx)

        if ref_v is not None:
            cfg["ref_line"] = float(ref_v)
            st["index_ltp"] = float(ref_v)
        elif not st.get("index_ltp"):
            st["index_ltp"] = float(cfg["ref_line"])

        st["data_source"] = src

        key_info = {}
        try:
            key_info = resolve_option_keys(idx, st["fixed_strike"], cfg.get("upstox_access_token", ""))
            if key_info.get("ok"):
                add_log(f"{idx} {st['fixed_strike']} Keys ({key_info.get('expiry')}): CE={cfg['ce_instrument_key']} | PE={cfg['pe_instrument_key']}")
        except Exception as e:
            add_log(f"Key auto-pull note: {e}")

        add_log(f"{idx} Sync [{src}] -> PrevClose={cfg['prev_close']} | 1mRef={cfg['ref_line']} | Strike={st['fixed_strike']}")

    return {
        "prev_close": cfg["prev_close"],
        "ref_line": cfg["ref_line"],
        "strike": st["fixed_strike"],
        "source": st["data_source"],
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
        "expiry": key_info.get("expiry", ""),
    }

def loop_worker():
    ce_p = pe_p = 135.0
    pending_side = None
    t = 0
    while True:
        time.sleep(1)
        try:
            if not st["running"] or st["stopped_for_day"] or cfg["mode"] != "PAPER":
                continue
            mv = random.uniform(-8, 8)
            st["index_ltp"] = round(st["index_ltp"] + mv, 2)
            ce_p = max(5.0, round(ce_p + mv * 0.5, 2))
            pe_p = max(5.0, round(pe_p - mv * 0.5, 2))
            qty = max(1, int(cfg["lots"])) * LOT_SIZES[norm_idx(cfg["index"])]
            if st["position"] == "CE":
                st["current_option_ltp"] = ce_p
                st["unrealized_pnl"] = (ce_p - st["entry_price"]) * qty
            elif st["position"] == "PE":
                st["current_option_ltp"] = pe_p
                st["unrealized_pnl"] = (pe_p - st["entry_price"]) * qty
            st["total_pnl"] = st["realized_pnl"] + st["unrealized_pnl"]

            tgt = float(cfg["target_profit"])
            ml = float(cfg["max_loss"])
            if (tgt > 0 and st["total_pnl"] >= tgt) or (ml < 0 and st["total_pnl"] <= ml):
                if st["position"]:
                    st["realized_pnl"] += st["unrealized_pnl"]
                    st["unrealized_pnl"] = 0.0
                    st["position"] = None
                pending_side = None
                st["running"] = False
                st["stopped_for_day"] = True
                st["stop_reason"] = f"Day Closed: Rs.{st['total_pnl']:.2f}"
                add_log(f"{st['stop_reason']} - No more trades today")
                continue

            t += 1
            if t % 3 == 0:
                if pending_side:
                    side = pending_side
                    pending_side = None
                    opt_p = ce_p if side == "CE" else pe_p
                    if st["position"] and st["position"] != side:
                        st["realized_pnl"] += st["unrealized_pnl"]
                        st["unrealized_pnl"] = 0.0
                        add_log(f"EXIT {st['position']} @ {st['current_option_ltp']} -> Flip {side}")
                    st["position"], st["entry_price"], st["current_option_ltp"] = side, opt_p, opt_p
                    add_log(f"OPEN BUY {side} {st['fixed_strike']} @ {opt_p}")
                ref = float(cfg["ref_line"])
                if st["index_ltp"] > ref and st["position"] != "CE":
                    pending_side = "CE"
                elif st["index_ltp"] < ref and st["position"] != "PE":
                    pending_side = "PE"
        except Exception as e:
            add_log(f"Loop err: {e}")

add_log("Server initialized - ready to START")
threading.Thread(target=loop_worker, daemon=True).start()
threading.Thread(target=sync_ref, args=(cfg["index"],), daemon=True).start()

@app.route("/api/status")
def api_status():
    return jsonify({"config": cfg, "state": st})

@app.route("/api/sync-market", methods=["POST"])
def api_sync():
    b = request.get_json(force=True) or {}
    if b.get("upstox_access_token"):
        cfg["upstox_access_token"] = str(b.get("upstox_access_token")).strip()
    if b.get("prev_close"):
        cfg["prev_close"] = float(b.get("prev_close"))
    cfg["index"] = norm_idx(b.get("index") or cfg["index"])
    st["fixed_strike"] = get_strike(cfg["prev_close"], cfg["index"])
    threading.Thread(target=sync_ref, args=(cfg["index"],), daemon=True).start()
    return jsonify({
        "status": "syncing",
        "prev_close": cfg["prev_close"],
        "ref_line": cfg["ref_line"],
        "strike": st["fixed_strike"],
        "source": st["data_source"],
        "ce_instrument_key": cfg["ce_instrument_key"],
        "pe_instrument_key": cfg["pe_instrument_key"],
    })

@app.route("/api/resolve-keys", methods=["POST"])
def api_resolve_keys():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    pc = float(b.get("prev_close") or cfg["prev_close"])
    strike = get_strike(pc, idx)
    st["fixed_strike"] = strike
    tok = str(b.get("upstox_access_token") or cfg.get("upstox_access_token") or "").strip()
    if tok:
        cfg["upstox_access_token"] = tok
    try:
        info = resolve_option_keys(idx, strike, tok)
        if info.get("ok"):
            add_log(f"Auto Keys ({idx} {strike} CE/PE): {cfg['ce_instrument_key']} | {cfg['pe_instrument_key']}")
        return jsonify(info)
    except Exception as e:
        add_log(f"Key lookup error: {e}")
        return jsonify({"ok": False, "error": str(e), "ce_instrument_key": cfg["ce_instrument_key"], "pe_instrument_key": cfg["pe_instrument_key"]})

@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    old_idx = norm_idx(cfg["index"])
    old_strike = st["fixed_strike"]
    for k in ["mode", "index", "lots", "prev_close", "ref_line", "target_profit", "max_loss", "upstox_access_token", "ce_instrument_key", "pe_instrument_key"]:
        if k in b:
            cfg[k] = b[k]
    cfg["index"] = norm_idx(cfg["index"])
    cfg["lot_size"] = LOT_SIZES[cfg["index"]]
    st["fixed_strike"] = get_strike(float(cfg["prev_close"]), cfg["index"])
    if cfg["index"] != old_idx:
        threading.Thread(target=sync_ref, args=(cfg["index"],), daemon=True).start()
    elif (not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key") or st["fixed_strike"] != old_strike) and cfg.get("upstox_access_token"):
        threading.Thread(target=resolve_option_keys, args=(cfg["index"], st["fixed_strike"], cfg.get("upstox_access_token", "")), daemon=True).start()
    add_log(f"Saved {cfg['mode']} {cfg['index']} Strike {st['fixed_strike']} Ref {cfg['ref_line']} Tgt {cfg['target_profit']} SL {cfg['max_loss']}")
    return jsonify({"status": "ok", "ce_instrument_key": cfg["ce_instrument_key"], "pe_instrument_key": cfg["pe_instrument_key"], "strike": st["fixed_strike"]})

@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    if cmd == "start":
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
        st["running"] = True
        if not st.get("index_ltp"):
            st["index_ltp"] = float(cfg["ref_line"])
        if st.get("data_source") == "SYNCING":
            st["data_source"] = "READY"
        add_log(f"Started in {cfg['mode']} mode (Ref={cfg['ref_line']})")
    elif cmd == "stop":
        if st["position"]:
            st["realized_pnl"] += st["unrealized_pnl"]
            st["unrealized_pnl"] = 0.0
            st["position"] = None
        st["running"] = False
        add_log("Stopped")
    elif cmd == "reset":
        st["position"] = None
        st["realized_pnl"] = st["unrealized_pnl"] = st["total_pnl"] = 0.0
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
        add_log("Reset")
    return jsonify({"status": "ok", "running": st["running"]})

@app.route("/api/backtest", methods=["POST"])
def api_bt():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    lots = max(1, int(b.get("lots") or cfg["lots"]))
    qty = lots * LOT_SIZES[idx]
    days = max(1, min(int(b.get("days") or 5), 60))
    tgt = float(b.get("target_profit") if b.get("target_profit") is not None else cfg["target_profit"])
    ml = float(b.get("max_loss") if b.get("max_loss") is not None else cfg["max_loss"])
    use_1st = bool(b.get("use_day_first_candle_ref", True))
    strike_val = get_strike(float(b.get("prev_close") or cfg["prev_close"]), idx)

    if (not cfg.get("ce_instrument_key") or not cfg.get("pe_instrument_key")) and cfg.get("upstox_access_token"):
        try:
            resolve_option_keys(idx, strike_val, cfg.get("upstox_access_token", ""))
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
        except Exception:
            opt_live_used = False

    by_day = {}
    src = "UPSTOX_1M_OPT" if opt_live_used else "YAHOO_1M"
    try:
        if cfg.get("upstox_access_token") and UPSTOX_IDX_KEYS.get(idx):
            u_c = fetch_upstox_historical(UPSTOX_IDX_KEYS[idx], unit="minutes", interval="1", days=5)
            if u_c:
                src = "UPSTOX_1M_OPT" if opt_live_used else "UPSTOX_1M"
                for c in u_c:
                    by_day.setdefault(c["date"], []).append(c)
    except Exception:
        pass

    if not by_day:
        try:
            src = "YAHOO_1M_OPT" if opt_live_used else "YAHOO_1M"
            for c in get_yahoo_candles(idx, "1m", "5d"):
                by_day.setdefault(c["date"], []).append(c)
        except Exception:
            by_day = {}

    if not by_day:
        try:
            src = "YAHOO_5M"
            for c in get_yahoo_candles(idx, "5m", "60d"):
                by_day.setdefault(c["date"], []).append(c)
        except Exception:
            by_day = {}

    if not by_day:
        src = "SYNTHETIC_FALLBACK"
        dt = ist_now().date()
        while len(by_day) < days:
            if dt.weekday() < 5:
                ds = dt.strftime("%Y-%m-%d")
                sp = float(b.get("ref_line") or cfg["ref_line"])
                by_day[ds] = [{"date": ds, "time": f"09:{15+i:02d}", "open": sp, "close": round(sp + random.uniform(-15, 15), 2)} for i in range(25)]
            dt = dt.fromordinal(dt.toordinal() - 1)

    sel_days = sorted(by_day.keys())[-days:]
    daily, monthly_d, overall, w_days, l_days = [], {}, 0.0, 0, 0

    def _opt_price(side, dt_str, time_str, sp_val, ref_val, use_open=False):
        k = f"{dt_str} {time_str}"
        if opt_live_used:
            row = ce_map.get(k) if side == "CE" else pe_map.get(k)
            if row:
                return float(row["open"] if use_open else row["close"])
        return round(max(5.0, 135.0 + ((sp_val - ref_val) * 0.5 if side == "CE" else -(sp_val - ref_val) * 0.5)), 2)

    for ds in sel_days:
        cs = by_day[ds]
        if use_1st and cs:
            c915 = [x for x in cs if x["time"] == "09:15"]
            ref_d = c915[0]["close"] if c915 else cs[0]["close"]
            start_i = (cs.index(c915[0]) + 1) if c915 else 1
        else:
            ref_d = float(b.get("ref_line") or cfg["ref_line"])
            start_i = 0

        pos = None
        pending = None
        ent = 0.0
        entry_time = ""
        pnl_pts = 0.0
        trades = 0
        trade_list = []
        reason = "Close"
        day_done = False

        for i in range(start_i, len(cs)):
            c = cs[i]
            sp_o = c["open"]
            sp_c = c["close"]
            tm_s = c["time"]

            if pending is not None:
                side = pending
                pending = None
                opt_o = _opt_price(side, ds, tm_s, sp_o, ref_d, use_open=True)
                if pos is not None and pos != side:
                    t_pnl = round((opt_o - ent) * qty, 2)
                    pnl_pts += (opt_o - ent)
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": round(opt_o, 2),
                        "pnl": t_pnl,
                        "reason": f"Flip to {side}"
                    })
                    pos = None
                if pos != side:
                    pos, ent, entry_time, trades = side, opt_o, tm_s, trades + 1

            ce_c = _opt_price("CE", ds, tm_s, sp_c, ref_d, use_open=False)
            pe_c = _opt_price("PE", ds, tm_s, sp_c, ref_d, use_open=False)
            cur_opt_c = ce_c if pos == "CE" else (pe_c if pos == "PE" else 0.0)
            open_pts = (cur_opt_c - ent) if pos is not None else 0.0
            cur_pnl = (pnl_pts + open_pts) * qty

            if (tgt > 0 and cur_pnl >= tgt) or (ml < 0 and cur_pnl <= ml):
                if pos is not None:
                    t_pnl = round(open_pts * qty, 2)
                    pnl_pts += open_pts
                    r_tag = "Target Hit" if (tgt > 0 and cur_pnl >= tgt) else "MaxLoss Hit"
                    trade_list.append({
                        "strike": f"{strike_val}{pos}",
                        "entry_time": entry_time,
                        "entry_price": round(ent, 2),
                        "exit_time": tm_s,
                        "exit_price": round(cur_opt_c, 2),
                        "pnl": t_pnl,
                        "reason": r_tag
                    })
                    pos = None
                pending = None
                reason = "Target" if (tgt > 0 and cur_pnl >= tgt) else "MaxLoss"
                day_done = True
                break

            if sp_c > ref_d and pos != "CE":
                pending = "CE"
            elif sp_c < ref_d and pos != "PE":
                pending = "PE"

        if not day_done and pos is not None and cs:
            last_c = cs[-1]
            last_opt = _opt_price(pos, ds, last_c["time"], last_c["close"], ref_d, use_open=False)
            t_pnl = round((last_opt - ent) * qty, 2)
            pnl_pts += (last_opt - ent)
            trade_list.append({
                "strike": f"{strike_val}{pos}",
                "entry_time": entry_time,
                "entry_price": round(ent, 2),
                "exit_time": last_c["time"],
                "exit_price": round(last_opt, 2),
                "pnl": t_pnl,
                "reason": "Day End"
            })

        dpnl = round(pnl_pts * qty, 2)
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
            "exit_reason": reason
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
        "index": idx,
        "data_source": src,
        "overall_pnl": overall,
        "win_days": w_days,
        "loss_days": l_days,
        "total_days": len(daily),
        "monthly": m_list,
        "daily": daily
    })

@app.route("/")
def home():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "index.html")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            return make_response(f.read(), 200)
    return make_response("<h3>Flip Algo Running</h3>", 200)
