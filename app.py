from flask import Flask, request, jsonify, make_response
from datetime import datetime, timedelta
import os, random, threading, time, requests

app = Flask(__name__)

LOT_SIZES = {"NIFTY": 75, "BANKNIFTY": 30, "SENSEX": 20}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100}
YAHOO_SYMS = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "SENSEX": "^BSESN"}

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
    "data_source": "INIT", "logs": []
}

def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)

def add_log(m):
    st["logs"].insert(0, f"[{ist_now().strftime('%H:%M:%S')}] {m}")
    st["logs"] = st["logs"][:60]

def norm_idx(idx):
    u = (idx or "NIFTY").upper().strip()
    return u if u in LOT_SIZES else "NIFTY"

def get_strike(pc, idx):
    idx = norm_idx(idx)
    step = STRIKE_STEPS[idx]
    return int(round(float(pc) / step) * step)

def get_candles(idx, interval="1m", rng="5d"):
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

def sync_ref(idx):
    idx = norm_idx(idx)
    cfg["lot_size"] = LOT_SIZES[idx]
    try:
        d1 = get_candles(idx, "1d", "10d")
        today_s = ist_now().strftime("%Y-%m-%d")
        past = [x for x in d1 if x["date"] < today_s]
        pc = past[-1]["close"] if past else (d1[-1]["close"] if d1 else None)
        m1 = get_candles(idx, "1m", "5d")
        tm1 = [x for x in m1 if x["date"] == today_s]
        if not tm1 and m1:
            tm1 = [x for x in m1 if x["date"] == m1[-1]["date"]]
        ref_v = None
        if tm1:
            o915 = [x for x in tm1 if x["time"] == "09:15"]
            ref_v = o915[0]["close"] if o915 else tm1[0]["close"]
        if pc is not None:
            cfg["prev_close"] = float(pc)
            st["fixed_strike"] = get_strike(cfg["prev_close"], idx)
        if ref_v is not None:
            cfg["ref_line"] = float(ref_v)
            st["index_ltp"] = float(ref_v)
        st["data_source"] = "MARKET_FEED"
        add_log(f"{idx} Sync -> PrevClose={cfg['prev_close']} | 1mRef={cfg['ref_line']} | Strike={st['fixed_strike']}")
    except Exception as e:
        st["data_source"] = "FALLBACK"
        st["fixed_strike"] = get_strike(cfg["prev_close"], idx)
        add_log(f"{idx} Sync fallback ({e})")
    return {"prev_close": cfg["prev_close"], "ref_line": cfg["ref_line"], "strike": st["fixed_strike"], "source": st["data_source"]}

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
            if t % 5 == 0:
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

sync_ref(cfg["index"])
threading.Thread(target=loop_worker, daemon=True).start()

@app.route("/api/status")
def api_status():
    return jsonify({"config": cfg, "state": st})

@app.route("/api/sync-market", methods=["POST"])
def api_sync():
    b = request.get_json(force=True) or {}
    cfg["index"] = norm_idx(b.get("index") or cfg["index"])
    return jsonify(sync_ref(cfg["index"]))

@app.route("/api/config", methods=["POST"])
def api_cfg():
    b = request.get_json(force=True) or {}
    old_idx = norm_idx(cfg["index"])
    for k in ["mode", "index", "lots", "prev_close", "ref_line", "target_profit", "max_loss", "upstox_access_token", "ce_instrument_key", "pe_instrument_key"]:
        if k in b:
            cfg[k] = b[k]
    cfg["index"] = norm_idx(cfg["index"])
    cfg["lot_size"] = LOT_SIZES[cfg["index"]]
    st["fixed_strike"] = get_strike(float(cfg["prev_close"]), cfg["index"])
    if cfg["index"] != old_idx:
        sync_ref(cfg["index"])
    add_log(f"Saved {cfg['mode']} {cfg['index']} Strike {st['fixed_strike']} Ref {cfg['ref_line']} Tgt {cfg['target_profit']} SL {cfg['max_loss']}")
    return jsonify({"status": "ok"})

@app.route("/api/control/<cmd>", methods=["POST"])
def api_ctrl(cmd):
    if cmd == "start":
        st["stopped_for_day"] = False
        st["stop_reason"] = ""
        st["running"] = True
        add_log("Started")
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
    return jsonify({"status": "ok"})

@app.route("/api/backtest", methods=["POST"])
def api_bt():
    b = request.get_json(force=True) or {}
    idx = norm_idx(b.get("index") or cfg["index"])
    lots = max(1, int(b.get("lots") or cfg["lots"]))
    qty = lots * LOT_SIZES[idx]
    days = max(1, min(int(b.get("days") or 30), 60))
    tgt = float(b.get("target_profit") if b.get("target_profit") is not None else cfg["target_profit"])
    ml = float(b.get("max_loss") if b.get("max_loss") is not None else cfg["max_loss"])
    use_1st = bool(b.get("use_day_first_candle_ref", True))

    by_day = {}
    src = "HISTORICAL_1M"
    try:
        for c in get_candles(idx, "1m", "5d"):
            by_day.setdefault(c["date"], []).append(c)
    except Exception:
        by_day = {}
    if not by_day:
        try:
            src = "HISTORICAL_5M"
            for c in get_candles(idx, "5m", "60d"):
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
        ent = pnl_pts = 0.0
        trades = 0
        reason = "Close"
        day_done = False

        for i in range(start_i, len(cs)):
            c = cs[i]
            sp_o = c["open"]
            sp_c = c["close"]

            if pending is not None:
                side = pending
                pending = None
                opt_o = max(5.0, 135.0 + ((sp_o - ref_d) * 0.5 if side == "CE" else -(sp_o - ref_d) * 0.5))
                if pos is not None and pos != side:
                    pnl_pts += (opt_o - ent)
                    pos = None
                if pos != side:
                    pos, ent, trades = side, opt_o, trades + 1

            ce_c = max(5.0, 135.0 + (sp_c - ref_d) * 0.5)
            pe_c = max(5.0, 135.0 - (sp_c - ref_d) * 0.5)
            open_pts = ((ce_c - ent) if pos == "CE" else ((pe_c - ent) if pos == "PE" else 0.0))
            cur_pnl = (pnl_pts + open_pts) * qty

            # Strict daily target / max loss lock: exit all and stop further entries for the day
            if (tgt > 0 and cur_pnl >= tgt) or (ml < 0 and cur_pnl <= ml):
                pnl_pts += open_pts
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
            last_c = cs[-1]["close"]
            last_opt = max(5.0, 135.0 + ((last_c - ref_d) * 0.5 if pos == "CE" else -(last_c - ref_d) * 0.5))
            pnl_pts += (last_opt - ent)

        dpnl = round(pnl_pts * qty, 2)
        overall = round(overall + dpnl, 2)
        if dpnl > 0:
            w_days += 1
        elif dpnl < 0:
            l_days += 1
        daily.append({"date": ds, "ref_used": round(ref_d, 2), "pnl": dpnl, "cum_pnl": overall, "trades": trades, "status": "PROFIT" if dpnl > 0 else ("LOSS" if dpnl < 0 else "FLAT"), "exit_reason": reason})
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

    return jsonify({"index": idx, "data_source": src, "overall_pnl": overall, "win_days": w_days, "loss_days": l_days, "total_days": len(daily), "monthly": m_list, "daily": daily})

@app.route("/")
def home():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "index.html")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            return make_response(f.read(), 200)
    return make_response("<h3>Flip Algo Running</h3>", 200)
    
