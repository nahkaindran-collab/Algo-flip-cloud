from flask import Flask, request, jsonify, render_template, make_response
from pydantic import BaseModel
from datetime import datetime, timedelta
import os
import random
import threading
import time
import requests

app = Flask(__name__)

config = {
    "mode": "PAPER",
    "index": "NIFTY",
    "timeframe_min": 1,
    "lots": 1,
    "lot_size": 75,
    "prev_close": 24120.0,
    "ref_line": 24135.0,
    "auto_ref_from_first_candle": True,
    "target_profit": 4000.0,
    "max_loss": -2000.0,
    "point_sl": 0.0,
    "point_target": 0.0,
    "schedule_start": "09:15",
    "schedule_stop": "15:25",
    "upstox_access_token": "",
    "ce_instrument_key": "",
    "pe_instrument_key": ""
}

state = {
    "running": False,
    "stopped_for_day": False,
    "stop_reason": "",
    "fixed_strike": 24100,
    "position": None,
    "entry_price": 0.0,
    "current_option_ltp": 0.0,
    "index_ltp": 24135.0,
    "realized_pnl": 0.0,
    "unrealized_pnl": 0.0,
    "total_pnl": 0.0,
    "first_candle_done": False,
    "data_source": "INIT",
    "today_1m_ref": None,
    "logs": []
}

stop_event = threading.Event()
state_lock = threading.Lock()


def log_msg(msg: str):
    ts = datetime.now().strftime("%H:%M:%S")
    with state_lock:
        state["logs"].insert(0, f"[{ts}] {msg}")
        state["logs"] = state["logs"][:80]


def calc_strike(prev_close: float, idx: str) -> int:
    step = 50 if idx == "NIFTY" else 100
    return int(round(prev_close / step) * step)


def _yahoo_symbol(idx: str) -> str:
    return "^NSEI" if idx == "NIFTY" else "^NSEBANK"


def fetch_yahoo_candles(idx: str, interval: str = "1m", range_str: str = "1mo"):
    """Fetch candles from Yahoo Finance chart API. Returns list of dicts: {dt, close, high, low}."""
    sym = _yahoo_symbol(idx)
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(sym)}"
    params = {"interval": interval, "range": range_str}
    headers = {"User-Agent": "Mozilla/5.0"}
    r = requests.get(url, params=params, headers=headers, timeout=8)
    r.raise_for_status()
    data = r.json()
    res = (data.get("chart") or {}).get("result") or []
    if not res:
        return []
    item = res[0]
    ts_list = item.get("timestamp") or []
    quote = ((item.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quote.get("close") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []

    candles = []
    for i, ts in enumerate(ts_list):
        c = closes[i] if i < len(closes) else None
        if c is None:
            continue
        dt_ist = datetime.utcfromtimestamp(ts) + timedelta(hours=5, minutes=30)
        h = highs[i] if i < len(highs) and highs[i] is not None else c
        l = lows[i] if i < len(lows) and lows[i] is not None else c
        candles.append({
            "dt": dt_ist,
            "date": dt_ist.strftime("%Y-%m-%d"),
            "month": dt_ist.strftime("%Y-%m"),
            "time": dt_ist.strftime("%H:%M"),
            "close": round(float(c), 2),
            "high": round(float(h), 2),
            "low": round(float(l), 2),
        })
    return candles


def sync_market_reference(idx: str):
    """Pull previous trading day close & today's 1st 1m candle close as reference line."""
    try:
        daily_1d = fetch_yahoo_candles(idx, interval="1d", range_str="10d")
        prev_close_val = None
        if len(daily_1d) >= 2:
            # Exclude today if already present, get previous trading day close
            today_str = (datetime.utcnow() + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
            past_days = [row for row in daily_1d if row["date"] < today_str]
            if past_days:
                prev_close_val = past_days[-1]["close"]
            else:
                prev_close_val = daily_1d[-2]["close"]
        elif len(daily_1d) == 1:
            prev_close_val = daily_1d[0]["close"]

        intraday_1m = fetch_yahoo_candles(idx, interval="1m", range_str="5d")
        today_str = (datetime.utcnow() + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
        today_1m = [c for c in intraday_1m if c["date"] == today_str]
        # Prefer 09:15 or first available 1m candle of the latest available day
        ref_1m_val = None
        ref_date_used = today_str
        if today_1m:
            m_0915 = [c for c in today_1m if c["time"] == "09:15"]
            ref_1m_val = (m_0915[0] if m_0915 else today_1m[0])["close"]
        elif intraday_1m:
            latest_d = intraday_1m[-1]["date"]
            ref_date_used = latest_d
            d_candles = [c for c in intraday_1m if c["date"] == latest_d]
            m_0915 = [c for c in d_candles if c["time"] == "09:15"]
            ref_1m_val = (m_0915[0] if m_0915 else d_candles[0])["close"]

        updated = []
        if prev_close_val is not None:
            config["prev_close"] = float(prev_close_val)
            state["fixed_strike"] = calc_strike(config["prev_close"], idx)
            updated.append(f"PrevClose={config['prev_close']} (Strike={state['fixed_strike']})")

        if ref_1m_val is not None:
            config["ref_line"] = float(ref_1m_val)
            state["today_1m_ref"] = float(ref_1m_val)
            state["index_ltp"] = float(ref_1m_val)
            updated.append(f"1m Ref({ref_date_used})={config['ref_line']}")

        if updated:
            state["data_source"] = "MARKET_FEED"
            log_msg(f"{idx} Auto-Sync -> " + " | ".join(updated))
            return {"status": "ok", "source": "MARKET_FEED", "prev_close": config["prev_close"], "ref_line": config["ref_line"], "strike": state["fixed_strike"]}

        raise ValueError("Empty market candle response")
    except Exception as e:
        state["data_source"] = "FALLBACK"
        state["fixed_strike"] = calc_strike(config["prev_close"], idx)
        log_msg(f"{idx} Auto-Sync fallback ({e}) -> Using PrevClose={config['prev_close']}, Ref={config['ref_line']}")
        return {"status": "fallback", "source": "FALLBACK", "prev_close": config["prev_close"], "ref_line": config["ref_line"], "strike": state["fixed_strike"]}


class ConfigIn(BaseModel):
    mode: str = "PAPER"
    index: str = "NIFTY"
    timeframe_min: int = 1
    lots: int = 1
    prev_close: float = 24120.0
    ref_line: float = 24135.0
    auto_ref_from_first_candle: bool = True
    target_profit: float = 4000.0
    max_loss: float = -2000.0
    point_sl: float = 0.0
    point_target: float = 0.0
    schedule_start: str = "09:15"
    schedule_stop: str = "15:25"
    upstox_access_token: str = ""
    ce_instrument_key: str = ""
    pe_instrument_key: str = ""


class BacktestIn(BaseModel):
    index: str = "NIFTY"
    lots: int = 1
    ref_line: float = 24135.0
    target_profit: float = 4000.0
    max_loss: float = -2000.0
    days: int = 30
    use_day_first_candle_ref: bool = True


def place_upstox_order(inst_key: str, qty: int, side: str):
    if config["mode"] == "PAPER" or not config["upstox_access_token"] or not inst_key:
        return True
    url = "https://api.upstox.com/v2/order/place"
    headers = {
        "Authorization": f"Bearer {config['upstox_access_token']}",
        "Content-Type": "application/json",
        "Accept": "application/json"
    }
    payload = {
        "quantity": qty,
        "product": "I",
        "validity": "DAY",
        "price": 0,
        "tag": "FLIP_ALGO",
        "instrument_token": inst_key,
        "order_type": "MARKET",
        "transaction_type": side,
        "disclosed_quantity": 0,
        "trigger_price": 0,
        "is_after_market": False
    }
    try:
        r = requests.post(url, json=payload, headers=headers, timeout=5)
        log_msg(f"Upstox {side} ({inst_key}) -> HTTP {r.status_code}")
        return r.status_code == 200
    except Exception as e:
        log_msg(f"Upstox Error: {e}")
        return False


def exit_pos(reason: str):
    if not state["position"]:
        return
    side = state["position"]
    qty = config["lots"] * config["lot_size"]
    inst = config["ce_instrument_key"] if side == "CE" else config["pe_instrument_key"]
    place_upstox_order(inst, qty, "SELL")
    pnl = (state["current_option_ltp"] - state["entry_price"]) * qty
    state["realized_pnl"] += pnl
    state["unrealized_pnl"] = 0.0
    log_msg(f"EXIT {side} @ {state['current_option_ltp']:.2f} | P&L: Rs.{pnl:.2f} ({reason})")
    state["position"] = None
    state["entry_price"] = 0.0


def enter_pos(side: str, opt_ltp: float):
    qty = config["lots"] * config["lot_size"]
    inst = config["ce_instrument_key"] if side == "CE" else config["pe_instrument_key"]
    place_upstox_order(inst, qty, "BUY")
    state["position"] = side
    state["entry_price"] = opt_ltp
    state["current_option_ltp"] = opt_ltp
    log_msg(f"BUY {side} (Strike {state['fixed_strike']}) @ {opt_ltp:.2f}")


def process_candle(close_val: float, ce_ltp: float, pe_ltp: float):
    if not state["running"] or state["stopped_for_day"]:
        return
    if config["auto_ref_from_first_candle"] and not state["first_candle_done"]:
        config["ref_line"] = round(close_val, 2)
        state["first_candle_done"] = True
        log_msg(f"1st Candle Close set as Reference Line: {config['ref_line']:.2f}")
        return
    ref = config["ref_line"]
    if close_val > ref:
        if state["position"] == "PE":
            exit_pos("Flip to CE")
        if state["position"] != "CE":
            enter_pos("CE", ce_ltp)
    elif close_val < ref:
        if state["position"] == "CE":
            exit_pos("Flip to PE")
        if state["position"] != "PE":
            enter_pos("PE", pe_ltp)


def evaluate_targets():
    if not state["running"] or state["stopped_for_day"]:
        return
    qty = config["lots"] * config["lot_size"]
    if state["position"]:
        pts = state["current_option_ltp"] - state["entry_price"]
        state["unrealized_pnl"] = pts * qty
        if config["point_sl"] > 0 and pts <= -config["point_sl"]:
            exit_pos(f"Point SL -{config['point_sl']}")
        elif config["point_target"] > 0 and pts >= config["point_target"]:
            exit_pos(f"Point Target +{config['point_target']}")
    else:
        state["unrealized_pnl"] = 0.0

    state["total_pnl"] = state["realized_pnl"] + state["unrealized_pnl"]
    if state["total_pnl"] >= config["target_profit"]:
        exit_pos("Overall Profit Target Hit")
        state["running"] = False
        state["stopped_for_day"] = True
        state["stop_reason"] = f"Target Reached: Rs.{state['total_pnl']:.2f}"
        log_msg(f"STOPPED FOR DAY: {state['stop_reason']}")
    elif state["total_pnl"] <= config["max_loss"]:
        exit_pos("Overall Max Loss Hit")
        state["running"] = False
        state["stopped_for_day"] = True
        state["stop_reason"] = f"Max Loss Hit: Rs.{state['total_pnl']:.2f}"
        log_msg(f"STOPPED FOR DAY: {state['stop_reason']}")


def worker_loop():
    ce_p, pe_p = 140.0, 140.0
    tick = 0
    while not stop_event.is_set():
        time.sleep(1)
        try:
            now_ist = datetime.utcnow() + timedelta(hours=5, minutes=30)
            now_hm = now_ist.strftime("%H:%M")
            if now_hm == config["schedule_start"] and not state["running"] and not state["stopped_for_day"]:
                state["running"] = True
                log_msg("Scheduled Start Triggered")
            if now_hm == config["schedule_stop"] and state["running"]:
                exit_pos("Scheduled Stop")
                state["running"] = False
                state["stopped_for_day"] = True
                log_msg("Scheduled Stop Triggered")

            if not state["running"] or state["stopped_for_day"]:
                continue

            if config["mode"] == "PAPER":
                delta = random.uniform(-10, 10)
                state["index_ltp"] = round(state["index_ltp"] + delta, 2)
                ce_p = max(5.0, round(ce_p + delta * 0.5, 2))
                pe_p = max(5.0, round(pe_p - delta * 0.5, 2))
                if state["position"] == "CE":
                    state["current_option_ltp"] = ce_p
                elif state["position"] == "PE":
                    state["current_option_ltp"] = pe_p
                evaluate_targets()
                tick += 1
                if tick % 5 == 0:
                    process_candle(state["index_ltp"], ce_p, pe_p)
        except Exception as e:
            log_msg(f"Worker warning: {e}")


sync_market_reference(config["index"])
_worker_thread = threading.Thread(target=worker_loop, daemon=True)
_worker_thread.start()


@app.route("/api/status")
def api_status():
    return jsonify({"config": config, "state": state})


@app.route("/api/sync-market", methods=["POST"])
def api_sync_market():
    body = request.get_json(force=True) or {}
    idx = body.get("index") or config["index"]
    config["index"] = idx
    config["lot_size"] = 75 if idx == "NIFTY" else 30
    res = sync_market_reference(idx)
    return jsonify(res)


@app.route("/api/config", methods=["POST"])
def api_config():
    payload = ConfigIn(**(request.get_json(force=True) or {}))
    prev_idx = config["index"]
    config.update(payload.model_dump())
    config["lot_size"] = 75 if config["index"] == "NIFTY" else 30
    state["fixed_strike"] = calc_strike(config["prev_close"], config["index"])
    if config["index"] != prev_idx:
        sync_market_reference(config["index"])
    else:
        state["index_ltp"] = config["ref_line"]
    log_msg(f"Saved: {config['mode']} | {config['index']} {state['fixed_strike']} | Ref={config['ref_line']} | Target Rs.{config['target_profit']}")
    return jsonify({"status": "ok", "strike": state["fixed_strike"], "ref_line": config["ref_line"], "prev_close": config["prev_close"]})


@app.route("/api/control/<cmd>", methods=["POST"])
def api_control(cmd):
    if cmd == "start":
        state["stopped_for_day"] = False
        state["stop_reason"] = ""
        state["first_candle_done"] = False
        state["running"] = True
        log_msg(f"Started in {config['mode']} mode")
    elif cmd == "stop":
        exit_pos("Manual Stop")
        state["running"] = False
        log_msg("Stopped manually")
    elif cmd == "reset":
        exit_pos("Reset")
        state["realized_pnl"] = 0.0
        state["unrealized_pnl"] = 0.0
        state["total_pnl"] = 0.0
        state["stopped_for_day"] = False
        state["first_candle_done"] = False
        state["stop_reason"] = ""
        log_msg("Session reset")
    return jsonify({"status": "ok"})


def _simulate_day_candles(day_candles, fallback_ref, qty, target_profit, max_loss, use_first_candle_ref=True):
    """Run Reference Line CE/PE Flip strategy on a single day's historical candles."""
    if not day_candles:
        return {"pnl": 0.0, "trades": 0, "exit_reason": "No Data", "ref_used": fallback_ref, "source": "NONE"}

    if use_first_candle_ref:
        c0915 = [c for c in day_candles if c["time"] == "09:15"]
        day_ref = (c0915[0] if c0915 else day_candles[0])["close"]
    else:
        day_ref = fallback_ref

    # Option premium approximation from spot move relative to day_ref
    base_ce = 135.0
    base_pe = 135.0
    pos = None
    entry_opt = 0.0
    cur_opt = 0.0
    realized_pts = 0.0
    trades = 0
    exit_reason = "Market Close"

    for c in day_candles:
        spot_c = c["close"]
        # Delta-like option price approximation
        ce_ltp = max(5.0, round(base_ce + (spot_c - day_ref) * 0.5, 2))
        pe_ltp = max(5.0, round(base_pe - (spot_c - day_ref) * 0.5, 2))

        if pos == "CE":
            cur_opt = ce_ltp
            open_pts = cur_opt - entry_opt
        elif pos == "PE":
            cur_opt = pe_ltp
            open_pts = cur_opt - entry_opt
        else:
            open_pts = 0.0

        running_pnl = (realized_pts + open_pts) * qty
        if running_pnl >= target_profit:
            realized_pts += open_pts
            pos = None
            exit_reason = "Target Hit"
            break
        if running_pnl <= max_loss:
            realized_pts += open_pts
            pos = None
            exit_reason = "Max Loss Hit"
            break

        # Strategy rule: close above ref -> CE flip; close below ref -> PE flip
        if spot_c > day_ref:
            if pos == "PE":
                realized_pts += (pe_ltp - entry_opt)
                pos = None
            if pos != "CE":
                pos = "CE"
                entry_opt = ce_ltp
                cur_opt = ce_ltp
                trades += 1
        elif spot_c < day_ref:
            if pos == "CE":
                realized_pts += (ce_ltp - entry_opt)
                pos = None
            if pos != "PE":
                pos = "PE"
                entry_opt = pe_ltp
                cur_opt = pe_ltp
                trades += 1

    if pos == "CE":
        realized_pts += (cur_opt - entry_opt)
    elif pos == "PE":
        realized_pts += (cur_opt - entry_opt)

    return {
        "pnl": round(realized_pts * qty, 2),
        "trades": trades,
        "exit_reason": exit_reason,
        "ref_used": round(float(day_ref), 2),
        "source": "HISTORICAL"
    }


@app.route("/api/backtest", methods=["POST"])
def api_backtest():
    bt = BacktestIn(**(request.get_json(force=True) or {}))
    idx = bt.index.upper()
    lot_sz = 75 if idx == "NIFTY" else 30
    qty = max(1, bt.lots) * lot_sz
    total_days = max(1, min(bt.days, 60))

    grouped_by_date = {}
    feed_used = "HISTORICAL_5M"

    try:
        # 5m over 60d gives ~2 months of real intraday candles per day
        candles_5m = fetch_yahoo_candles(idx, interval="5m", range_str="60d")
        for c in candles_5m:
            grouped_by_date.setdefault(c["date"], []).append(c)
    except Exception as e:
        log_msg(f"Backtest 5m feed note ({e}), trying 15m...")
        grouped_by_date = {}

    if not grouped_by_date:
        try:
            candles_15m = fetch_yahoo_candles(idx, interval="15m", range_str="60d")
            feed_used = "HISTORICAL_15M"
            for c in candles_15m:
                grouped_by_date.setdefault(c["date"], []).append(c)
        except Exception as e:
            log_msg(f"Backtest 15m feed fallback ({e})")
            grouped_by_date = {}

    sorted_dates = sorted(grouped_by_date.keys())
    if sorted_dates:
        selected_dates = sorted_dates[-total_days:]
    else:
        feed_used = "SYNTHETIC_FALLBACK"
        selected_dates = []
        cur_dt = (datetime.utcnow() + timedelta(hours=5, minutes=30)).date()
        while len(selected_dates) < total_days:
            if cur_dt.weekday() < 5:
                d_s = cur_dt.strftime("%Y-%m-%d")
                selected_dates.append(d_s)
                spot_sim = bt.ref_line
                synth = []
                for m_idx in range(30):
                    spot_sim = round(spot_sim + random.uniform(-16, 16), 2)
                    hh = 9 + ((15 + m_idx * 5) // 60)
                    mm = (15 + m_idx * 5) % 60
                    synth.append({
                        "date": d_s,
                        "month": d_s[:7],
                        "time": f"{hh:02d}:{mm:02d}",
                        "close": spot_sim,
                        "high": spot_sim + 6,
                        "low": spot_sim - 6,
                    })
                grouped_by_date[d_s] = synth
            cur_dt = cur_dt.fromordinal(cur_dt.toordinal() - 1)
        selected_dates.reverse()

    daily_rows = []
    monthly_map = {}
    overall_pnl = 0.0
    win_days = 0
    loss_days = 0

    for d_str in selected_dates:
        day_c = grouped_by_date.get(d_str, [])
        sim = _simulate_day_candles(
            day_candles=day_c,
            fallback_ref=bt.ref_line,
            qty=qty,
            target_profit=bt.target_profit,
            max_loss=bt.max_loss,
            use_first_candle_ref=bt.use_day_first_candle_ref
        )
        day_pnl = sim["pnl"]
        overall_pnl = round(overall_pnl + day_pnl, 2)
        status = "PROFIT" if day_pnl > 0 else
