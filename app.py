from flask import Flask, request, jsonify, Response
from pydantic import BaseModel
from datetime import datetime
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
    "logs": []
}

stop_event = threading.Event()


def log_msg(msg: str):
    ts = datetime.now().strftime("%H:%M:%S")
    state["logs"].insert(0, f"[{ts}] {msg}")
    state["logs"] = state["logs"][:60]


def calc_strike(prev_close: float, idx: str) -> int:
    step = 50 if idx == "NIFTY" else 100
    return int(round(prev_close / step) * step)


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
    candles_per_day: int = 30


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
            now_hm = datetime.now().strftime("%H:%M")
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


state["fixed_strike"] = calc_strike(config["prev_close"], config["index"])
_worker_thread = threading.Thread(target=worker_loop, daemon=True)
_worker_thread.start()


@app.route("/api/status")
def api_status():
    return jsonify({"config": config, "state": state})


@app.route("/api/config", methods=["POST"])
def api_config():
    payload = ConfigIn(**(request.get_json(force=True) or {}))
    config.update(payload.model_dump())
    config["lot_size"] = 75 if config["index"] == "NIFTY" else 30
    state["fixed_strike"] = calc_strike(config["prev_close"], config["index"])
    state["index_ltp"] = config["ref_line"]
    log_msg(f"Saved: {config['mode']} | {config['index']} {state['fixed_strike']} | Target Rs.{config['target_profit']}")
    return jsonify({"status": "ok"})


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


@app.route("/api/backtest", methods=["POST"])
def api_backtest():
    bt = BacktestIn(**(request.get_json(force=True) or {}))
    lot_sz = 75 if bt.index == "NIFTY" else 30
    qty = bt.lots * lot_sz
    total_days = max(1, min(bt.days, 90))
    candles_day = max(5, min(bt.candles_per_day, 120))

    daily_rows = []
    monthly_map = {}
    overall_pnl = 0.0
    win_days = 0
    loss_days = 0

    trading_dates = []
    cur_dt = datetime.now().date()
    while len(trading_dates) < total_days:
        if cur_dt.weekday() < 5:
            trading_dates.append(cur_dt)
        cur_dt = cur_dt.fromordinal(cur_dt.toordinal() - 1)
    trading_dates.reverse()

    for d_obj in trading_dates:
        spot = bt.ref_line
        ce_l, pe_l = 135.0, 135.0
        pos = None
        entry = 0.0
        day_pnl = 0.0
        trades = 0
        exit_reason = "Market Close"

        for _ in range(candles_day):
            mv = random.uniform(-14, 14)
            spot = round(spot + mv, 2)
            ce_l = max(5.0, round(ce_l + mv * 0.5, 2))
            pe_l = max(5.0, round(pe_l - mv * 0.5, 2))

            if pos == "CE":
                cur_pnl = day_pnl + (ce_l - entry) * qty
            elif pos == "PE":
                cur_pnl = day_pnl + (pe_l - entry) * qty
            else:
                cur_pnl = day_pnl

            if cur_pnl >= bt.target_profit:
                if pos == "CE":
                    day_pnl += (ce_l - entry) * qty
                elif pos == "PE":
                    day_pnl += (pe_l - entry) * qty
                pos = None
                exit_reason = "Target Hit"
                break
            if cur_pnl <= bt.max_loss:
                if pos == "CE":
                    day_pnl += (ce_l - entry) * qty
                elif pos == "PE":
                    day_pnl += (pe_l - entry) * qty
                pos = None
                exit_reason = "Max Loss Hit"
                break

            if spot > bt.ref_line and pos != "CE":
                if pos == "PE":
                    day_pnl += (pe_l - entry) * qty
                pos = "CE"
                entry = ce_l
                trades += 1
            elif spot < bt.ref_line and pos != "PE":
                if pos == "CE":
                    day_pnl += (ce_l - entry) * qty
                pos = "PE"
                entry = pe_l
                trades += 1

        if pos == "CE":
            day_pnl += (ce_l - entry) * qty
        elif pos == "PE":
            day_pnl += (pe_l - entry) * qty

        day_pnl = round(day_pnl, 2)
        overall_pnl = round(overall_pnl + day_pnl, 2)
        status = "PROFIT" if day_pnl > 0 else ("LOSS" if day_pnl < 0 else "FLAT")
        if day_pnl > 0:
            win_days += 1
        elif day_pnl < 0:
            loss_days += 1

        date_str = d_obj.strftime("%Y-%m-%d")
        month_key = d_obj.strftime("%Y-%m")

        daily_rows.append({
            "date": date_str,
            "month": month_key,
            "pnl": day_pnl,
            "cum_pnl": overall_pnl,
            "trades": trades,
            "status": status,
            "exit_reason": exit_reason
        })

        if month_key not in monthly_map:
            monthly_map[month_key] = {
                "month": month_key,
                "pnl": 0.0,
                "win_days": 0,
                "loss_days": 0,
                "trades": 0
            }
        monthly_map[month_key]["pnl"] = round(monthly_map[month_key]["pnl"] + day_pnl, 2)
        monthly_map[month_key]["trades"] += trades
        if day_pnl > 0:
            monthly_map[month_key]["win_days"] += 1
        elif day_pnl < 0:
            monthly_map[month_key]["loss_days"] += 1

    monthly_rows = list(monthly_map.values())
    m_cum = 0.0
    for m in monthly_rows:
        m_cum = round(m_cum + m["pnl"], 2)
        m["cum_pnl"] = m_cum

    return jsonify({
        "overall_pnl": overall_pnl,
        "win_days": win_days,
        "loss_days": loss_days,
        "total_days": total_days,
        "monthly": monthly_rows,
        "daily": daily_rows
    })


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flip Algo Super Dashboard</title>
<style>
  :root {
    --bg: #070b14;
    --card: #111827;
    --card2: #0b1220;
    --border: #1f2937;
    --text: #f9fafb;
    --muted: #9ca3af;
    --green: #16a34a;
    --green-soft: rgba(22, 163, 74, 0.16);
    --red: #dc2626;
    --red-soft: rgba(220, 38, 38, 0.16);
    --blue: #2563eb;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 12px;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
  }
  .wrap { max-width: 920px; margin: 0 auto; }
  .topbar {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
    background: linear-gradient(135deg, #111827, #172554);
    border: 1px solid #1e3a8a;
    border-radius: 14px;
    padding: 14px 16px;
    margin-bottom: 12px;
  }
  .brand h1 { margin: 0; font-size: 18px; letter-spacing: 0.3px; }
  .brand p { margin: 2px 0 0; font-size: 12px; color: #cbd5e1; }
  .pill-row { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .pill {
    padding: 5px 10px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 700;
    background: #1f2937;
    border: 1px solid #374151;
  }
  .pill.live { background: var(--red-soft); border-color: #ef4444; color: #fca5a5; }
  .pill.paper { background: rgba(37, 99, 235, 0.18); border-color: #3b82f6; color: #93c5fd; }
  .pill.on { background: var(--green-soft); border-color: #22c55e; color: #86efac; }

  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 10px;
    margin-bottom: 12px;
  }
  @media (min-width: 680px) {
    .kpi-grid { grid-template-columns: repeat(4, 1fr); }
  }
  .kpi {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 12px;
  }
  .kpi .lbl { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.4px; }
  .kpi .val { font-size: 20px; font-weight: 800; margin-top: 4px; }
  .kpi .sub { font-size: 11px; color: var(--muted); margin-top: 3px; }
  .pos { color: #4ade80; }
  .neg { color: #f87171; }
  .ce-tag { color: #4ade80; font-weight: 800; }
  .pe-tag { color: #f87171; font-weight: 800; }

  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 14px;
    margin-bottom: 12px;
  }
  .card-hdr {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    margin-bottom: 10px;
  }
  .card-hdr h2 { margin: 0; font-size: 15px; }

  .ctrl-bar { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; }
  button {
    border: none;
    border-radius: 10px;
    padding: 11px 12px;
    font-weight: 700;
    font-size: 13px;
    cursor: pointer;
    color: #fff;
    transition: opacity 0.15s ease;
  }
  button:active { opacity: 0.82; }
  .btn-start { background: var(--green); }
  .btn-stop { background: var(--red); }
  .btn-reset { background: #374151; }
  .btn-save { background: var(--blue); width: 100%; margin-top: 12px; }
  .btn-chip {
    background: #1f2937;
    border: 1px solid #374151;
    padding: 6px 10px;
    font-size: 11px;
    border-radius: 8px;
  }

  .form-grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 10px;
  }
  @media (min-width: 680px) {
    .form-grid { grid-template-columns: repeat(4, 1fr); }
  }
  label { display: block; font-size: 11px; color: var(--muted); margin-bottom: 4px; }
  input, select {
    width: 100%;
    padding: 9px 10px;
    border-radius: 9px;
    border: 1px solid #334155;
    background: var(--card2);
    color: var(--text);
    font-size: 13px;
  }
  .chk-row {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-top: 10px;
    font-size: 12px;
    color: #e5e7eb;
  }
  .chk-row input { width: auto; }

  .sec-title {
    font-size: 12px;
    font-weight: 700;
    color: #93c5fd;
    margin: 14px 0 8px;
    text-transform: uppercase;
    letter-spacing: 0.4px;
  }

  .bt-box {
    display: grid;
    grid-template-columns: 1fr 1fr auto;
    gap: 8px;
    align-items: end;
  }
  @media (max-width: 560px) {
    .bt-box { grid-template-columns: 1fr 1fr; }
    .bt-box button { grid-column: 1 / -1; }
  }
  .bt-result {
    margin-top: 10px;
    padding: 10px 12px;
    border-radius: 10px;
    background: var(--card2);
    border: 1px solid #1e293b;
    font-size: 13px;
  }

  .logs {
    background: #060911;
    border: 1px solid #1e293b;
    border-radius: 10px;
    padding: 10px;
    max-height: 220px;
    overflow-y: auto;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 12px;
    line-height: 1.5;
  }
  .log-line { padding: 2px 0; border-bottom: 1px solid rgba(255,255,255,0.04); }
  .toast {
    position: fixed;
    bottom: 14px;
    left: 50%;
    transform: translateX(-50%);
    background: #1d4ed8;
    color: #fff;
    padding: 8px 16px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 700;
    display: none;
    z-index: 99;
  }
</style>
</head>
<body>
<div class="wrap">
  <div class="topbar">
    <div class="brand">
      <h1>Flip Algo Super Dashboard</h1>
      <p>CE / PE Reference Flip &bull; Auto Schedule &bull; Target / SL Guard</p>
    </div>
    <div class="pill-row">
      <span id="p_mode" class="pill paper">PAPER</span>
      <span id="p_run" class="pill">STOPPED</span>
    </div>
  </div>

  <div class="kpi-grid">
    <div class="kpi">
      <div class="lbl">Total P&amp;L</div>
      <div id="k_pnl" class="val pos">Rs.0.00</div>
      <div id="k_pnl_sub" class="sub">Realized + Unrealized</div>
    </div>
    <div class="kpi">
      <div class="lbl">Active Side</div>
      <div id="k_pos" class="val">NONE</div>
      <div id="k_entry" class="sub">Entry: -</div>
    </div>
    <div class="kpi">
      <div class="lbl">Index Spot</div>
      <div id="k_spot" class="val">-</div>
      <div id="k_ref" class="sub">Ref Line: -</div>
    </div>
    <div class="kpi">
      <div class="lbl">Fixed Strike</div>
      <div id="k_strike" class="val">-</div>
      <div id="k_tf" class="sub">TF: 1m &bull; 1 Lot</div>
    </div>
  </div>

  <div class="card">
    <div class="card-hdr">
      <h2>Engine Controls</h2>
      <div class="pill-row">
        <button class="btn-chip" onclick="preset('nifty4k')">NIFTY + Rs.4k Target</button>
        <button class="btn-chip" onclick="preset('bnf5m')">BANKNIFTY 5m</button>
      </div>
    </div>
    <div class="ctrl-bar">
      <button class="btn-start" onclick="ctrl('start')">START</button>
      <button class="btn-s
