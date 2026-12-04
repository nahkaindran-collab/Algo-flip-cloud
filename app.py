from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
from datetime import datetime
import asyncio
import random
import requests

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
    candles: int = 60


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


async def background_worker():
    ce_p, pe_p = 140.0, 140.0
    tick = 0
    while True:
        try:
            await asyncio.sleep(1)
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
        except asyncio.CancelledError:
            break
        except Exception as e:
            log_msg(f"Worker warning: {e}")


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    state["fixed_strike"] = calc_strike(config["prev_close"], config["index"])
    task = asyncio.create_task(background_worker())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(Exception)
async def global_err_handler(request: Request, exc: Exception):
    return JSONResponse(status_code=500, content={"error": str(exc)})


@app.get("/api/status")
def api_status():
    return {"config": config, "state": state}


@app.post("/api/config")
def api_config(payload: ConfigIn):
    config.update(payload.model_dump())
    config["lot_size"] = 75 if config["index"] == "NIFTY" else 30
    state["fixed_strike"] = calc_strike(config["prev_close"], config["index"])
    state["index_ltp"] = config["ref_line"]
    log_msg(f"Saved: {config['mode']} | {config['index']} {state['fixed_strike']} | Target Rs.{config['target_profit']}")
    return {"status": "ok"}


@app.post("/api/control/{cmd}")
def api_control(cmd: str):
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
    return {"status": "ok"}


@app.post("/api/backtest")
def api_backtest(bt: BacktestIn):
    lot_sz = 75 if bt.index == "NIFTY" else 30
    qty = bt.lots * lot_sz
    spot = bt.ref_line
    ce_l, pe_l = 135.0, 135.0
    pos = None
    entry = 0.0
    realized = 0.0
    trades = 0
    exit_reason = "End of Sample"

    for _ in range(max(1, min(bt.candles, 500))):
        mv = random.uniform(-14, 14)
        spot = round(spot + mv, 2)
        ce_l = max(5.0, round(ce_l + mv * 0.5, 2))
        pe_l = max(5.0, round(pe_l - mv * 0.5, 2))

        if pos == "CE":
            cur_pnl = realized + (ce_l - entry) * qty
        elif pos == "PE":
            cur_pnl = realized + (pe_l - entry) * qty
        else:
            cur_pnl = realized

        if cur_pnl >= bt.target_profit:
            if pos == "CE":
                realized += (ce_l - entry) * qty
            elif pos == "PE":
                realized += (pe_l - entry) * qty
            pos = None
            exit_reason = "Target Hit"
            break
        if cur_pnl <= bt.max_loss:
            if pos == "CE":
                realized += (ce_l - entry) * qty
            elif pos == "PE":
                realized += (pe_l - entry) * qty
            pos = None
            exit_reason = "Max Loss Hit"
            break

        if spot > bt.ref_line and pos != "CE":
            if pos == "PE":
                realized += (pe_l - entry) * qty
            pos = "CE"
            entry = ce_l
            trades += 1
        elif spot < bt.ref_line and pos != "PE":
            if pos == "CE":
                realized += (ce_l - entry) * qty
            pos = "PE"
            entry = pe_l
            trades += 1

    if pos == "CE":
        realized += (ce_l - entry) * qty
    elif pos == "PE":
        realized += (pe_l - entry) * qty

    return {
        "total_pnl": round(realized, 2),
        "trades": trades,
        "exit_reason": exit_reason
    }


HTML_PAGE = """<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flip Algo Cloud</title>
<style>
  body { font-family: Arial, sans-serif; background:#0f172a; color:#f8fafc; margin:0; padding:12px; }
  .card { background:#1e293b; border-radius:10px; padding:14px; margin-bottom:12px; }
  h2, h3 { margin:0 0 10px 0; }
  .grid { display:grid; grid-template-columns:1fr 1fr; gap:8px; }
  label { font-size:12px; color:#94a3b8; display:block; margin-bottom:3px; }
  input, select { width:100%; padding:8px; border-radius:6px; border:1px solid #334155; background:#0f172a; color:#fff; box-sizing:border-box; }
  button { padding:10px; border:none; border-radius:6px; font-weight:bold; cursor:pointer; }
  .btn-green { background:#16a34a; color:#fff; }
  .btn-red { background:#dc2626; color:#fff; }
  .btn-blue { background:#2563eb; color:#fff; }
  .btn-gray { background:#475569; color:#fff; }
  .row-btns { display:flex; gap:8px; flex-wrap:wrap; margin-top:10px; }
  .row-btns button { flex:1; min-width:90px; }
  .log { font-family:monospace; font-size:12px; max-height:180px; overflow-y:auto; background:#090d16; padding:8px; border-radius:6px; }
  .pnl-pos { color:#4ade80; font-size:22px; font-weight:bold; }
  .pnl-neg { color:#f87171; font-size:22px; font-weight:bold; }
</style>
</head>
<body>
  <div class="card">
    <h2>Flip Algo Cloud</h2>
    <div>Status: <b id="st_run">STOPPED</b> | Mode: <b id="st_mode">PAPER</b> | Strike: <b id="st_strike">-</b></div>
    <div>Active Position: <b id="st_pos">NONE</b> | Spot: <b id="st_spot">-</b></div>
    <div style="margin-top:8px;">Total P&L: <span id="st_pnl" class="pnl-pos">Rs.0.00</span></div>
    <div class="row-btns">
      <button class="btn-green" onclick="ctrl('start')">START</button>
      <button class="btn-red" onclick="ctrl('stop')">STOP</button>
      <button class="btn-gray" onclick="ctrl('reset')">RESET</button>
    </div>
  </div>

  <div class="card">
    <h3>Strategy & Schedule Settings</h3>
    <div class="grid">
      <div><label>Mode</label><select id="mode"><option value="PAPER">PAPER</option><option value="LIVE">LIVE</option></select></div>
      <div><label>Index</label><select id="index"><option value="NIFTY">NIFTY</option><option value="BANKNIFTY">BANKNIFTY</option></select></div>
      <div><label>Timeframe (Min)</label><select id="timeframe_min"><option value="1">1</option><option value="3">3</option><option value="5">5</option><option value="15">15</option></select></div>
      <div><label>Lots</label><input id="lots" type="number" value="1"></div>
      <div><label>Prev Day Close</label><input id="prev_close" type="number" step="0.05" value="24120"></div>
      <div><label>Reference Line</label><input id="ref_line" type="number" step="0.05" value="24135"></div>
      <div><label>Target Profit</label><input id="target_profit" type="number" value="4000"></div>
      <div><label>Max Loss</label><input id="max_loss" type="number" value="-2000"></div>
      <div><label>Point SL (0=Off)</label><input id="point_sl" type="number" value="0"></div>
      <div><label>Point Target (0=Off)</label><input id="point_target" type="number" value="0"></div>
      <div><label>Auto Start (HH:MM)</label><input id="schedule_start" type="text" value="09:15"></div>
      <div><label>Auto Stop (HH:MM)</label><input id="schedule_stop" type="text" value="15:25"></div>
    </div>
    <div style="margin-top:8px;"><label><input type="checkbox" id="auto_ref" checked style="width:auto;"> Auto Reference from 1st Candle Close</label></div>
    <div style="margin-top:8px;"><label>Upstox Access Token (For LIVE)</label><input id="upstox_access_token" type="password" placeholder="Paste token for LIVE mode"></div>
    <div class="grid" style="margin-top:8px;">
      <div><label>CE Instrument Key</label><input id="ce_instrument_key" type="text" placeholder="NSE_FO|..."></div>
      <div><label>PE Instrument Key</label><input id="pe_instrument_key" type="text" placeholder="NSE_FO|..."></div>
    </div>
    <div class="row-btns"><button class="btn-blue" onclick="saveCfg()">SAVE SETTINGS</button></div>
  </div>

  <div class="card">
    <h3>Quick Backtest</h3>
    <div class="grid">
      <div><label>Candles Count</label><input id="bt_candles" type="number" value="60"></div>
      <div><label>Target</label><input id="bt_target" type="number" value="4000"></div>
    </div>
    <div class="row-btns"><button class="btn-blue" onclick="runBt()">RUN BACKTEST</button></div>
    <div id="bt_res" style="margin-top:8px; font-size:13px;"></div>
  </div>

  <div class="card">
    <h3>Execution Logs</h3>
    <div id="logs" class="log"></div>
  </div>

<script>
async function saveCfg() {
  const body = {
    mode: document.getElementById('mode').value,
    index: document.getElementById('index').value,
    timeframe_min: parseInt(document.getElementById('timeframe_min').value),
    lots: parseInt(document.getElementById('lots').value),
    prev_close: parseFloat(document.getElementById('prev_close').value),
    ref_line: parseFloat(document.getElementById('ref_line').value),
    auto_ref_from_first_candle: document.getElementById('auto_ref').checked,
    target_profit: parseFloat(document.getElementById('target_profit').value),
    max_loss: parseFloat(document.getElementById('max_loss').value),
    point_sl: parseFloat(document.getElementById('point_sl').value),
    point_target: parseFloat(document.getElementById('point_target').value),
    schedule_start: document.getElementById('schedule_start').value,
    schedule_stop: document.getElementById('schedule_stop').value,
    upstox_access_token: document.getElementById('upstox_access_token').value,
    ce_instrument_key: document.getElementById('ce_instrument_key').value,
    pe_instrument_key: document.getElementById('pe_instrument_key').value
  };
  await fetch('/api/config', { method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body) });
  alert('Settings Saved!');
}
async function ctrl(cmd) {
  await fetch('/api/control/' + cmd, { method:'POST' });
  refresh();
}
async function runBt() {
  const res = await fetch('/api/backtest', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({
      index: document.getElementById('index').value,
      lots: parseInt(document.getElementById('lots').value),
      ref_line: parseFloat(document.getElementById('ref_line').value),
      target_profit: parseFloat(document.getElementById('bt_target').value),
      max_loss: parseFloat(document.getElementById('max_loss').value),
      candles: parseInt(document.getElementById('bt_candles').value)
    })
  });
  const d = await res.json();
  document.getElementById('bt_res').innerText = `Backtest P&L: Rs.${d.total_pnl} | Trades: ${d.trades} | Exit: ${d.exit_reason}`;
}
async function refresh() {
  const r = await fetch('/api/status');
  const d = await r.json();
  document.getElementById('st_run').innerText = d.state.running ? 'RUNNING' : (d.state.stopped_for_day ? 'STOPPED (DAY DONE)' : 'STOPPED');
  document.getElementById('st_mode').innerText = d.config.mode;
  document.getElementById('st_strike').innerText = d.state.fixed_strike;
  document.getElementById('st_pos').innerText = d.state.position || 'NONE';
  document.getElementById('st_spot').innerText = d.state.index_ltp;
  const pnlEl = document.getElementById('st_pnl');
  pnlEl.innerText = 'Rs.' + d.state.total_pnl.toFixed(2);
  pnlEl.className = d.state.total_pnl >= 0 ? 'pnl-pos' : 'pnl-neg';
  document.getElementById('logs').innerHTML = d.state.logs.map(x => '<div>'+x+'</div>').join('');
}
setInterval(refresh, 1500);
refresh();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML_PAGE
