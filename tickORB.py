import csv
import os
import time
import threading
import json
import tempfile
import zmq
import re
import requests
from datetime import datetime

# ============================================================
# CONFIGURATION
# ============================================================
LOT_SIZE = 65
TARGET_PREMIUM = 100.0
ONE_TRADE_LIMIT = False

LOG_FOLDER = "trade_logs"
STATE_FOLDER = "temp_state"
TRADE_CSV = os.path.join(LOG_FOLDER, "tickorb_multi_trades.csv")
STATE_FILE = os.path.join(STATE_FOLDER, "tickorb_live_state.json")

# Telegram Credentials (from GitHub Secrets / Env)
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID   = os.getenv("TG_CHAT_ID", "")

# Multi-ORB Strategy Definitions
STRATEGIES = {
    "ORB_920": {"mark_time": "09:20", "candles": ["09:15"]},
    "ORB_925": {"mark_time": "09:25", "candles": ["09:15", "09:20"]},
    "ORB_930": {"mark_time": "09:30", "candles": ["09:15", "09:20", "09:25"]},
}
TRACKED_CANDLE_TIMES = {"09:15", "09:20", "09:25"}

# Timings
ENTRY_END  = "12:00"
FORCE_EXIT = "15:20"

# Delays
EXIT_LOOP_DELAY  = 0.05
STATE_SAVE_DELAY = 1.0
IDLE_SLEEP       = 0.05

SPOT_TOKEN = "26000"

# ZeroMQ Master Broker Addresses
MASTER_IP = "127.0.0.1"
MASTER_PUB_PORT = 5555
MASTER_REP_PORT = 5556

# ============================================================
# STATE STORAGE
# ============================================================
LEGS = ["soft", "hard", "lcl"]

market_state = {}
market_state_spot = {}
closed_spot_candles = {}   # {"09:15": {...}, "09:20": {...}, "09:25": {...}}
prev_day_close = None
symbols = []

strategy_state = {
    name: {
        "orb_high": None,
        "orb_low": None,
        "spot_gap": 0.0,
        "initialized": False,
        "options_selected": False,
        "active_ce": None,
        "active_pe": None,
        "trade_done_today": False,
    }
    for name in STRATEGIES
}

# Keyed by f"{strat_name}_{token}"
trades = {}

lock = threading.Lock()
spot_lock = threading.Lock()
req_lock = threading.Lock()

# ============================================================
# HELPER FUNCTIONS
# ============================================================
def now(): return datetime.now()
def tstr(): return now().strftime("%Y-%m-%d %H:%M:%S")
def hm(): return now().strftime("%H:%M")
def round2(x): return round(float(x), 2) if x is not None else 0.0

def send_telegram(msg, sync=False):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    def _post():
        try:
            url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
            requests.post(
                url,
                json={"chat_id": TG_CHAT_ID, "text": msg, "parse_mode": "HTML"},
                proxies={"http": None, "https": None},
                timeout=5
            )
        except Exception as e:
            print(f"Telegram error: {e}", flush=True)
    if sync:
        _post()
    else:
        threading.Thread(target=_post, daemon=True).start()

def log(msg, notify=False):
    formatted = f"[{tstr()}] {msg}"
    print(formatted, flush=True)
    if notify:
        send_telegram(formatted)

def save_live_state():
    try:
        state = {
            "strategies": strategy_state,
            "trades": trades
        }
        temp_fd, temp_path = tempfile.mkstemp(dir=STATE_FOLDER)
        with os.fdopen(temp_fd, 'w') as tmp:
            json.dump(state, tmp)
        os.replace(temp_path, STATE_FILE)
    except Exception:
        pass

# ============================================================
# CSV LOGGING ENGINE
# ============================================================
def init_csv():
    os.makedirs(LOG_FOLDER, exist_ok=True)
    os.makedirs(STATE_FOLDER, exist_ok=True)
    if not os.path.exists(TRADE_CSV) or os.path.getsize(TRADE_CSV) == 0:
        leg_cols = [f"{l}_{f}" for l in LEGS for f in ["entry", "exit", "reason", "gross", "net", "duration"]]
        with open(TRADE_CSV, "w", newline="") as f:
            csv.writer(f).writerow([
                "date", "entry_time", "strategy", "symbol", "token", "qty",
                "spot_high", "spot_low", "opening_gap", *leg_cols
            ])

# ============================================================
# NETWORKING LAYER (ZMQ CLIENT)
# ============================================================
zmq_context = zmq.Context()
req_socket = None

def reset_req_socket():
    global req_socket
    if req_socket is not None:
        req_socket.close(linger=0)
    req_socket = zmq_context.socket(zmq.REQ)
    req_socket.connect(f"tcp://{MASTER_IP}:{MASTER_REP_PORT}")

def send_master_request(payload):
    with req_lock:
        if req_socket is None:
            reset_req_socket()
        try:
            req_socket.send_json(payload)
            if req_socket.poll(5000):
                return req_socket.recv_json()
            reset_req_socket()
            return None
        except Exception:
            reset_req_socket()
            return None

def zmq_subscriber_loop():
    sub_socket = zmq_context.socket(zmq.SUB)
    sub_socket.connect(f"tcp://{MASTER_IP}:{MASTER_PUB_PORT}")
    sub_socket.setsockopt(zmq.SUBSCRIBE, b"SNAPSHOT")
    sub_socket.setsockopt(zmq.SUBSCRIBE, b"SPOT_SNAPSHOT")

    while True:
        try:
            topic, payload_bytes = sub_socket.recv_multipart()
            msg = json.loads(payload_bytes.decode('utf-8'))
            tk = msg.get("token")
            if not tk:
                continue
            if topic == b"SNAPSHOT":
                with lock:
                    market_state[tk] = msg
            elif topic == b"SPOT_SNAPSHOT":
                with spot_lock:
                    market_state_spot[tk] = msg
                    if tk == SPOT_TOKEN:
                        prev_c = msg.get("previous_candle")
                        if prev_c and prev_c.get("start_ft"):
                            dt = datetime.fromtimestamp(int(prev_c["start_ft"]))
                            if dt.strftime("%Y-%m-%d") == now().strftime("%Y-%m-%d"):
                                hm_str = dt.strftime("%H:%M")
                                if hm_str in TRACKED_CANDLE_TIMES and hm_str not in closed_spot_candles:
                                    closed_spot_candles[hm_str] = prev_c
        except Exception:
            time.sleep(0.1)

# ============================================================
# STARTUP SPOT SEEDING & ORB BUILDER
# ============================================================
def seed_spot_context():
    """One-time startup fetch for prev_day_close and any already-closed morning candles."""
    global prev_day_close
    resp = send_master_request({"cmd": "GET_SPOT_HISTORY"})
    if not resp or "history" not in resp:
        return

    today_str = now().strftime("%Y-%m-%d")
    with spot_lock:
        for c in resp["history"]:
            ft = c.get("start_ft")
            if not ft:
                continue
            dt = datetime.fromtimestamp(int(ft))
            d_str = dt.strftime("%Y-%m-%d")
            if d_str < today_str:
                prev_day_close = float(c["close"])
            elif d_str == today_str:
                hm_str = dt.strftime("%H:%M")
                if hm_str in TRACKED_CANDLE_TIMES:
                    closed_spot_candles[hm_str] = c

def build_orb_from_stream(required_times):
    with spot_lock:
        if not all(t in closed_spot_candles for t in required_times):
            return None
        ordered = [closed_spot_candles[t] for t in required_times]

    first_open = float(ordered[0]["open"])
    gap = round2(first_open - prev_day_close) if prev_day_close is not None else 0.0
    return {
        "open": first_open,
        "high": max(float(c["high"]) for c in ordered),
        "low": min(float(c["low"]) for c in ordered),
        "close": float(ordered[-1]["close"]),
        "gap": gap
    }

def select_contracts_closest_to_100(strat_name):
    st = strategy_state[strat_name]
    ce_candidates, pe_candidates = [], []

    with lock:
        for tk, snap in market_state.items():
            symbol = snap.get("symbol", "")
            ltp = snap.get("ltp")
            if not ltp or not symbol:
                continue

            diff = abs(float(ltp) - TARGET_PREMIUM)
            match = re.search(r'([CP])\d+$', symbol)
            if match:
                if match.group(1) == 'C':
                    ce_candidates.append((tk, diff))
                elif match.group(1) == 'P':
                    pe_candidates.append((tk, diff))

        if ce_candidates and pe_candidates:
            st["active_ce"] = min(ce_candidates, key=lambda x: x[1])[0]
            st["active_pe"] = min(pe_candidates, key=lambda x: x[1])[0]
            st["options_selected"] = True

            ce_snap = market_state[st["active_ce"]]
            pe_snap = market_state[st["active_pe"]]
            log(f"[{strat_name}] Selected CE: {ce_snap['symbol']} (@{ce_snap['ltp']})", notify=True)
            log(f"[{strat_name}] Selected PE: {pe_snap['symbol']} (@{pe_snap['ltp']})", notify=True)

# ============================================================
# ORDER EXECUTION ENGINE (SOFT, HARD, LCL)
# ============================================================
def _build_atr_leg(entry_px, atr_used):
    return {
        "active": True,
        "highest": entry_px,
        "entry": entry_px,
        "trigger": round2(entry_px - (atr_used * 0.6)),
        "activation": round2(entry_px + (atr_used * 0.8)),
        "min_profit": round2(entry_px + 1.5),
        "trail": round2(atr_used * 0.5),
        "locked": False,
        "exit_price": "", "exit_reason": "", "exit_time": "", "gross": "", "net": "", "duration": ""
    }

def open_trade(strat_name, target_token, side):
    trade_key = f"{strat_name}_{target_token}"
    with lock:
        snap = market_state.get(target_token)
        if not snap or trade_key in trades:
            return
        entry_px = float(snap["ltp"])
        atr_val = float(snap.get("atr", 15.0))
        if atr_val == 0:
            atr_val = 15.0

        soft_atr = atr_val
        hard_atr = min(atr_val, 10.0)

        prev_candle = snap.get("previous_candle", {})
        initial_lcl_sl = round2(prev_candle.get("low", entry_px - 10))

        trades[trade_key] = {
            "strategy": strat_name,
            "symbol": snap["symbol"],
            "token": target_token,
            "side": side,
            "entry_time": tstr(),
            "qty": LOT_SIZE,
            "entry": entry_px,
            "soft": _build_atr_leg(entry_px, soft_atr),
            "hard": _build_atr_leg(entry_px, hard_atr),
            "lcl": {
                "active": True,
                "highest": entry_px,
                "entry": entry_px,
                "trigger": initial_lcl_sl,
                "last_completed_ft": int(prev_candle.get("start_ft", 0)),
                "exit_price": "", "exit_reason": "", "exit_time": "", "gross": "", "net": "", "duration": ""
            }
        }
    strategy_state[strat_name]["trade_done_today"] = True
    log(f"🚀 [{strat_name}] BREAKOUT ENTRY: bought {snap['symbol']} at {entry_px}", notify=True)

def finish_leg(tr, leg, reason, px):
    c = tr[leg]
    if not c["active"]:
        return
    c["active"], c["exit_price"], c["exit_reason"], c["exit_time"] = False, round2(px), reason, tstr()
    gross = round2((px - c["entry"]) * tr["qty"])
    c["gross"] = gross
    c["net"] = round2(gross - (10 + (0.0016 * tr["qty"] * (c["entry"] + px))))
    try:
        c["duration"] = int((datetime.strptime(c["exit_time"], "%Y-%m-%d %H:%M:%S") - datetime.strptime(tr["entry_time"], "%Y-%m-%d %H:%M:%S")).total_seconds())
    except Exception:
        c["duration"] = 0

def close_trade_registry(trade_key):
    with lock:
        tr = trades[trade_key]
    strat_name = tr["strategy"]
    st = strategy_state[strat_name]

    leg_data = []
    for l in LEGS:
        leg_data.extend([
            tr[l]["entry"], tr[l]["exit_price"], tr[l]["exit_reason"],
            tr[l]["gross"], tr[l]["net"], tr[l]["duration"]
        ])
    row = [
        now().strftime("%Y-%m-%d"), tr["entry_time"], strat_name, tr["symbol"], tr["token"], tr["qty"],
        st["orb_high"], st["orb_low"], st["spot_gap"], *leg_data
    ]
    with open(TRADE_CSV, "a", newline="") as f:
        csv.writer(f).writerow(row)
    with lock:
        del trades[trade_key]

    lines = [f"<b>[{strat_name}] {tr['symbol']} ({tr['side']})</b>"]
    for l in LEGS:
        net = float(tr[l]["net"] or 0.0)
        lines.append(f"{l} = {net:+.2f}")
    send_telegram("\n".join(lines))

    log(f"✨ [{strat_name}] Strategy Evaluation complete for {tr['symbol']}.")

def manage_active_trade(trade_key):
    with lock:
        if trade_key not in trades:
            return
        tr = trades[trade_key]
        snap = market_state.get(tr["token"])
        if not snap or "ltp" not in snap:
            return
        ltp = float(snap["ltp"])

    # --- SOFT & HARD ATR TRAILING MODULES ---
    for leg in ["soft", "hard"]:
        c = tr[leg]
        if c["active"]:
            if ltp > c["highest"]:
                c["highest"] = ltp

            if not c["locked"]:
                if ltp >= c.get("activation", tr["entry"] + 10):
                    c["trigger"] = c.get("min_profit", tr["entry"] + 1.5)
                    c["locked"] = True
            else:
                nt = round2(c["highest"] - c["trail"])
                if nt > c["trigger"]:
                    c["trigger"] = nt

            if ltp <= c["trigger"]:
                finish_leg(tr, leg, f"{leg.upper()}_SL_HIT", c["trigger"])

    # --- LAST CANDLE LOW (LCL) MODULE ---
    c_lcl = tr["lcl"]
    if c_lcl["active"]:
        if ltp > c_lcl["highest"]:
            c_lcl["highest"] = ltp

        latest_candle = snap.get("previous_candle", {})
        if latest_candle and "start_ft" in latest_candle:
            start_ft = int(latest_candle["start_ft"])
            if start_ft > c_lcl["last_completed_ft"]:
                candle_low = round2(latest_candle.get("low", 0.0))
                if candle_low > c_lcl["trigger"]:
                    c_lcl["trigger"] = candle_low
                c_lcl["last_completed_ft"] = start_ft

        if ltp <= c_lcl["trigger"]:
            finish_leg(tr, "lcl", "LCL_SL_HIT", c_lcl["trigger"])

    if all(not tr[l]["active"] for l in LEGS):
        close_trade_registry(trade_key)

# ============================================================
# PROCESSING LOOPS
# ============================================================
def scanner_loop():
    while True:
        current_time_str = hm()

        # 1. Handle Intraday EOD Stop Execution
        if current_time_str >= FORCE_EXIT:
            for trade_key in list(trades.keys()):
                with lock:
                    tr = trades[trade_key]
                    ltp = float(market_state[tr["token"]]["ltp"])
                    for l in LEGS:
                        finish_leg(tr, l, "EOD_FORCE", ltp)
                close_trade_registry(trade_key)
            log("Market close threshold met. Bot offline.")
            send_telegram(f"[{tstr()}] Market close threshold met. Bot offline.", sync=True)
            time.sleep(2.0)
            os._exit(0)

        with spot_lock:
            spot_ltp = float(market_state_spot.get(SPOT_TOKEN, {}).get("ltp", 0.0))

        # 2. Process each ORB strategy independently
        for strat_name, cfg in STRATEGIES.items():
            st = strategy_state[strat_name]

            # A. Lock ORB range from live SPOT_SNAPSHOT previous_candle
            if not st["initialized"]:
                if "06:00" <= current_time_str < cfg["mark_time"]:
                    continue

                orb = build_orb_from_stream(cfg["candles"])
                if orb:
                    st["orb_high"] = orb["high"]
                    st["orb_low"] = orb["low"]
                    st["spot_gap"] = orb["gap"]
                    st["initialized"] = True
                    log(
                        f"🎯 [{strat_name}] ORB Locked ({','.join(cfg['candles'])}) -> "
                        f"O:{orb['open']} | H:{orb['high']} | L:{orb['low']} | C:{orb['close']} | Gap:{orb['gap']}",
                        notify=True
                    )
                continue

            # B. Select options contracts near Rs 100 once ORB range is set
            if not st["options_selected"]:
                select_contracts_closest_to_100(strat_name)
                continue

            # C. Watch for Spot Breakout Signals
            if current_time_str >= ENTRY_END or spot_ltp == 0.0:
                continue

            with lock:
                has_active_trade = any(tr["strategy"] == strat_name for tr in trades.values())

            if not has_active_trade and (not ONE_TRADE_LIMIT or not st["trade_done_today"]):
                if spot_ltp > st["orb_high"]:
                    open_trade(strat_name, st["active_ce"], "CALL")
                elif spot_ltp < st["orb_low"]:
                    open_trade(strat_name, st["active_pe"], "PUT")

        time.sleep(IDLE_SLEEP)

def exit_loop():
    while True:
        for trade_key in list(trades.keys()):
            try:
                manage_active_trade(trade_key)
            except Exception:
                pass
        time.sleep(EXIT_LOOP_DELAY)

# ============================================================
# SYSTEM MAIN ENTRY POINT
# ============================================================
def main():
    global symbols
    init_csv()
    send_telegram(f"[{tstr()}] ✅ orb_multi.py started.", sync=True)

    print("Binding communication vectors to Master Broker Engine...", flush=True)
    resp = send_master_request({"cmd": "GET_SYMBOLS"})
    if resp and "symbols" in resp:
        symbols = resp["symbols"]
        print(f"Verified connection. Monitoring {len(symbols)} dynamic options instruments.", flush=True)
    else:
        print("❌ Handshake failure: Confirm that masterbotauto.py is running.", flush=True)
        return

    print("Pre-seeding environment structures...", flush=True)
    for s in symbols:
        tk = s["token"]
        snap = send_master_request({"cmd": "GET_SNAPSHOT", "token": tk})
        if snap and "error" not in snap:
            market_state[tk] = snap

    seed_spot_context()
    send_telegram(f"[{tstr()}] ✅ Bot active (ORB_920, ORB_925, ORB_930).")

    try:
        threading.Thread(target=zmq_subscriber_loop, daemon=True).start()
        threading.Thread(target=exit_loop, daemon=True).start()
        threading.Thread(target=scanner_loop, daemon=True).start()
        while True:
            save_live_state()
            time.sleep(STATE_SAVE_DELAY)
    except KeyboardInterrupt:
        pass
    finally:
        print("ORB Engine disconnected smoothly.", flush=True)

if __name__ == "__main__":
    main()
