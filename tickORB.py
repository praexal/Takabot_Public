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
ENABLE_OB_POC_FILTER = False  # Set True to skip breakouts into opposing OB or POC
OPP_OB_MIN_RUNWAY = 15.0      # Min spot points needed before an opposing OB
POC_PROXIMITY_PCT = 0.0015    # 0.15% band around prior session POCs

LOG_FOLDER = "trade_logs"
STATE_FOLDER = "temp_state"
TRADE_CSV = os.path.join(LOG_FOLDER, "tickorb_multi_trades.csv")
ML_CSV = os.path.join(LOG_FOLDER, "tickorb_ml_data.csv")
STATE_FILE = os.path.join(STATE_FOLDER, "tickorb_live_state.json")
OB_FILE = "OrderBlocks.json"
POC_FILE = "POC.json"

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID   = os.getenv("TG_CHAT_ID", "")

STRATEGIES = {
    "ORB_920": {"mark_time": "09:20", "candles": ["09:15"]},
    "ORB_925": {"mark_time": "09:25", "candles": ["09:15", "09:20"]},
    "ORB_930": {"mark_time": "09:30", "candles": ["09:15", "09:20", "09:25"]},
}
TRACKED_CANDLE_TIMES = {"09:15", "09:20", "09:25"}

ENTRY_END  = "12:00"
FORCE_EXIT = "14:45"  # Closes & logs open trades before botmanager shuts down at 14:50

EXIT_LOOP_DELAY  = 0.05
STATE_SAVE_DELAY = 1.0
IDLE_SLEEP       = 0.05

SPOT_TOKEN = "26000"

MASTER_IP = "127.0.0.1"
MASTER_PUB_PORT = 5555
MASTER_REP_PORT = 5556

# ============================================================
# STATE STORAGE
# ============================================================
LEGS = ["soft", "hard", "lcl"]

ML_FEATURE_COLS = [
    "date", "entry_time", "minute_of_day", "strategy", "trade_num_today",
    "symbol", "token", "side", "opt_type_num", "entry_ltp",
    "spot_ltp", "orb_high", "orb_low", "orb_range", "orb_range_pct",
    "opening_gap", "gap_to_range", "breakout_dist",
    "prev_rsi", "live_rsi", "opp_live_rsi", "ema_spread", "atr", "dist_vwap",
    "spot_rsi5", "spot_rsi14", "spot_ema_spread",
    "dist_poc", "signed_dist_poc", "near_poc",
    "in_bull_ob", "in_bear_ob", "opp_ob_dist", "in_opp_ob",
    "soft_net", "hard_net", "lcl_net",
    "soft_reason", "hard_reason", "lcl_reason",
    "mae_atr", "mfe_atr", "hard_win", "lcl_win"
]

market_state = {}
market_state_spot = {}
closed_spot_candles = {}
prev_day_close = None
symbols = []

strategy_state = {
    name: {
        "orb_high": None,
        "orb_low": None,
        "spot_gap": 0.0,
        "initialized": False,
        "trade_done_today": False,
        "trades_count_today": 0,
        "rearmed_in_range": True,
    }
    for name in STRATEGIES
}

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

def load_json_safe(path):
    try:
        with open(path, "r") as f:
            data = json.load(f)
        # Reject files not generated today
        if not data.get("last_updated", "").startswith(datetime.now().strftime("%Y-%m-%d")):
            return {}
        return data
    except Exception:
        return {}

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
    print(f"[{tstr()}] {msg}", flush=True)
    if notify:
        send_telegram(msg)

def save_live_state():
    try:
        state = {"strategies": strategy_state, "trades": trades}
        temp_fd, temp_path = tempfile.mkstemp(dir=STATE_FOLDER)
        with os.fdopen(temp_fd, "w") as tmp:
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
    if not os.path.exists(ML_CSV) or os.path.getsize(ML_CSV) == 0:
        with open(ML_CSV, "w", newline="") as f:
            csv.writer(f).writerow(ML_FEATURE_COLS)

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
            msg = json.loads(payload_bytes.decode("utf-8"))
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

def get_contract_closest_to_100(opt_type):
    candidates = []
    with lock:
        for tk, snap in market_state.items():
            symbol = snap.get("symbol", "")
            ltp = snap.get("ltp")
            if not ltp or not symbol:
                continue
            match = re.search(r"([CP])\d+$", symbol)
            if match and match.group(1) == opt_type:
                candidates.append((tk, abs(float(ltp) - TARGET_PREMIUM)))
    if not candidates:
        return None
    return min(candidates, key=lambda x: x[1])[0]

# ============================================================
# STRUCTURE & FEATURE EXTRACTION (ORB + GAP + OB + POC)
# ============================================================
def extract_entry_features(strat_name, target_token, side, snap, opp_snap, spot_snap):
    st = strategy_state[strat_name]
    dt_now = now()
    entry_px = float(snap.get("ltp", 0.0))
    spot_ltp = float(spot_snap.get("ltp", 0.0))

    orb_h = float(st["orb_high"] or 0.0)
    orb_l = float(st["orb_low"] or 0.0)
    orb_range = round2(orb_h - orb_l)
    orb_range_pct = round2((orb_range / spot_ltp) * 100.0) if spot_ltp > 0 else 0.0
    opening_gap = round2(st["spot_gap"])
    gap_to_range = round2(abs(opening_gap) / orb_range) if orb_range > 0 else 0.0
    breakout_dist = round2(spot_ltp - orb_h) if side == "CALL" else round2(orb_l - spot_ltp)

    # --- POC Features (from POC.json) ---
    pocs = [float(p) for p in load_json_safe(POC_FILE).get("pocs", [])]
    if pocs and spot_ltp > 0:
        nearest_poc = min(pocs, key=lambda p: abs(spot_ltp - p))
        dist_poc = round2(abs(spot_ltp - nearest_poc))
        signed_dist_poc = round2(spot_ltp - nearest_poc)
        near_poc = int(any(abs(spot_ltp - p) <= (p * POC_PROXIMITY_PCT) for p in pocs))
    else:
        dist_poc, signed_dist_poc, near_poc = 999.0, 0.0, 0

    # --- Order Block Features (from OrderBlocks.json) ---
    obs = load_json_safe(OB_FILE)
    bull_obs = obs.get("bull_order_blocks", [])
    bear_obs = obs.get("bear_order_blocks", [])

    in_bull_ob = int(any(float(z["bottom"]) <= spot_ltp <= float(z["top"]) for z in bull_obs))
    in_bear_ob = int(any(float(z["bottom"]) <= spot_ltp <= float(z["top"]) for z in bear_obs))

    # Opposing OB runway: Bearish OB overhead for CALLs; Bullish OB below for PUTs
    opp_dists = []
    if side == "CALL":
        for z in bear_obs:
            top, bot = float(z["top"]), float(z["bottom"])
            if bot <= spot_ltp <= top:
                opp_dists.append(0.0)
            elif bot > spot_ltp:
                opp_dists.append(round2(bot - spot_ltp))
    else:
        for z in bull_obs:
            top, bot = float(z["top"]), float(z["bottom"])
            if bot <= spot_ltp <= top:
                opp_dists.append(0.0)
            elif top < spot_ltp:
                opp_dists.append(round2(spot_ltp - top))

    opp_ob_dist = min(opp_dists) if opp_dists else 999.0
    in_opp_ob = int(opp_ob_dist <= OPP_OB_MIN_RUNWAY)

    return {
        "date": dt_now.strftime("%Y-%m-%d"),
        "entry_time": dt_now.strftime("%Y-%m-%d %H:%M:%S"),
        "minute_of_day": dt_now.hour * 60 + dt_now.minute,
        "strategy": strat_name,
        "trade_num_today": st["trades_count_today"] + 1,
        "symbol": snap.get("symbol", ""),
        "token": target_token,
        "side": side,
        "opt_type_num": 1 if side == "CALL" else 0,
        "entry_ltp": round2(entry_px),
        "spot_ltp": round2(spot_ltp),
        "orb_high": round2(orb_h),
        "orb_low": round2(orb_l),
        "orb_range": orb_range,
        "orb_range_pct": orb_range_pct,
        "opening_gap": opening_gap,
        "gap_to_range": gap_to_range,
        "breakout_dist": breakout_dist,
        "prev_rsi": round2(snap.get("prev_rsi", 0.0)),
        "live_rsi": round2(snap.get("live_rsi", 0.0)),
        "opp_live_rsi": round2(opp_snap.get("live_rsi", 0.0)) if opp_snap else 0.0,
        "ema_spread": round2(float(snap.get("ema9", 0.0)) - float(snap.get("ema20", 0.0))),
        "atr": round2(snap.get("atr", 0.0)),
        "dist_vwap": round2(entry_px - float(snap.get("vwap", 0.0))),
        "spot_rsi5": round2(spot_snap.get("live_rsi5", 0.0)),
        "spot_rsi14": round2(spot_snap.get("live_rsi14", 0.0)),
        "spot_ema_spread": round2(float(spot_snap.get("ema9", 0.0)) - float(spot_snap.get("ema20", 0.0))),
        "dist_poc": dist_poc,
        "signed_dist_poc": signed_dist_poc,
        "near_poc": near_poc,
        "in_bull_ob": in_bull_ob,
        "in_bear_ob": in_bear_ob,
        "opp_ob_dist": opp_ob_dist,
        "in_opp_ob": in_opp_ob,
    }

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
    if not target_token:
        return
    trade_key = f"{strat_name}_{target_token}"
    opp_type = "P" if side == "CALL" else "C"
    opp_tk = get_contract_closest_to_100(opp_type)

    with spot_lock:
        spot_snap = dict(market_state_spot.get(SPOT_TOKEN, {}))

    with lock:
        snap = market_state.get(target_token)
        if not snap or trade_key in trades:
            return
        opp_snap = dict(market_state.get(opp_tk, {})) if opp_tk else {}
        feats = extract_entry_features(strat_name, target_token, side, snap, opp_snap, spot_snap)

        if ENABLE_OB_POC_FILTER and (feats["in_opp_ob"] == 1 or feats["near_poc"] == 1):
            log(
                f"🛡️ [{strat_name}] SKIPPED FAKEOUT {snap['symbol']} | "
                f"OppOB Dist: {feats['opp_ob_dist']} | POC Dist: {feats['dist_poc']}"
            )
            return

        entry_px = float(snap["ltp"])
        atr_val = float(snap.get("atr", 15.0)) or 15.0
        soft_atr = atr_val
        hard_atr = min(atr_val, 10.0)

        prev_candle = snap.get("previous_candle", {})
        prev_low = round2(prev_candle.get("low", 0.0))
        initial_lcl_sl = prev_low
        if prev_low >= entry_px or prev_low <= 0:
            initial_lcl_sl = round2(entry_px - (hard_atr * 0.6))

        trades[trade_key] = {
            "strategy": strat_name,
            "symbol": snap["symbol"],
            "token": target_token,
            "side": side,
            "entry_time": feats["entry_time"],
            "qty": LOT_SIZE,
            "entry": entry_px,
            "hard_atr": hard_atr,
            "highest_ltp": entry_px,
            "lowest_ltp": entry_px,
            "features": feats,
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
    strategy_state[strat_name]["trades_count_today"] += 1
    strategy_state[strat_name]["rearmed_in_range"] = False
    log(
        f"🚀 <b>{strat_name}</b> BUY {snap['symbol']} @ {entry_px} | "
        f"Rng:{feats['orb_range']} Gap:{feats['opening_gap']} "
        f"OppOB:{feats['opp_ob_dist']} POC:{feats['dist_poc']}",
        notify=True
    )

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

    # Write full ORB + OB + POC feature row with ground-truth outcomes
    feats = tr["features"]
    h_atr = tr["hard_atr"] or 10.0
    soft_net = float(tr["soft"]["net"] or 0.0)
    hard_net = float(tr["hard"]["net"] or 0.0)
    lcl_net  = float(tr["lcl"]["net"] or 0.0)
    mae_atr  = round2((tr["entry"] - tr["lowest_ltp"]) / h_atr)
    mfe_atr  = round2((tr["highest_ltp"] - tr["entry"]) / h_atr)

    ml_row = [
        *[feats[col] for col in ML_FEATURE_COLS[:-10]],
        soft_net, hard_net, lcl_net,
        tr["soft"]["exit_reason"], tr["hard"]["exit_reason"], tr["lcl"]["exit_reason"],
        mae_atr, mfe_atr, int(hard_net > 0), int(lcl_net > 0)
    ]
    with open(ML_CSV, "a", newline="") as f:
        csv.writer(f).writerow(ml_row)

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

    # MAE and MFE share one window: the life of the hard leg
    if tr["hard"]["active"]:
        tr["highest_ltp"] = max(tr["highest_ltp"], ltp)
        tr["lowest_ltp"] = min(tr["lowest_ltp"], ltp)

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
                finish_leg(tr, leg, f"{leg.upper()}_SL_HIT", ltp)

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
            finish_leg(tr, "lcl", "LCL_SL_HIT", ltp)

    if all(not tr[l]["active"] for l in LEGS):
        close_trade_registry(trade_key)

# ============================================================
# PROCESSING LOOPS
# ============================================================
def scanner_loop():
    while True:
        current_time_str = hm()

        if current_time_str >= FORCE_EXIT:
            for trade_key in list(trades.keys()):
                with lock:
                    tr = trades[trade_key]
                    ltp = float(market_state.get(tr["token"], {}).get("ltp", tr["entry"]))
                    for l in LEGS:
                        finish_leg(tr, l, "EOD_FORCE", ltp)
                close_trade_registry(trade_key)
            log("Market close threshold met. Bot offline.")
            send_telegram("🛑 tickORB EOD exit. Offline.", sync=True)
            time.sleep(2.0)
            os._exit(0)

        with spot_lock:
            spot_ltp = float(market_state_spot.get(SPOT_TOKEN, {}).get("ltp", 0.0))

        for strat_name, cfg in STRATEGIES.items():
            st = strategy_state[strat_name]

            if not st["initialized"]:
                if "06:00" <= current_time_str < cfg["mark_time"]:
                    continue
                orb = build_orb_from_stream(cfg["candles"])
                if orb:
                    st["orb_high"] = orb["high"]
                    st["orb_low"] = orb["low"]
                    st["spot_gap"] = orb["gap"]
                    st["initialized"] = True
                    log(f"🎯 <b>{strat_name}</b> H:{orb['high']} | L:{orb['low']} | Gap:{orb['gap']}", notify=True)
                continue

            if current_time_str >= ENTRY_END or spot_ltp == 0.0:
                continue

            # Re-arm only after Spot returns inside the ORB range
            if st["orb_low"] <= spot_ltp <= st["orb_high"]:
                st["rearmed_in_range"] = True

            with lock:
                has_active_trade = any(tr["strategy"] == strat_name for tr in trades.values())

            if not has_active_trade and st["rearmed_in_range"] and (not ONE_TRADE_LIMIT or not st["trade_done_today"]):
                if spot_ltp > st["orb_high"]:
                    target_tk = get_contract_closest_to_100("C")
                    open_trade(strat_name, target_tk, "CALL")
                elif spot_ltp < st["orb_low"]:
                    target_tk = get_contract_closest_to_100("P")
                    open_trade(strat_name, target_tk, "PUT")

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
    if now().weekday() >= 5:
        print("Weekend: tickORB will not trade or log. Exiting.", flush=True)
        return
    init_csv()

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
    send_telegram("✅ tickORB active (920 / 925 / 930 + OB/POC Logger)", sync=True)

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
