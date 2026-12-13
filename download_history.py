import os
import zmq
import requests
import pandas as pd
import numpy as np
from datetime import datetime

CSV_FILE = "trade_logs/ml_1m_data.csv"
DAYS_BACK = 3

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID   = str(os.getenv("TG_CHAT_ID", ""))

ctx = zmq.Context()
req = ctx.socket(zmq.REQ)
req.connect("tcp://127.0.0.1:5556")
req.setsockopt(zmq.RCVTIMEO, 15000)

def send_tg(text):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT_ID, "text": text},
            proxies={"http": None, "https": None},
            timeout=15
        )
    except Exception:
        pass

def ask_master(payload):
    req.send_json(payload)
    return req.recv_json()

def calc_rsi(series, period=5):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1/period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1/period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return (100 - (100 / (1 + rs))).fillna(0)

def calc_atr(df, period=14):
    prev_close = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs()
    ], axis=1).max(axis=1)
    return tr.rolling(period).mean().fillna(0)

def main():
    os.makedirs("trade_logs", exist_ok=True)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Starting 1m history download...")

    # 1. Fetch Spot 1m candles
    spot_res = ask_master({"cmd": "GET_1M_HISTORY", "exchange": "NSE", "token": "26000", "days": DAYS_BACK})
    if not spot_res.get("data"):
        print("Failed to fetch Spot 1m history.")
        return

    spot_df = pd.DataFrame(spot_res["data"])
    spot_df["timestamp"] = pd.to_datetime(spot_df["time"], format="%d-%m-%Y %H:%M:%S")
    spot_df["spot_ltp"] = spot_df["close"]
    spot_df["spot_rsi5"] = calc_rsi(spot_df["close"], 5).round(2)
    spot_df["spot_ema_spread"] = (
        spot_df["close"].ewm(span=9, adjust=False).mean() -
        spot_df["close"].ewm(span=20, adjust=False).mean()
    ).round(2)
    spot_clean = spot_df[["timestamp", "spot_ltp", "spot_rsi5", "spot_ema_spread"]]

    # 2. Fetch all subscribed option symbols
    symbols = ask_master({"cmd": "GET_SYMBOLS"}).get("symbols", [])
    all_frames = []

    for sym in symbols:
        res = ask_master({"cmd": "GET_1M_HISTORY", "exchange": sym["exch"], "token": sym["token"], "days": DAYS_BACK})
        data = res.get("data")
        if not data:
            continue

        df = pd.DataFrame(data)
        df["timestamp"] = pd.to_datetime(df["time"], format="%d-%m-%Y %H:%M:%S")
        df["minute_of_day"] = df["timestamp"].dt.hour * 60 + df["timestamp"].dt.minute
        df["token"] = sym["token"]
        df["symbol"] = sym["tsym"]
        df["opt_type"] = "CE" if sym["opt_type"] == "C" else "PE"

        # Indicators matching masterbotauto.py
        df["live_rsi"] = calc_rsi(df["close"], 5).round(2)
        df["prev_rsi"] = df["live_rsi"].shift(1).fillna(0)
        df["ema_spread"] = (
            df["close"].ewm(span=9, adjust=False).mean() -
            df["close"].ewm(span=20, adjust=False).mean()
        ).round(2)
        df["atr"] = calc_atr(df, 14).round(2)

        # Daily reset VWAP
        df["date"] = df["timestamp"].dt.date
        tp = (df["high"] + df["low"] + df["close"]) / 3
        df["pv"] = tp * df["volume"]
        cum_pv = df.groupby("date")["pv"].cumsum()
        cum_v = df.groupby("date")["volume"].cumsum().replace(0, np.nan)
        vwap = (cum_pv / cum_v).ffill().fillna(df["close"])
        df["dist_vwap"] = (df["close"] - vwap).round(2)

        merged = pd.merge(df, spot_clean, on="timestamp", how="inner")
        cols = [
            "timestamp", "minute_of_day", "token", "symbol", "opt_type",
            "open", "high", "low", "close", "volume",
            "prev_rsi", "live_rsi", "ema_spread", "atr", "dist_vwap",
            "spot_ltp", "spot_rsi5", "spot_ema_spread"
        ]
        all_frames.append(merged[cols])

    if not all_frames:
        print("No option history downloaded.")
        return

    new_df = pd.concat(all_frames, ignore_index=True)
    new_df["timestamp"] = new_df["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # 3. Append & deduplicate
    if os.path.exists(CSV_FILE) and os.path.getsize(CSV_FILE) > 0:
        old_df = pd.read_csv(CSV_FILE, dtype={"token": str})
        combined = pd.concat([old_df, new_df], ignore_index=True)
        combined.drop_duplicates(subset=["timestamp", "token"], keep="last", inplace=True)
    else:
        combined = new_df

    combined.sort_values(["timestamp", "symbol"], inplace=True)
    combined.to_csv(CSV_FILE, index=False)

    msg = f"✅ 1m history download complete: {len(combined)} total rows saved to {CSV_FILE}."
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")
    send_tg(msg)

if __name__ == "__main__":
    main()
