import os
import sys
import time
import subprocess
import requests
from datetime import datetime

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID   = str(os.getenv("TG_CHAT_ID", ""))
EOD_TIME     = "1450"  # 2:50 PM IST

BOTS = {
    "master":     {"script": "masterbotauto.py",    "quiet": False},
    "history":    {"script": "download_history.py", "quiet": False},
    "datalogger": {"script": "datalogger.py",       "quiet": False},
    "orb":        {"script": "orb.py",              "quiet": False},
    "tickorb":    {"script": "tickORB.py",          "quiet": False},
}

procs = {}

# ---------------- PROCESS CONTROLS ----------------
def is_running(name):
    p = procs.get(name)
    return p is not None and p.poll() is None

def start_bot(name):
    if is_running(name):
        return False
    cfg = BOTS[name]
    out = subprocess.DEVNULL if cfg["quiet"] else None
    procs[name] = subprocess.Popen([sys.executable, cfg["script"]], stdout=out)
    return True

def stop_bot(name):
    p = procs.get(name)
    if p is None or p.poll() is not None:
        procs[name] = None
        return False
    p.terminate()
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        p.kill()
    procs[name] = None
    return True

def restart_bot(name):
    stop_bot(name)
    time.sleep(1)
    start_bot(name)

def stop_all():
    for name in reversed(list(BOTS.keys())):
        stop_bot(name)

# ---------------- TELEGRAM HELPERS ----------------
def tg_api(method, payload, timeout=15):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return {}
    try:
        url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/{method}"
        r = requests.post(url, json=payload, proxies={"http": None, "https": None}, timeout=timeout)
        return r.json()
    except Exception:
        return {}

def main_menu():
    buttons, row = [], []
    for name in BOTS:
        icon = "🟢" if is_running(name) else "🔴"
        row.append({"text": f"{icon} {name}", "callback_data": f"bot:{name}"})
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([
        {"text": "🔄 Refresh", "callback_data": "refresh"},
        {"text": "🛑 Shutdown All", "callback_data": "ask_shutdown"},
    ])
    return "<b>🎛️ Bot Control Panel</b>\nSelect a bot:", {"inline_keyboard": buttons}

def bot_menu(name):
    status = "🟢 Running" if is_running(name) else "🔴 Stopped"
    text = f"<b>⚙️ {name}</b> ({BOTS[name]['script']})\nStatus: {status}"
    markup = {"inline_keyboard": [
        [
            {"text": "🔄 Restart", "callback_data": f"act:restart:{name}"},
            {"text": "⏹️ Stop",    "callback_data": f"act:stop:{name}"},
            {"text": "▶️ Start",   "callback_data": f"act:start:{name}"},
        ],
        [{"text": "⬅️ Back", "callback_data": "refresh"}]
    ]}
    return text, markup

def show(text, markup, msg_id=None):
    payload = {"chat_id": TG_CHAT_ID, "text": text, "parse_mode": "HTML", "reply_markup": markup}
    if msg_id:
        payload["message_id"] = msg_id
        tg_api("editMessageText", payload)
    else:
        tg_api("sendMessage
