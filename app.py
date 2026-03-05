#!/usr/bin/env python3
from datetime import datetime, timedelta
from flask import Flask, render_template, request, jsonify
import pandas as pd
import os
import json
import subprocess
import threading
import time

import config
import rfid_pull    # your helper that returns (df, csv_path)

app = Flask(__name__, template_folder="templates")

WALMART_ROOT = "/home/rfid/walmart-MQTT-main"
DATA_GET_SCRIPT = os.path.join(WALMART_ROOT, "script", "data_get.py")
DATA_GET_CWD = os.path.join(WALMART_ROOT, "script")
DATA_STATE_DIR = os.path.join(WALMART_ROOT, "script", "data")
SESSION_META_FILE = os.path.join(DATA_STATE_DIR, "last_session_meta.json")
SESSION_START_FILE = os.path.join(DATA_STATE_DIR, "last_start_time.txt")
DATA_EXPORT_LOG = "/tmp/data_get_export.log"

_data_export_lock = threading.Lock()
_data_export_running = False

# ---------- helpers ----------
def _fetch_window_df():
    """Call your rfid_pull helper and return a DataFrame."""
    res = rfid_pull.fetch_rfid_window()
    return res[0] if isinstance(res, tuple) else res

def _find_antenna_col(df: pd.DataFrame) -> str | None:
    """Find the antenna column with many common variants."""
    candidates = [
        "antenna", "Antenna", "antennaPort", "antenna_port",
        "ant", "readerAntenna", "ReaderAntenna",
        "antennaNumber", "AntennaNumber", "antennaNo", "antenna_id",
    ]
    for c in candidates:
        if c in df.columns:
            return c
    # Fallback: heuristic—look for a mostly small-integer column (1..64)
    for c in df.columns:
        s = pd.to_numeric(df[c], errors="coerce")
        if s.notna().sum() == 0:
            continue
        # share of values that are integers within a typical antenna range
        valid = s.dropna()
        ok = ((valid % 1 == 0) & (valid.between(1, 64))).mean()
        if ok > 0.7:
            return c
    return None

def _pick_time_series(df: pd.DataFrame):
    """Pick a timestamp-like column and return a pandas datetime Series (or None)."""
    time_candidates = [
        "_time", "time", "timestamp", "Timestamp",
        "unix_ts", "FirstSeen", "created_at", "ts"
    ]
    for c in time_candidates:
        if c in df.columns:
            ts = pd.to_datetime(df[c], errors="coerce", unit=None)
            if ts.notna().any():
                return ts
    return None

def _save_data_session(store_number: str, lane_number: str):
    os.makedirs(DATA_STATE_DIR, exist_ok=True)
    start_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "start_time": start_str,
        "store_number": store_number,
        "lane_number": lane_number,
    }
    with open(SESSION_META_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    with open(SESSION_START_FILE, "w", encoding="utf-8") as f:
        f.write(start_str)

def _run_data_export_stop():
    global _data_export_running
    try:
        proc = subprocess.run(
            ["python3", DATA_GET_SCRIPT],
            input="2\n0\n",
            text=True,
            capture_output=True,
            cwd=DATA_GET_CWD,
        )
        with open(DATA_EXPORT_LOG, "a", encoding="utf-8") as log_file:
            log_file.write(f"\n[{time.ctime()}] data_get STOP export run\n")
            log_file.write(f"Return code: {proc.returncode}\n")
            if proc.stdout:
                log_file.write(f"STDOUT:\n{proc.stdout}\n")
            if proc.stderr:
                log_file.write(f"STDERR:\n{proc.stderr}\n")
    finally:
        with _data_export_lock:
            _data_export_running = False

# ---------- routes ----------
@app.get("/")
def home():
    thresholds = getattr(config, "THRESHOLDS", {})
    thresholds = {int(k): float(v) for k, v in thresholds.items()}
    return render_template(
        "index.html",
        expected_ants=list(getattr(config, "EXPECTED_ANTENNAS", [1,2,3,4])),
        per_ant_seconds=int(getattr(config, "PER_ANT_SECONDS", 30)),
        thresholds=thresholds
    )

@app.post("/scan_antenna")
def scan_antenna():
    """Return last <seconds> window metrics for a single antenna (STRICT filter)."""
    try:
        payload = request.get_json(force=True) or {}
        ant = int(payload.get("antenna"))
        secs = int(payload.get("seconds", getattr(config, "PER_ANT_SECONDS", 30)))
    except Exception:
        return jsonify(ok=False, msg="Bad request body"), 400

    try:
        df = _fetch_window_df()
    except Exception as e:
        return jsonify(ok=False, msg=f"RFID pull failed: {e}"), 500

    # Empty/None -> zeroes
    if df is None or isinstance(df, type(...)) or df.empty:
        return jsonify(ok=True, antenna=ant, seconds=secs,
                       count=0, rate=0.0, window_start="", window_end="")

    df = df.copy()

    # ---- find and normalize the antenna column
    ant_col = _find_antenna_col(df)
    if not ant_col:
        # No antenna column found -> cannot filter, return zeros with message
        return jsonify(ok=True, antenna=ant, seconds=secs,
                       count=0, rate=0.0, window_start="", window_end="",
                       note="antenna column not found"), 200

    df[ant_col] = pd.to_numeric(df[ant_col], errors="coerce").astype("Int64")

    # ---- trim to last N seconds if a time column exists
    ts = _pick_time_series(df)
    if ts is not None and ts.notna().any():
        tmax = ts.max()
        cutoff = tmax - timedelta(seconds=secs)
        mask = ts > cutoff
        df = df.loc[mask].copy()
        wstart = (ts[mask].min() if mask.any() else tmax - timedelta(seconds=secs))
        wend   = tmax
        wstart_s = "" if pd.isna(wstart) else wstart.strftime("%Y-%m-%d %H:%M:%S")
        wend_s   = "" if pd.isna(wend)   else wend.strftime("%Y-%m-%d %H:%M:%S")
    else:
        # No time -> we still filter antenna; window strings empty
        wstart_s = ""
        wend_s   = ""

    # ---- STRICT antenna filter
    df_ant = df[df[ant_col] == ant]

    count = int(df_ant.shape[0])
    rate  = float(count) / max(1, secs)

    return jsonify(ok=True, antenna=ant, seconds=secs,
                   count=count, rate=rate,
                   window_start=wstart_s, window_end=wend_s)

@app.post("/data_session/start")
def start_data_session():
    payload = request.get_json(silent=True) or {}
    store_number = str(payload.get("store_number", "")).strip()
    lane_number = str(payload.get("lane_number", "")).strip()

    if not store_number or not lane_number:
        return jsonify(success=False, message="Store number and lane number are required."), 400

    try:
        _save_data_session(store_number, lane_number)
        return jsonify(success=True, message=f"Session started for Store {store_number}, Lane {lane_number}.")
    except Exception as e:
        return jsonify(success=False, message=f"Failed to save session: {e}"), 500

@app.post("/data_session/stop")
def stop_data_session():
    global _data_export_running

    if not os.path.isfile(DATA_GET_SCRIPT):
        return jsonify(success=False, message=f"Missing script: {DATA_GET_SCRIPT}"), 500
    if not os.path.isfile(SESSION_META_FILE):
        return jsonify(success=False, message="No session metadata found. Start a session first."), 400

    with _data_export_lock:
        if _data_export_running:
            return jsonify(success=False, message="Export already running."), 409
        _data_export_running = True

    t = threading.Thread(target=_run_data_export_stop, daemon=True)
    t.start()
    return jsonify(success=True, message="Stop requested. CSV export started in background.")

if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000, threaded=True)
