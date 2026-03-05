#!/usr/bin/env python3
"""
Utility to pull the last 5-minute RFID window (with a 2-s buffer) from InfluxDB.
Returns the DataFrame *and* saves a CSV like rfid_2025-05-29_13-40-27.csv
"""

import os, sys
from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
import pytz
from influxdb_client import InfluxDBClient

# --------------------------------------------------------------------------
# CONFIG – edit these four lines or load from your existing `config`
# --------------------------------------------------------------------------
DB_URL        = "http://localhost:8086"
DB_TOKEN      = "pkWFx6b6aGK3DwwICXqYRG0DbQIMbsorifhaMt2E35gA62CeccvSf2viJ3OE3TmiJdBXKD_pWy4tmsKtoniVRQ=="
DB_ORG        = "aub-rfid"
DB_BUCKET     = "rfid"
DB_MEASUREMENT = "test"

LOCAL_TZ   = pytz.timezone("America/Chicago")
BUFFER_SEC = 2
WINDOW_MIN = 5
COLS = ["_time","comp_id","EPC","antenna","channel","peakRSSI","phase","timestamp:eventNum"]

client = InfluxDBClient(url=DB_URL, token=DB_TOKEN, org=DB_ORG)
qapi   = client.query_api()

# --------------------------------------------------------------------------
def _to_utc_iso(local_dt: datetime) -> str:
    return LOCAL_TZ.localize(local_dt).astimezone(pytz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def _query_rows(start_local: datetime, stop_local: datetime):
    """Return list-of-dict rows from Influx."""
    s, e = _to_utc_iso(start_local), _to_utc_iso(stop_local)

    # Build ["_time","comp_id", ...] for Flux
    flux_cols = ", ".join(f'"{c}"' for c in COLS)

    flux = f"""
    from(bucket: "{DB_BUCKET}")
      |> range(start: time(v: "{s}"), stop: time(v: "{e}"))
      |> filter(fn: (r) => r["_measurement"] == "{DB_MEASUREMENT}")
      |> timeShift(duration: -5h)
      |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
      |> keep(columns: [{flux_cols}])
      |> drop(columns: ["result","table","_start","_stop"])
    """
    try:
        tables = qapi.query(org=DB_ORG, query=flux)
    except Exception as exc:
        print(f"InfluxDB error: {exc}")
        return []
    return [rec.values for tbl in tables for rec in tbl.records]

# --------------------------------------------------------------------------
def fetch_rfid_window() -> tuple[pd.DataFrame, str]:
    """Return (DataFrame, saved_csv_path).  CSV path is '' if nothing returned."""
    stop_local  = datetime.now() - timedelta(seconds=BUFFER_SEC)
    start_local = stop_local - timedelta(minutes=WINDOW_MIN)
    rows = _query_rows(start_local, stop_local)
    if not rows:
        return pd.DataFrame(), ""
    df = pd.DataFrame(rows).reindex(columns=COLS)
    out_dir = Path("data") / "quick_5min_buffer"
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / f"rfid_{stop_local.strftime('%Y-%m-%d_%H-%M-%S')}.csv"
    df.to_csv(csv_path, index=False)
    return df, str(csv_path)

