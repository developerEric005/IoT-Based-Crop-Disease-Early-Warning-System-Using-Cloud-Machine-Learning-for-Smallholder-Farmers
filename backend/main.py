"""Crop disease monitoring backend (FastAPI).

Data in : POST /readings, POST /readings/batch (HTTP, needs x-api-key) and an MQTT subscriber
Data out: GET /readings, /latest, /predict, /summary, /metrics, and the dashboard at /
Storage : SQL database through SQLAlchemy. Set DATABASE_URL for hosted Postgres (Neon);
          without it, a local SQLite file is used.
"""
import json
import math
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel
from sqlalchemy import (BigInteger, Column, Float, Integer, MetaData, String, Table,
                        UniqueConstraint, create_engine, desc, insert, select)
from sqlalchemy.exc import IntegrityError

BASE = Path(__file__).parent
MODEL_PATH = os.getenv("MODEL_PATH", str(BASE / "disease_model.joblib"))
API_KEY = os.getenv("API_KEY", "change-me")
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "greenhouse/readings")
MIN_EPOCH = 1_700_000_000  # device timestamps below this mean "clock not synced"

DISEASES = ["late_blight", "early_blight", "powdery_mildew", "gray_mold", "root_rot"]
NAMES = {"late_blight": "Late blight", "early_blight": "Early blight",
         "powdery_mildew": "Powdery mildew", "gray_mold": "Gray mold", "root_rot": "Root rot"}
ACTIONS = {
    "late_blight": "Improve airflow, avoid wetting leaves, and consider a protective fungicide.",
    "early_blight": "Remove lower infected leaves and avoid overhead watering.",
    "powdery_mildew": "Space plants for airflow and remove affected leaves early.",
    "gray_mold": "Ventilate and remove dead or damaged plant parts.",
    "root_rot": "Reduce watering and make sure the soil drains well.",
}
STATS = {"duplicates": 0, "rejected": 0}  # since the server last started

# ---------------------------------------------------------------- database
db_url = os.getenv("DATABASE_URL", "")
if db_url.startswith("postgres://"):
    db_url = db_url.replace("postgres://", "postgresql+psycopg2://", 1)
elif db_url.startswith("postgresql://"):
    db_url = db_url.replace("postgresql://", "postgresql+psycopg2://", 1)
if not db_url:
    db_url = "sqlite:///" + os.getenv("DB_PATH", str(BASE / "readings.db"))
engine = create_engine(db_url, pool_pre_ping=True,
                       connect_args={"check_same_thread": False} if db_url.startswith("sqlite") else {})

md = MetaData()
readings = Table(
    "sensor_readings", md,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("ts", String(32), index=True),        # when it was measured (device clock if valid)
    Column("recv", String(32)),                   # when the server received it
    Column("dev_ts", BigInteger),                 # device epoch seconds (for de-duplication)
    Column("seq", Integer),                       # device wake counter (for loss estimate)
    Column("temp", Float), Column("hum", Float), Column("soil", Float),
    Column("device_id", String(40)), Column("source", String(8)),
    Column("rssi", Integer), Column("heap", Integer), Column("awake_ms", Integer),
    Column("http_ms", Integer), Column("buffered", Integer), Column("latency_s", Float),
    UniqueConstraint("device_id", "dev_ts", name="uq_device_ts"),
)


class Reading(BaseModel):
    temp: float
    hum: float
    soil: float
    device_id: str = "esp32-1"
    ts: Optional[int] = None
    seq: Optional[int] = None
    chk: Optional[int] = None
    rssi: Optional[int] = None
    heap: Optional[int] = None
    awake_ms: Optional[int] = None
    http_ms: Optional[int] = None
    buffered: Optional[int] = None


class Batch(BaseModel):
    readings: list[Reading]


def validate(r: Reading):
    if not all(math.isfinite(v) for v in (r.temp, r.hum, r.soil)):
        raise ValueError("non-finite value")
    if not (-40 <= r.temp <= 85 and 0 <= r.hum <= 100 and 0 <= r.soil <= 100):
        raise ValueError("value out of sensor range")
    if r.chk is not None and r.chk != (round(r.temp * 10) + round(r.hum * 10) + round(r.soil)) % 65536:
        raise ValueError("checksum mismatch")


def save(r: Reading, source: str) -> bool:
    """Returns True if stored, False if it was a duplicate. Raises ValueError if invalid."""
    validate(r)
    now = datetime.now(timezone.utc)
    dev = r.ts if r.ts and r.ts > MIN_EPOCH else None
    when = datetime.fromtimestamp(dev, timezone.utc) if dev else now
    row = dict(ts=when.isoformat(timespec="seconds"), recv=now.isoformat(timespec="seconds"),
               dev_ts=dev, seq=r.seq, temp=r.temp, hum=r.hum, soil=r.soil, device_id=r.device_id,
               source=source, rssi=r.rssi, heap=r.heap, awake_ms=r.awake_ms, http_ms=r.http_ms,
               buffered=r.buffered, latency_s=round((now - when).total_seconds(), 1) if dev else None)
    try:
        with engine.begin() as con:
            con.execute(insert(readings), row)
        return True
    except IntegrityError:
        STATS["duplicates"] += 1
        return False


# ------------------------------------------------------------------- model
bundle = None


def load_model():
    global bundle
    try:
        import joblib
        bundle = joblib.load(MODEL_PATH)
        print("Loaded model from", MODEL_PATH)
    except Exception as e:
        bundle = None
        print("No trained model loaded, using rule-based fallback:", e)


def trap(x, a, b, c, d):
    return max(0.0, min((x - a) / (b - a + 1e-9), (d - x) / (d - c + 1e-9), 1.0))


def rule_scores(t, h, s):
    """Same condition ranges used to label the training data."""
    return {
        "late_blight": trap(t, 6, 12, 22, 27) * trap(h, 80, 92, 100, 101) * trap(s, 30, 50, 100, 101),
        "early_blight": trap(t, 20, 24, 29, 34) * trap(h, 65, 80, 100, 101),
        "powdery_mildew": trap(t, 15, 20, 28, 33) * trap(h, 45, 60, 85, 95),
        "gray_mold": trap(t, 8, 15, 22, 27) * trap(h, 80, 90, 100, 101),
        "root_rot": trap(s, 60, 75, 100, 101) * trap(t, 10, 18, 30, 35),
    }


def risk_batch(rows):
    """Risk percentage per disease for a list of readings (one model call for all)."""
    if bundle is not None:
        import pandas as pd
        X = pd.DataFrame([[r["temp"], r["hum"], r["soil"]] for r in rows], columns=bundle["features"])
        pr = bundle["model"].predict_proba(X)
        return [{d: round(float(pr[i][j][1]) * 100, 1) if pr[i].shape[1] == 2 else 0.0
                 for i, d in enumerate(bundle["diseases"])} for j in range(len(rows))]
    return [{d: round(v * 100, 1) for d, v in rule_scores(r["temp"], r["hum"], r["soil"]).items()}
            for r in rows]


def explain(d, t, h, s, pct):
    if pct < 30:
        return "Current conditions are not favourable for this disease."
    return {
        "late_blight": f"Cool ({t:.0f}°C) and very humid ({h:.0f}%) conditions favour late blight.",
        "early_blight": f"Warm ({t:.0f}°C) and humid ({h:.0f}%) conditions favour early blight.",
        "powdery_mildew": f"Warm ({t:.0f}°C) air with moderate humidity ({h:.0f}%) favours powdery mildew.",
        "gray_mold": f"Cool ({t:.0f}°C) and very humid ({h:.0f}%) air favours gray mold.",
        "root_rot": f"Soil moisture is high ({s:.0f}%), which favours root rot.",
    }[d]


def level(pct):
    return "high" if pct >= 60 else "medium" if pct >= 30 else "low"


# --------------------------------------------------------------------- MQTT
def start_mqtt():
    host = os.getenv("MQTT_HOST")
    if not host:
        print("MQTT_HOST not set: MQTT subscriber disabled")
        return None
    import paho.mqtt.client as mqtt
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if os.getenv("MQTT_USER"):
        client.username_pw_set(os.getenv("MQTT_USER"), os.getenv("MQTT_PASS", ""))
    port = int(os.getenv("MQTT_PORT", "1883"))
    if port == 8883:
        client.tls_set()

    def on_connect(c, userdata, flags, reason_code, properties=None):
        print("MQTT connected:", reason_code)
        c.subscribe(MQTT_TOPIC, qos=1)

    def on_message(c, userdata, msg):
        try:
            save(Reading(**json.loads(msg.payload)), "mqtt")
        except Exception as e:
            STATS["rejected"] += 1
            print("Bad MQTT message ignored:", e)

    client.on_connect, client.on_message = on_connect, on_message
    client.connect_async(host, port, 60)
    client.loop_start()
    return client


@asynccontextmanager
async def lifespan(app: FastAPI):
    md.create_all(engine)
    load_model()
    mqtt_client = start_mqtt()
    yield
    if mqtt_client:
        mqtt_client.loop_stop()


app = FastAPI(title="Crop Disease Monitor", lifespan=lifespan)

# ----------------------------------------------------------------- security
security = HTTPBasic(auto_error=False)


def dashboard_auth(creds: Optional[HTTPBasicCredentials] = Depends(security)):
    """Simple login for the dashboard. Active only if DASH_PASS is set."""
    password = os.getenv("DASH_PASS")
    if not password:
        return
    user = os.getenv("DASH_USER", "farmer")
    ok = (creds is not None and secrets.compare_digest(creds.username, user)
          and secrets.compare_digest(creds.password, password))
    if not ok:
        raise HTTPException(401, "Login required", headers={"WWW-Authenticate": "Basic"})


def check_key(key: str):
    if not secrets.compare_digest(key, API_KEY):
        raise HTTPException(401, "Invalid API key")


# ---------------------------------------------------------------- endpoints
@app.get("/health")
def health():
    return {"status": "ok", "model": bundle is not None, "database": engine.dialect.name}


@app.post("/readings", status_code=201)
def post_reading(r: Reading, x_api_key: str = Header(default="")):
    check_key(x_api_key)
    try:
        stored = save(r, "http")
    except ValueError as e:
        STATS["rejected"] += 1
        raise HTTPException(422, str(e))
    return {"saved": stored, "duplicate": not stored}


@app.post("/readings/batch", status_code=201)
def post_batch(b: Batch, x_api_key: str = Header(default="")):
    """Used by the ESP32 to upload readings it stored while offline."""
    check_key(x_api_key)
    out = {"saved": 0, "duplicates": 0, "rejected": 0}
    for r in b.readings[:200]:
        try:
            out["saved" if save(r, "http") else "duplicates"] += 1
        except ValueError:
            STATS["rejected"] += 1
            out["rejected"] += 1
    return out


def row_dicts(rows):
    return [dict(r._mapping) for r in rows]


@app.get("/readings", dependencies=[Depends(dashboard_auth)])
def get_readings(limit: int = Query(100, ge=1, le=1000)):
    with engine.connect() as con:
        rows = con.execute(select(readings).order_by(desc(readings.c.ts), desc(readings.c.id)).limit(limit))
        return list(reversed(row_dicts(rows)))


def newest():
    with engine.connect() as con:
        row = con.execute(select(readings).order_by(desc(readings.c.ts), desc(readings.c.id)).limit(1)).first()
    if row is None:
        raise HTTPException(404, "No readings yet")
    return dict(row._mapping)


@app.get("/latest", dependencies=[Depends(dashboard_auth)])
def get_latest():
    return newest()


@app.get("/predict", dependencies=[Depends(dashboard_auth)])
def predict():
    r = newest()
    t, h, s = r["temp"], r["hum"], r["soil"]
    pct = risk_batch([r])[0]
    risks = [{"disease": d, "name": NAMES[d], "percent": pct[d], "level": level(pct[d]),
              "why": explain(d, t, h, s, pct[d]), "action": ACTIONS[d] if pct[d] >= 30 else ""}
             for d in DISEASES if d in pct]
    risks.sort(key=lambda x: x["percent"], reverse=True)
    return {"reading": r, "source": "model" if bundle else "rules", "risks": risks}


@app.get("/summary", dependencies=[Depends(dashboard_auth)])
def summary(hours: int = Query(24, ge=1, le=168)):
    """Cloud processing: statistics, hourly averages and average disease risk."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat(timespec="seconds")
    with engine.connect() as con:
        rows = row_dicts(con.execute(select(readings).where(readings.c.ts >= cutoff).order_by(readings.c.ts)))
    if not rows:
        raise HTTPException(404, "No readings in this period")

    def stat(k):
        v = [r[k] for r in rows]
        return {"min": round(min(v), 1), "avg": round(sum(v) / len(v), 1), "max": round(max(v), 1)}

    risks = risk_batch(rows)
    keys = list(risks[0])
    hourly = {}
    for r in rows:
        hourly.setdefault(r["ts"][:13], []).append(r)
    return {
        "hours": hours, "count": len(rows),
        "temp": stat("temp"), "hum": stat("hum"), "soil": stat("soil"),
        "avg_risk": {d: round(sum(x[d] for x in risks) / len(risks), 1) for d in keys},
        "peak_risk": {d: max(x[d] for x in risks) for d in keys},
        "high_risk_readings": sum(1 for x in risks if max(x.values()) >= 60),
        "hourly": [{"hour": h + ":00", "n": len(v),
                    "temp": round(sum(r["temp"] for r in v) / len(v), 1),
                    "hum": round(sum(r["hum"] for r in v) / len(v), 1),
                    "soil": round(sum(r["soil"] for r in v) / len(v), 1)} for h, v in sorted(hourly.items())],
    }


@app.get("/metrics", dependencies=[Depends(dashboard_auth)])
def metrics():
    """Evidence for the evaluation: delivery, delay, buffering, device resources."""
    with engine.connect() as con:
        rows = row_dicts(con.execute(select(readings).order_by(readings.c.ts)))
    avg = lambda v: round(sum(v) / len(v), 1) if v else None
    out = {"total_readings": len(rows), "duplicates_dropped": STATS["duplicates"],
           "rejected_invalid": STATS["rejected"],
           "by_source": {s: sum(1 for r in rows if r["source"] == s) for s in ("mqtt", "http")}}
    lat = {s: [r["latency_s"] for r in rows if r["source"] == s and r["latency_s"] is not None] for s in ("mqtt", "http")}
    out["latency_avg_s"] = avg([x for v in lat.values() for x in v])
    out["latency_avg_s_by_source"] = {s: avg(v) for s, v in lat.items()}
    # delivery ratio: sequence numbers since the device's last reset
    seqs = [r["seq"] for r in rows if r["seq"] is not None]
    start = 0
    for i in range(1, len(seqs)):
        if seqs[i] < seqs[i - 1]:
            start = i
    run = seqs[start:]
    if run:
        expected = max(run) - min(run) + 1
        out.update(received=len(set(run)), expected=expected, delivery_pct=round(100 * len(set(run)) / expected, 1))
    else:
        out.update(received=0, expected=0, delivery_pct=None)
    out["buffered_readings"] = sum(1 for r in rows if (r["buffered"] or 0) > 0 or (r["latency_s"] or 0) > 90)
    out["rssi_avg_dbm"] = avg([r["rssi"] for r in rows if r["rssi"]])
    out["free_heap_avg_bytes"] = avg([r["heap"] for r in rows if r["heap"]])
    out["device_awake_avg_ms"] = avg([r["awake_ms"] for r in rows if r["awake_ms"]])
    out["http_round_trip_avg_ms"] = avg([r["http_ms"] for r in rows if r["http_ms"]])
    return out


@app.get("/", dependencies=[Depends(dashboard_auth)])
def dashboard():
    return FileResponse(BASE / "static" / "index.html")