"""Crop disease monitoring backend (FastAPI).

- POST /readings   : ESP32 sends a reading by HTTP (needs x-api-key header)
- MQTT subscriber  : receives readings published to HiveMQ
- GET  /readings   : history        GET /latest : newest reading
- GET  /predict    : disease risk (%) for the newest reading
- GET  /           : farmer dashboard (static/index.html)
"""
import json
import math
import os
import secrets
import sqlite3
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel

BASE = Path(__file__).parent
DB_PATH = os.getenv("DB_PATH", str(BASE / "readings.db"))
MODEL_PATH = os.getenv("MODEL_PATH", str(BASE / "disease_model.joblib"))
API_KEY = os.getenv("API_KEY", "change-me")
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "greenhouse/readings")

DISEASES = ["late_blight", "early_blight", "powdery_mildew", "gray_mold", "root_rot"]
NAMES = {
    "late_blight": "Late blight",
    "early_blight": "Early blight",
    "powdery_mildew": "Powdery mildew",
    "gray_mold": "Gray mold",
    "root_rot": "Root rot",
}
ACTIONS = {
    "late_blight": "Improve airflow, avoid wetting leaves, and consider a protective fungicide.",
    "early_blight": "Remove lower infected leaves and avoid overhead watering.",
    "powdery_mildew": "Space plants for airflow and remove affected leaves early.",
    "gray_mold": "Ventilate and remove dead or damaged plant parts.",
    "root_rot": "Reduce watering and make sure the soil drains well.",
}

# ---------------------------------------------------------------- database
SCHEMA = """CREATE TABLE IF NOT EXISTS readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL, temp REAL, hum REAL, soil REAL,
    device_id TEXT, source TEXT)"""


@contextmanager
def db():
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    try:
        yield con
        con.commit()
    finally:
        con.close()


class Reading(BaseModel):
    temp: float
    hum: float
    soil: float
    device_id: str = "esp32-1"


def save(r: Reading, source: str):
    if not all(math.isfinite(v) for v in (r.temp, r.hum, r.soil)):
        raise ValueError("non-finite value")
    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with db() as con:
        con.execute(
            "INSERT INTO readings (ts, temp, hum, soil, device_id, source) VALUES (?,?,?,?,?,?)",
            (ts, r.temp, r.hum, r.soil, r.device_id, source),
        )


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


def risk_percent(t, h, s):
    if bundle is not None:
        import pandas as pd

        row = pd.DataFrame([[t, h, s]], columns=bundle["features"])
        pr = bundle["model"].predict_proba(row)
        out = {
            d: round(float(pr[i][0][1]) * 100, 1) if pr[i].shape[1] == 2 else 0.0
            for i, d in enumerate(bundle["diseases"])
        }
        return out, "model"
    return {d: round(v * 100, 1) for d, v in rule_scores(t, h, s).items()}, "rules"


def explain(d, t, h, s, pct):
    if pct < 30:
        return "Current conditions are not favourable for this disease."
    why = {
        "late_blight": f"Cool ({t:.0f}°C) and very humid ({h:.0f}%) conditions favour late blight.",
        "early_blight": f"Warm ({t:.0f}°C) and humid ({h:.0f}%) conditions favour early blight.",
        "powdery_mildew": f"Warm ({t:.0f}°C) air with moderate humidity ({h:.0f}%) favours powdery mildew.",
        "gray_mold": f"Cool ({t:.0f}°C) and very humid ({h:.0f}%) air favours gray mold.",
        "root_rot": f"Soil moisture is high ({s:.0f}%), which favours root rot.",
    }
    return why[d]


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
    port = int(os.getenv("MQTT_PORT", "8883"))
    if port == 8883:
        client.tls_set()

    def on_connect(c, userdata, flags, reason_code, properties=None):
        print("MQTT connected:", reason_code)
        c.subscribe(MQTT_TOPIC)

    def on_message(c, userdata, msg):
        try:
            save(Reading(**json.loads(msg.payload)), "mqtt")
        except Exception as e:
            print("Bad MQTT message ignored:", e)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(host, port, 60)
    client.loop_start()
    return client


@asynccontextmanager
async def lifespan(app: FastAPI):
    with db() as con:
        con.execute(SCHEMA)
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
    ok = (
        creds is not None
        and secrets.compare_digest(creds.username, user)
        and secrets.compare_digest(creds.password, password)
    )
    if not ok:
        raise HTTPException(401, "Login required", headers={"WWW-Authenticate": "Basic"})


# ---------------------------------------------------------------- endpoints
@app.get("/health")
def health():
    return {"status": "ok", "model": bundle is not None}


@app.post("/readings", status_code=201)
def post_reading(r: Reading, x_api_key: str = Header(default="")):
    if not secrets.compare_digest(x_api_key, API_KEY):
        raise HTTPException(401, "Invalid API key")
    try:
        save(r, "http")
    except ValueError as e:
        raise HTTPException(422, str(e))
    return {"saved": True}


@app.get("/readings", dependencies=[Depends(dashboard_auth)])
def get_readings(limit: int = Query(100, ge=1, le=1000)):
    with db() as con:
        rows = con.execute("SELECT * FROM readings ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(r) for r in reversed(rows)]


def newest():
    with db() as con:
        row = con.execute("SELECT * FROM readings ORDER BY id DESC LIMIT 1").fetchone()
    if row is None:
        raise HTTPException(404, "No readings yet")
    return dict(row)


@app.get("/latest", dependencies=[Depends(dashboard_auth)])
def get_latest():
    return newest()


@app.get("/predict", dependencies=[Depends(dashboard_auth)])
def predict():
    r = newest()
    t, h, s = r["temp"], r["hum"], r["soil"]
    pct, source = risk_percent(t, h, s)
    risks = [
        {
            "disease": d,
            "name": NAMES[d],
            "percent": pct[d],
            "level": level(pct[d]),
            "why": explain(d, t, h, s, pct[d]),
            "action": ACTIONS[d] if pct[d] >= 30 else "",
        }
        for d in DISEASES
    ]
    risks.sort(key=lambda x: x["percent"], reverse=True)
    return {"reading": r, "source": source, "risks": risks}


@app.get("/", dependencies=[Depends(dashboard_auth)])
def dashboard():
    return FileResponse(BASE / "static" / "index.html")
