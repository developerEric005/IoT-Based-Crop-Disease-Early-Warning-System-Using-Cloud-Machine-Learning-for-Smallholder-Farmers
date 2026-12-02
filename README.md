# Crop Disease Monitoring System

ESP32 (DHT22 + soil moisture) → MQTT + HTTP → FastAPI + SQLite → disease model → phone dashboard

```
crop-disease-system/
├── esp32/esp32_firmware.ino      sensor node
└── backend/
    ├── main.py                   API, MQTT subscriber, prediction
    ├── static/index.html         farmer dashboard
    ├── requirements.txt
    └── disease_model.joblib      (you add this from the Colab notebook)
```

## 1. Run locally (test first)
```bash
cd backend
pip install -r requirements.txt
export API_KEY=change-me          # Windows PowerShell: $env:API_KEY="change-me"
uvicorn main:app --reload
```
Open http://127.0.0.1:8000. It shows "Waiting for the first sensor reading" until data arrives.
Send a test reading:
```bash
curl -X POST http://127.0.0.1:8000/readings -H "Content-Type: application/json" \
  -H "x-api-key: change-me" -d '{"temp":18,"hum":95,"soil":70}'
```

## 2. Add the trained model
Run the Colab notebook, download `disease_model.joblib`, and put it in `backend/`.
Without it, the dashboard still works using the same condition rules (it says "rule-based estimate").
Pin the same `scikit-learn` version as Colab in `requirements.txt`.

## 3. HiveMQ Cloud (MQTT broker)
1. Create a free cluster at hivemq.com, then add credentials under Access Management.
2. Note the host (`xxxx.s1.eu.hivemq.cloud`), port 8883, username, and password.

## 4. Deploy the backend on Render
1. Push the project to GitHub. On render.com create a **Web Service**, root directory `backend`.
2. Build command: `pip install -r requirements.txt`
3. Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`
4. Environment variables:

| Name | Value |
|---|---|
| `API_KEY` | a long random secret (also goes in the ESP32 code) |
| `MQTT_HOST`, `MQTT_USER`, `MQTT_PASS` | from HiveMQ (`MQTT_PORT` defaults to 8883) |
| `DASH_USER`, `DASH_PASS` | farmer login for the dashboard (login is off if `DASH_PASS` is unset) |

The farmer opens your Render link on a phone and logs in.
Note: the free tier has no permanent disk and sleeps when idle, so SQLite data resets on redeploy and the first load can be slow. Fine for a demo; use a hosted database later.

## 5. ESP32 / Wokwi
1. Open `esp32/esp32_firmware.ino`, fill in the CONFIG block (Wi-Fi, HiveMQ, your Render URL, API key).
2. Wokwi: ESP32 + DHT22 (SDA to GPIO 4) + potentiometer (SIG to GPIO 34). Add libraries `DHT sensor library` and `PubSubClient`.
3. Real hardware: calibrate `SOIL_DRY` and `SOIL_WET` with the sensor in dry air and in water.
4. MQTT sends every 10 s, HTTP every 60 s.

## Known limits (state these in your report)
- Labels for the model come from condition ranges, not recorded outbreaks, so the model is a prototype.
- TLS certificate checking is off on the ESP32 (`setInsecure`) for the demo; load the HiveMQ root certificate for production.
- MQTT and HTTP readings both get stored, so the chart may show some near-duplicate points.
