# Crop Disease Monitoring System

ESP32 (DHT22 + soil moisture) → local storage + MQTT + HTTP → FastAPI + Postgres → disease model → phone dashboard

```
esp32/esp32_firmware.ino      sensor node (averaging, local storage, recovery, deep sleep)
backend/main.py               API, MQTT subscriber, database, prediction, summary, metrics
backend/static/index.html     dashboard
backend/disease_model.joblib  trained model (from the Colab notebook)
```

## Run locally

```bash
cd backend && pip install -r requirements.txt
export API_KEY=change-me
uvicorn main:app --reload        # uses a local SQLite file when DATABASE_URL is not set
```

## Hosted database (Neon Postgres, free, no card)

1. Sign up at neon.com, create a project, and copy the connection string.
2. In Render, add the environment variable `DATABASE_URL` with that string, then save and deploy.
3. Open `/health`: it should say `"database": "postgresql"`. Data now survives redeploys.

## Environment variables (Render)

`API_KEY`, `DATABASE_URL`, `MQTT_HOST=broker.hivemq.com`, `MQTT_PORT=1883`, `MQTT_TOPIC` (same as the ESP32), `DASH_USER`, `DASH_PASS`.

## API

| Endpoint                   | Purpose                                                       |
| -------------------------- | ------------------------------------------------------------- |
| `POST /readings`           | one reading (x-api-key header)                                |
| `POST /readings/batch`     | readings recovered from the device's flash storage            |
| `GET /readings`, `/latest` | history and newest reading                                    |
| `GET /predict`             | disease risk % for the newest reading                         |
| `GET /summary`             | 24 h min/avg/max, hourly averages, average and peak risk      |
| `GET /metrics`             | delivery %, delay, duplicates, device memory, signal strength |
| `GET /docs`                | interactive API documentation (use for screenshots)           |

## How the device handles failure

- Every wake: read 5 samples, average, add a checksum and timestamp.
- Wi-Fi up: upload any stored readings first, then send live over MQTT and confirmed over HTTP.
- Not confirmed by the server: the reading is saved to flash (LittleFS) and uploaded on a later wake.
- The server drops duplicates (same device and timestamp) and rejects bad checksums or out-of-range values.
- Radio off and deep sleep between readings.

## Tests to run and record for the report (Tasks 4, 5, 8)

1. **Offline recovery:** wrong Wi-Fi password for 5 wakes (serial shows "Stored locally"), then fix it. Show the recovery lines, `/metrics` delivery %, and the dashboard filling in.
2. **Delay:** `/metrics` → average delay, MQTT vs HTTP.
3. **Resources:** copy the `[metrics]` serial lines (awake time, free heap, flash use).
4. **Power:** measure current awake vs asleep with a USB power meter. Average current = (awake_ms × awake current + sleep_ms × sleep current) / cycle time.
5. **Security:** show a wrong API key returning 401 and a bad checksum returning 422.

## Known limits

- The MQTT library used on the ESP32 sends QoS 0. Delivery is confirmed by the HTTP path.
- The public MQTT broker is open and unencrypted, so a private broker with TLS is the next step.
- Disease labels come from condition ranges, not recorded outbreaks.
