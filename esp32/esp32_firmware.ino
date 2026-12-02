/*
  ESP32 sensor node: DHT22 + soil moisture -> MQTT (HiveMQ, TLS) and HTTP POST (FastAPI)

  Wiring: DHT22 data -> GPIO 4, soil sensor AOUT (or Wokwi potentiometer SIG) -> GPIO 34,
          VCC -> 3V3, GND -> GND.
  Libraries (Library Manager): "DHT sensor library" (Adafruit), "Adafruit Unified Sensor", "PubSubClient"
  Wokwi: add to libraries.txt:  DHT sensor library  /  PubSubClient
*/
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <HTTPClient.h>
#include <PubSubClient.h>
#include <DHT.h>

// ---------------- CONFIG: edit these ----------------
const char* WIFI_SSID = "Wokwi-GUEST";     // your Wi-Fi name (Wokwi uses Wokwi-GUEST)
const char* WIFI_PASS = "";                // your Wi-Fi password (empty for Wokwi)

// Public broker: no login, no encryption, and anyone can read it.
// So use a long random topic nobody else could guess (change the random part below).
const char* MQTT_HOST  = "broker.hivemq.com";
const int   MQTT_PORT  = 1883;
const char* MQTT_TOPIC = "meru-cropwatch-8x4k2q/readings";

const char* API_URL = "https://YOUR-APP.onrender.com/readings";
const char* API_KEY = "change-me";         // must match API_KEY on the server

// Soil sensor calibration (raw ADC values). Wokwi potentiometer: DRY=4095, WET=0.
// Real capacitive sensor: measure in dry air and in water, then put your numbers here.
const int SOIL_DRY = 4095;
const int SOIL_WET = 0;

const unsigned long MQTT_EVERY_MS = 10000;  // live data
const unsigned long HTTP_EVERY_MS = 60000;  // periodic backup / second protocol
// ----------------------------------------------------

#define DHT_PIN  4
#define SOIL_PIN 34
#define SAMPLES  5

DHT dht(DHT_PIN, DHT22);
WiFiClient mqttNet;
PubSubClient mqtt(mqttNet);

unsigned long lastMqtt = 0, lastHttp = 0;

// Edge processing: take 5 samples per sensor, drop failed DHT reads, average the rest.
bool readSensors(float &temp, float &hum, float &soil) {
  float tSum = 0, hSum = 0, sSum = 0;
  int good = 0;
  for (int i = 0; i < SAMPLES; i++) {
    float t = dht.readTemperature();
    float h = dht.readHumidity();
    sSum += analogRead(SOIL_PIN);
    if (!isnan(t) && !isnan(h)) { tSum += t; hSum += h; good++; }
    delay(250);
  }
  if (good == 0) return false;  // DHT22 failed: skip this round instead of sending bad data
  temp = tSum / good;
  hum  = hSum / good;
  float raw = sSum / SAMPLES;
  soil = constrain(map((long)raw, SOIL_DRY, SOIL_WET, 0, 100), 0, 100);
  return true;
}

String toJson(float t, float h, float s) {
  char buf[96];
  snprintf(buf, sizeof(buf), "{\"temp\":%.1f,\"hum\":%.1f,\"soil\":%.0f,\"device_id\":\"esp32-1\"}", t, h, s);
  return String(buf);
}

void connectWifi() {
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  Serial.print("Connecting to Wi-Fi");
  while (WiFi.status() != WL_CONNECTED) { delay(500); Serial.print("."); }
  Serial.println(" connected");
}

void connectMqtt() {
  while (!mqtt.connected()) {
    Serial.print("Connecting to MQTT... ");
    String id = "esp32-" + String((uint32_t)ESP.getEfuseMac(), HEX);
    if (mqtt.connect(id.c_str())) {
      Serial.println("ok");
    } else {
      Serial.printf("failed (rc=%d), retry in 3s\n", mqtt.state());
      delay(3000);
    }
  }
}

void postHttp(const String &json) {
  WiFiClientSecure client;
  client.setInsecure();  // demo only: use client.setCACert(...) in production
  HTTPClient http;
  if (http.begin(client, API_URL)) {
    http.addHeader("Content-Type", "application/json");
    http.addHeader("x-api-key", API_KEY);
    int code = http.POST(json);
    Serial.printf("HTTP POST -> %d\n", code);
    http.end();
  }
}

void setup() {
  Serial.begin(115200);
  dht.begin();
  analogReadResolution(12);
  connectWifi();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
}

void loop() {
  if (WiFi.status() != WL_CONNECTED) connectWifi();
  if (!mqtt.connected()) connectMqtt();
  mqtt.loop();

  unsigned long now = millis();
  bool dueMqtt = now - lastMqtt >= MQTT_EVERY_MS;
  bool dueHttp = now - lastHttp >= HTTP_EVERY_MS;
  if (!dueMqtt && !dueHttp) return;

  float t, h, s;
  if (!readSensors(t, h, s)) { Serial.println("DHT22 read failed, skipping"); return; }
  String json = toJson(t, h, s);
  Serial.println(json);

  if (dueMqtt) { mqtt.publish(MQTT_TOPIC, json.c_str()); lastMqtt = now; }
  if (dueHttp) { postHttp(json);                          lastHttp = now; }
}