/*
  ESP32 sensor node: DHT22 + soil moisture
  Wake -> read 5 samples -> connect Wi-Fi -> recover stored readings -> send (MQTT + HTTP) -> deep sleep

  Edge features: 5-sample averaging, failed-read filtering, checksum, local storage (LittleFS)
  of readings that could not be delivered, automatic recovery on the next wake, deep sleep.

  Wiring: DHT22 data -> GPIO 4, soil sensor AOUT (Wokwi potentiometer SIG) -> GPIO 34, VCC -> 3V3, GND -> GND
  Libraries: "DHT sensor library" (Adafruit), "Adafruit Unified Sensor", "PubSubClient"
  Wokwi libraries.txt:  DHT sensor library  /  PubSubClient
*/
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <HTTPClient.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <LittleFS.h>
#include <time.h>
#include <esp_sleep.h>

// ---------------- CONFIG: edit these ----------------
const char *WIFI_SSID = "Wokwi-GUEST";
const char *WIFI_PASS = "";

const char *MQTT_HOST = "broker.hivemq.com"; // public broker: use a long random topic
const int MQTT_PORT = 1883;
const char *MQTT_TOPIC = "meru-cropwatch-8x4k2q/readings";

const String API_URL = "https://YOUR-APP.onrender.com/readings";
const char *API_KEY = "change-me";
const char *DEVICE_ID = "esp32-1";

const int SOIL_DRY = 4095; // calibrate: raw reading in dry air
const int SOIL_WET = 0;    // calibrate: raw reading in water

const uint32_t SLEEP_SECONDS = 60; // time asleep between readings
const uint32_t WIFI_TIMEOUT_MS = 15000;
const int BUF_MAX = 200; // most readings kept on flash
const int BATCH_N = 20;  // readings per recovery upload
// ----------------------------------------------------

#define DHT_PIN 4
#define SOIL_PIN 34
#define SAMPLES 5
#define BUF_FILE "/buffer.jsonl"

DHT dht(DHT_PIN, DHT22);
WiFiClient mqttNet;
PubSubClient mqtt(mqttNet);

RTC_DATA_ATTR uint32_t seq = 0; // survives deep sleep (lost on power-off)
RTC_DATA_ATTR uint32_t lastAwakeMs = 0;
RTC_DATA_ATTR uint32_t lastHttpMs = 0;

uint32_t t0;

// ---------- sensing and edge preprocessing ----------
bool readSensors(float &t, float &h, float &s)
{
  float tSum = 0, hSum = 0, sSum = 0;
  int good = 0;
  for (int i = 0; i < SAMPLES; i++)
  {
    float tt = dht.readTemperature(), hh = dht.readHumidity();
    sSum += analogRead(SOIL_PIN);
    if (!isnan(tt) && !isnan(hh))
    {
      tSum += tt;
      hSum += hh;
      good++;
    } // drop failed DHT reads
    delay(250);
  }
  if (good == 0)
    return false;
  t = roundf(tSum / good * 10) / 10; // 1 decimal
  h = roundf(hSum / good * 10) / 10;
  float raw = sSum / SAMPLES;
  s = roundf(constrain(map((long)raw, SOIL_DRY, SOIL_WET, 0, 100), 0, 100));
  return true;
}

// ---------- local storage (LittleFS) ----------
int bufCount()
{
  File f = LittleFS.open(BUF_FILE, "r");
  if (!f)
    return 0;
  int n = 0;
  while (f.available())
    if (f.read() == '\n')
      n++;
  f.close();
  return n;
}

void bufAppend(const String &line)
{
  File f = LittleFS.open(BUF_FILE, "a");
  if (!f)
    return;
  f.println(line);
  f.close();
  int n = bufCount();
  if (n > BUF_MAX)
  { // flash is limited: drop the oldest readings
    File r = LittleFS.open(BUF_FILE, "r");
    String all = r.readString();
    r.close();
    for (int i = 0; i < n - BUF_MAX; i++)
      all.remove(0, all.indexOf('\n') + 1);
    File w = LittleFS.open(BUF_FILE, "w");
    w.print(all);
    w.close();
  }
}

// ---------- network ----------
int postJson(const String &url, const String &body, uint32_t &ms)
{
  WiFiClientSecure client;
  client.setInsecure(); // demo only: use setCACert() in production
  HTTPClient http;
  http.setTimeout(15000);
  if (!http.begin(client, url))
    return -1;
  http.addHeader("Content-Type", "application/json");
  http.addHeader("x-api-key", API_KEY);
  uint32_t t = millis();
  int code = http.POST(body);
  ms = millis() - t;
  http.end();
  return code;
}

bool connectWifi()
{
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < WIFI_TIMEOUT_MS)
    delay(250);
  return WiFi.status() == WL_CONNECTED;
}

bool syncTime()
{
  if (time(nullptr) > 1700000000)
    return true; // clock already valid (kept through deep sleep)
  configTime(0, 0, "pool.ntp.org", "time.google.com");
  for (int i = 0; i < 24; i++)
  {
    if (time(nullptr) > 1700000000)
      return true;
    delay(250);
  }
  return false;
}

// Upload stored readings in batches. Only delete what the server confirmed.
void recoverBuffer()
{
  File f = LittleFS.open(BUF_FILE, "r");
  if (!f)
    return;
  String all = f.readString();
  f.close();
  int start = 0;
  while (start < (int)all.length())
  {
    String body = "{\"readings\":[";
    int n = 0, pos = start;
    while (pos < (int)all.length() && n < BATCH_N)
    {
      int nl = all.indexOf('\n', pos);
      if (nl < 0)
        nl = all.length();
      String line = all.substring(pos, nl);
      if (line.length() > 2)
      {
        if (n)
          body += ",";
        body += line;
        n++;
      }
      pos = nl + 1;
    }
    body += "]}";
    if (n == 0)
    {
      start = pos;
      continue;
    }
    uint32_t ms;
    int code = postJson(API_URL + "/batch", body, ms);
    Serial.printf("[recover] batch of %d -> HTTP %d\n", n, code);
    if (code != 200 && code != 201)
      break;
    start = pos;
  }
  File w = LittleFS.open(BUF_FILE, "w");
  if (start < (int)all.length())
    w.print(all.substring(start));
  w.close();
}

String makeLine(float t, float h, float s, bool wifiUp)
{
  int chk = (lroundf(t * 10) + lroundf(h * 10) + lroundf(s)) & 0xFFFF; // integrity check
  long ts = (time(nullptr) > 1700000000) ? (long)time(nullptr) : 0;
  char b[300];
  snprintf(b, sizeof(b),
           "{\"temp\":%.1f,\"hum\":%.1f,\"soil\":%.0f,\"device_id\":\"%s\",\"ts\":%ld,\"seq\":%lu,\"chk\":%d,"
           "\"rssi\":%d,\"heap\":%u,\"awake_ms\":%lu,\"http_ms\":%lu,\"buffered\":%d}",
           t, h, s, DEVICE_ID, ts, (unsigned long)seq, chk, wifiUp ? WiFi.RSSI() : 0,
           ESP.getFreeHeap(), (unsigned long)lastAwakeMs, (unsigned long)lastHttpMs, bufCount());
  return String(b);
}

void goToSleep()
{
  lastAwakeMs = millis() - t0;
  Serial.printf("[metrics] awake=%lums freeHeap=%u minHeap=%u sketch=%uB fs=%u/%uB buffered=%d\n",
                (unsigned long)lastAwakeMs, ESP.getFreeHeap(), ESP.getMinFreeHeap(), ESP.getSketchSize(),
                (unsigned)LittleFS.usedBytes(), (unsigned)LittleFS.totalBytes(), bufCount());
  WiFi.disconnect(true);
  WiFi.mode(WIFI_OFF); // radio off = main power saving
  Serial.printf("Sleeping %lus\n", (unsigned long)SLEEP_SECONDS);
  Serial.flush();
  esp_sleep_enable_timer_wakeup((uint64_t)SLEEP_SECONDS * 1000000ULL);
  esp_deep_sleep_start();
}

void setup()
{
  t0 = millis();
  Serial.begin(115200);
  dht.begin();
  analogReadResolution(12);
  if (!LittleFS.begin(true))
    Serial.println("LittleFS mount failed");
  seq++;
  Serial.printf("\n--- wake #%lu ---\n", (unsigned long)seq);

  float t, h, s;
  if (!readSensors(t, h, s))
  {
    Serial.println("DHT22 read failed, skipping");
    goToSleep();
  }

  bool up = connectWifi();
  if (up)
    syncTime();
  String line = makeLine(t, h, s, up);
  Serial.println(line);

  bool delivered = false;
  if (up)
  {
    recoverBuffer(); // 1. send what was stored earlier
    mqtt.setServer(MQTT_HOST, MQTT_PORT);
    mqtt.setSocketTimeout(5);
    String id = "esp32-" + String((uint32_t)ESP.getEfuseMac(), HEX);
    if (mqtt.connect(id.c_str()))
    { // 2. live path (best effort, QoS 0)
      mqtt.publish(MQTT_TOPIC, line.c_str());
      mqtt.loop();
      delay(100);
      mqtt.disconnect();
    }
    else
    {
      Serial.printf("MQTT connect failed (rc=%d)\n", mqtt.state());
    }
    uint32_t ms = 0;
    int code = postJson(API_URL, line, ms); // 3. confirmed path
    lastHttpMs = ms;
    delivered = (code == 200 || code == 201);
    Serial.printf("HTTP POST -> %d (%lums)\n", code, (unsigned long)ms);
  }
  if (!delivered)
  { // not confirmed: keep it on flash
    bufAppend(line);
    Serial.printf("Stored locally (%d waiting)\n", bufCount());
  }
  goToSleep();
}

void loop() {} // never reached: the device sleeps at the end of setup()