#!/usr/bin/env python3
"""
Jednorazové vzorkovanie termostatu (spúšťa GitHub Actions každých ~5 minút).

Postup jedného behu:
  1. pripojí sa k EMQX, ~WINDOW_S sekúnd počúva teplota/t0..t2 a rele
  2. načíta uložený stav z retained témy STATE_TOPIC
  3. aktualizuje min/max (z nameraných hodnôt) a čas relé ZAP/VYP
  4. publikuje retained:
       stavba/termostat/den/dnes            - dnešný deň
       stavba/termostat/den/hist/<dátum>    - uzavretý deň (raz o polnoci)
       stavba/termostat_stav/github         - interný stav (mimo stromu termostat/,
                                              aby ho dashboard nesťahoval zbytočne)

Čas relé je ODHAD: medzi dvoma vzorkami sa stav relé rozdelí na polovicu
(prvá polovica = starý stav, druhá = nový stav).
"""
import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

BASE = os.environ.get("BASE_TOPIC", "stavba/termostat")
STATE_TOPIC = os.environ.get("STATE_TOPIC", "stavba/termostat_stav/github")
WINDOW_S = int(os.environ.get("WINDOW_S", "25"))
MAX_GAP_S = int(os.environ.get("MAX_GAP_MIN", "90")) * 60   # dlhšia medzera sa nepočíta
KEEP_DAYS = 31


# ---------------------------------------------------------------- logika
def empty_day():
    return {
        "t0": {"min": None, "max": None},
        "t1": {"min": None, "max": None},
        "t2": {"min": None, "max": None},
        "onMs": 0, "offMs": 0, "firstTs": None, "lastTs": None,
    }


def day_key(ts, tz):
    return datetime.fromtimestamp(ts, tz).strftime("%Y-%m-%d")


def get_day(days, key):
    if key not in days:
        days[key] = empty_day()
    return days[key]


def next_midnight(ts, tz):
    dt = datetime.fromtimestamp(ts, tz).replace(hour=0, minute=0, second=0, microsecond=0)
    return (dt + timedelta(days=1)).timestamp()


def add_span(days, start, end, relay_on, tz):
    """Pripíše úsek <start,end> k ZAP/VYP, pri prechode cez polnoc ho rozdelí."""
    if relay_on is None:
        return
    cur = start
    while cur < end:
        seg_end = min(end, next_midnight(cur, tz))
        d = get_day(days, day_key(cur, tz))
        ms = int(round((seg_end - cur) * 1000))
        if relay_on:
            d["onMs"] += ms
        else:
            d["offMs"] += ms
        if d["firstTs"] is None:
            d["firstTs"] = int(cur * 1000)
        d["lastTs"] = max(d["lastTs"] or 0, int(seg_end * 1000))
        cur = seg_end


def process(state, obs, relay_new, now, tz):
    """
    state     - predchádzajúci stav (dict) alebo None
    obs       - {"t0": [..], "t1": [..], "t2": [..]} hodnoty namerané v tomto behu
    relay_new - True/False/None (posledný stav relé zo vzorky)
    Vráti (nový_stav, uzavreté_dni)
    """
    days = {}
    prev_relay, last_ts = None, None
    if state and state.get("date") and isinstance(state.get("day"), dict):
        days[state["date"]] = state["day"]
        prev_relay = state.get("relay")
        last_ts = state.get("lastTs")

    today = day_key(now, tz)
    d = get_day(days, today)

    got_any = False
    for which, vals in obs.items():
        for v in vals:
            s = d[which]
            if s["min"] is None or v < s["min"]:
                s["min"] = v
            if s["max"] is None or v > s["max"]:
                s["max"] = v
            got_any = True
    if got_any:
        if d["firstTs"] is None:
            d["firstTs"] = int(now * 1000)
        d["lastTs"] = max(d["lastTs"] or 0, int(now * 1000))

    # čas relé medzi poslednou a touto vzorkou
    if last_ts is not None and 0 < now - last_ts <= MAX_GAP_S:
        a = prev_relay if prev_relay is not None else relay_new
        b = relay_new if relay_new is not None else prev_relay
        mid = (last_ts + now) / 2
        add_span(days, last_ts, mid, a, tz)
        add_span(days, mid, now, b, tz)

    relay = relay_new if relay_new is not None else prev_relay
    new_state = {"date": today, "day": days[today], "relay": relay, "lastTs": now}
    finished = {k: v for k, v in days.items() if k != today}
    return new_state, finished


def parse_float(raw):
    try:
        return float(raw.strip().replace(",", "."))
    except ValueError:
        return None


def parse_relay(raw):
    return raw.strip().upper() in ("1", "ON", "TRUE", "ZAP")


# ------------------------------------------------------------------ MQTT
def main():
    import certifi
    import paho.mqtt.client as mqtt

    host = os.environ.get("MQTT_HOST", "")
    port = int(os.environ.get("MQTT_PORT", "8883"))
    user = os.environ.get("MQTT_USER", "")
    pw = os.environ.get("MQTT_PASS", "")
    tz = ZoneInfo(os.environ.get("TZ", "Europe/Bratislava"))
    if not (host and user):
        sys.exit("Chýbajú MQTT_HOST / MQTT_USER / MQTT_PASS (GitHub secrets).")

    obs = {"t0": [], "t1": [], "t2": []}
    box = {"relay": None, "state": None}
    connected = threading.Event()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="github-termostat-stats")
    client.username_pw_set(user, pw)
    client.tls_set(ca_certs=certifi.where())

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print("Pripojenie zlyhalo:", reason_code, flush=True)
            return
        c.subscribe([(STATE_TOPIC, 1), (f"{BASE}/teplota/t0", 0), (f"{BASE}/teplota/t1", 0),
                     (f"{BASE}/teplota/t2", 0), (f"{BASE}/rele", 0)])
        connected.set()

    def on_message(c, userdata, msg):
        raw = msg.payload.decode("utf-8", "ignore")
        if msg.topic == STATE_TOPIC:
            try:
                box["state"] = json.loads(raw)
            except ValueError:
                box["state"] = None
        elif msg.topic == f"{BASE}/rele":
            box["relay"] = parse_relay(raw)
        else:
            which = msg.topic.rsplit("/", 1)[-1]
            val = parse_float(raw)
            if which in obs and val is not None:
                obs[which].append(val)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(host, port, keepalive=30)
    client.loop_start()
    if not connected.wait(20):
        sys.exit("Nepodarilo sa pripojiť k brokeru do 20 s.")

    time.sleep(WINDOW_S)
    now = time.time()
    print({k: len(v) for k, v in obs.items()}, "relé:", box["relay"], flush=True)

    state, finished = process(box["state"], obs, box["relay"], now, tz)
    today = state["date"]

    def pub(topic, payload):
        info = client.publish(topic, payload, qos=1, retain=True)
        info.wait_for_publish(10)

    for k, v in finished.items():
        pub(f"{BASE}/den/hist/{k}", json.dumps(v, separators=(",", ":")))
        old = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=KEEP_DAYS + 1)).strftime("%Y-%m-%d")
        pub(f"{BASE}/den/hist/{old}", "")          # zmazať najstarší retained deň
        print("Uzavretý deň publikovaný:", k, flush=True)

    today_payload = dict(state["day"])
    today_payload["date"] = today
    pub(f"{BASE}/den/dnes", json.dumps(today_payload, separators=(",", ":")))
    pub(STATE_TOPIC, json.dumps(state, separators=(",", ":")))

    client.loop_stop()
    client.disconnect()
    print("Hotovo.", flush=True)


if __name__ == "__main__":
    main()
