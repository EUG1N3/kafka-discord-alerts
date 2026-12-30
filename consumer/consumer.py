import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Consumer

PREFIX = "webapp.public."
TOPICS = [PREFIX + t for t in ("walks", "rsvps", "club_members")]
WEBHOOK_URL = os.environ["DISCORD_WEBHOOK_URL"]
NAIROBI = timezone(timedelta(hours=3))

# Cancelled walks already announced since this script started
announced_cancelled = set()

# Exit cleanly when Docker stops the container
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))


def format_time(value):
    """Turn Debezium's UTC timestamp into Nairobi time."""
    try:
        t = datetime.fromisoformat(value).astimezone(NAIROBI)
        return t.strftime("%a %d %b %Y, %H:%M")
    except (TypeError, ValueError):
        return "time not available"


def build_message(table, event):
    """Return the alert text, or None if no alert is needed.

    __op is "c" for a new row and "u" for an edited row.
    """
    op = event.get("__op")

    if table == "walks":
        title = event.get("title")
        when = format_time(event.get("starts_at"))
        if op == "c":
            lines = [f"🥾 New walk: {title}", f"When: {when}"]
            if event.get("meeting_point"):
                lines.append(f"Meet at: {event['meeting_point']}")
            if event.get("distance_km") is not None:
                lines.append(f"Distance: {event['distance_km']} km")
            return "\n".join(lines)
        if op == "u" and event.get("cancelled"):
            if event.get("id") not in announced_cancelled:
                return f"❌ Walk cancelled: {title} ({when})"

    if table == "rsvps" and op == "c":
        return f"✅ New RSVP for walk #{event.get('walk_id')}"

    if table == "club_members" and op == "c":
        return f"👋 New member joined club #{event.get('club_id')}"

    return None


def send_to_discord(text):
    """Post to Discord, retrying until it is accepted."""
    while True:
        try:
            r = requests.post(
                WEBHOOK_URL,
                json={"content": text[:2000], "allowed_mentions": {"parse": []}},
                timeout=10,
            )
        except (requests.ConnectionError, requests.Timeout):
            print("Could not reach Discord, retrying", flush=True)
            time.sleep(5)
            continue
        if r.status_code == 429:        # rate limited: wait, then retry
            time.sleep(float(r.headers.get("Retry-After", 5)))
        elif r.status_code >= 500:      # Discord problem: retry
            time.sleep(5)
        elif r.status_code >= 400:      # bad webhook or message: stop
            sys.exit(f"Discord rejected the alert: HTTP {r.status_code}")
        else:
            return


def main():
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "group.id": "discord-alerts",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        # Look for newly created topics every 30 seconds
        "topic.metadata.refresh.interval.ms": 30000,
    })
    consumer.subscribe(TOPICS)
    print(f"Waiting for events on {', '.join(TOPICS)}", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)                          # 1. read
            if msg is None:
                continue
            if msg.error():
                print(msg.error(), flush=True)
                continue
            if msg.value():
                event = json.loads(msg.value())
                table = msg.topic().removeprefix(PREFIX)
                text = build_message(table, event)            # 2. filter
                if text:
                    send_to_discord(text)                     # 3. alert
                    print(f"Alert sent for {table}", flush=True)
                if table == "walks" and event.get("cancelled"):
                    announced_cancelled.add(event.get("id"))
            consumer.commit(message=msg, asynchronous=False)  # 4. mark done
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
