# Nakuru Walk: Kafka to Discord alerts

Streams live activity from the Nakuru Walk PostgreSQL database through Apache Kafka and posts alerts to a Discord channel. The web app needs no code changes.

## How it works

```
Aiven PostgreSQL  (walks, rsvps, club_members)
        |
        v
Debezium          reads each committed change     (connect service)
        |
        v
Kafka             stores the events in topics     (kafka service)
        |
        v
Python consumer   decides what deserves an alert  (consumer service)
        |
        v
Discord
```

| Event | Alert |
|---|---|
| New walk | 🥾 Title, Nairobi time, meeting point and distance |
| Walk cancelled | ❌ Title and time |
| New RSVP | ✅ Walk number |
| New club member | 👋 Club number |

Walk check-in codes are excluded in `connector.json`, so they never reach Kafka or Discord.

## Project structure

```
kafka-discord-alerts/
├── docker-compose.yml     starts Kafka, Kafka Connect and the consumer
├── connector.json         tells Debezium which database and tables to stream
├── publication.sql        run once on the database
├── .env                   passwords and webhook (create this yourself, never commit it)
└── consumer/
    ├── consumer.py        turns events into Discord alerts
    ├── requirements.txt   Python libraries
    └── Dockerfile         builds the consumer image
```

## Prerequisites

- Docker Desktop, or Docker Engine with the Compose plugin
- Git
- `curl`
- A PostgreSQL 15 or later database with `wal_level` set to `logical`
- A database user with replication rights and read access to the three tables
- A Discord webhook: channel settings > **Integrations** > **Webhooks**

Python is not needed on your computer, because the consumer runs in Docker.

## Setup

### 1. Get the project

1. Clone the repository:
   ```bash
   git clone https://github.com/YOUR-GITHUB-USERNAME/kafka-discord-alerts.git
   ```
2. Go into the folder:
   ```bash
   cd kafka-discord-alerts
   ```

### 2. Create the `.env` file

1. Create and open the file:
   ```bash
   nano .env
   ```
2. Add these two lines with your real values:
   ```
   DEBEZIUM_PASSWORD=your-database-password
   DISCORD_WEBHOOK_URL=your-discord-webhook-url
   ```
3. Press `Ctrl+O`, `Enter` and `Ctrl+X` to save and exit.

`DEBEZIUM_PASSWORD` is the password of the user named in `database.user` in `connector.json`.

### 3. Prepare the database

Run these in a database tool, connected to `nakuru_walk`.

1. Check that this returns `logical`:
   ```sql
   SHOW wal_level;
   ```
2. Create the publication. This is the statement in `publication.sql`:
   ```sql
   CREATE PUBLICATION dbz_publication
   FOR TABLE public.walks, public.rsvps, public.club_members;
   ```
3. Check that all three tables are listed:
   ```sql
   SELECT * FROM pg_publication_tables WHERE pubname = 'dbz_publication';
   ```

### 4. Check the connector settings

In `connector.json`, make sure `database.hostname`, `database.port`, `database.user` and `database.dbname` match your database. Leave `${env:DEBEZIUM_PASSWORD}` as it is: the password is read from `.env`.

### 5. Start the services

1. Build and start everything:
   ```bash
   docker compose up -d --build
   ```
2. Check that `kafka`, `connect` and `consumer` are running:
   ```bash
   docker compose ps
   ```
3. Wait until this returns `[]`:
   ```bash
   curl http://localhost:8083/connectors
   ```

### 6. Register the connector

1. Send the settings to Kafka Connect:
   ```bash
   curl -X POST -H "Content-Type: application/json" --data "@connector.json" http://localhost:8083/connectors
   ```
2. Check the status. `RUNNING` should appear twice, for the connector and its task:
   ```bash
   curl http://localhost:8083/connectors/nakuru-walk-connector/status
   ```

You only do this once. Kafka Connect remembers the connector after a restart.

## Test it

1. Make a new RSVP in the app. Rows that already existed do not trigger alerts.
2. Wait a minute or two, then check Discord. The first alert from each table is the slowest.
3. If nothing arrives, check whether the event reached Kafka. Press `Ctrl+C` to stop:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic webapp.public.rsvps --from-beginning
   ```

## Everyday commands

| Task | Command |
|---|---|
| Follow the consumer's output | `docker compose logs -f consumer` |
| Follow Debezium's output | `docker compose logs -f connect` |
| Apply a change to `consumer.py` | `docker compose up -d --build consumer` |
| Apply a change to `.env` | `docker compose up -d` |
| Stop everything | `docker compose down` |

Editing `connector.json` has no effect until you register it again:

1. Delete the old connector:
   ```bash
   curl -X DELETE http://localhost:8083/connectors/nakuru-walk-connector
   ```
2. Register it again:
   ```bash
   curl -X POST -H "Content-Type: application/json" --data "@connector.json" http://localhost:8083/connectors
   ```

## Stopping for a long time

While Debezium is off, PostgreSQL keeps every change it has not read yet, which can fill the database's disk. If you are pausing for more than a short while:

1. Delete the connector:
   ```bash
   curl -X DELETE http://localhost:8083/connectors/nakuru-walk-connector
   ```
2. Drop the replication slot in the database:
   ```sql
   SELECT pg_drop_replication_slot('nakuru_walk_slot');
   ```

## Troubleshooting

| Problem | Fix |
|---|---|
| `password authentication failed` | Correct `DEBEZIUM_PASSWORD` in `.env`, run `docker compose up -d`, then register the connector again |
| Error about the publication | Run the statement in `publication.sql` on the `nakuru_walk` database |
| Error about `wal_level` | Turn on logical replication in the database settings |
| Error that the replication slot is active | Someone else is running the project. Use a different `slot.name` |
| Consumer logs "unknown topic" | Normal until that table gets its first new row |
| Events reach Kafka but not Discord | Check the consumer's log. HTTP 401 or 404 means the webhook is wrong or was deleted |

## Known limits

- Alerts show walk and club numbers for RSVPs and new members, not names.
- Cancelled RSVPs do not trigger an alert.
- An alert can occasionally be sent twice if the consumer stops at the wrong moment.
- This is a single-broker setup for development, not production.

## Security

- Never commit `.env`. Check that `.gitignore` contains `.env` before pushing.
- If a password or webhook is ever exposed, replace it straight away.
- For regular use, connect with a user that can read only the three streamed tables, not the database admin.

