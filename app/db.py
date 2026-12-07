# db.py
# the sqlite database that replaces the old python dictionaries.
# both the http app and (later) the grpc service open this same file,
# so they share one source of truth.

import os
import sqlite3

# inside docker this points at a shared volume (see docker-compose.yml)
DB_PATH = os.environ.get("DB_PATH", "tickets.db")


def get_conn():
    # timeout=5 means: if another process is writing, wait up to 5s instead of failing
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.row_factory = sqlite3.Row  # lets us read columns by name, like row["name"]
    return conn


def init_db():
    conn = get_conn()
    # wal mode lets readers and one writer work at the same time,
    # which matters once two containers use the same file
    conn.execute("PRAGMA journal_mode=WAL")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            total_seats INTEGER NOT NULL,
            booked INTEGER NOT NULL DEFAULT 0
        )
    """)

    # idempotency_key is not used yet, it is for step 3 (safe repeats)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bookings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id INTEGER NOT NULL REFERENCES events(id),
            seats INTEGER NOT NULL,
            status TEXT NOT NULL,
            idempotency_key TEXT UNIQUE,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # same 3 events as assignment 1. "or ignore" means: skip it if that id already
    # exists, so starting the http app and the grpc service at the same time is safe
    starting_events = [
        (1, "Rock Night", 100),
        (2, "Comedy Show", 50),
        (3, "Tech Conference", 200),
    ]
    for event in starting_events:
        conn.execute(
            "INSERT OR IGNORE INTO events (id, name, total_seats, booked) VALUES (?, ?, ?, 0)",
            event,
        )

    conn.commit()
    conn.close()
