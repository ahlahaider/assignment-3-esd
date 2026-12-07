# booking_logic.py
# all the business rules for booking and cancelling live here.
# this file knows nothing about http or grpc, it just raises BookingError
# with a code, and each "front door" (http app, grpc service) decides which
# status code to send back for that error.

from db import get_conn

MAX_SEATS_PER_BOOKING = 10


class BookingError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code        # e.g. "EVENT_NOT_FOUND"
        self.message = message  # human readable text


def list_events():
    conn = get_conn()
    rows = conn.execute("SELECT id, name, total_seats, booked FROM events ORDER BY id").fetchall()
    conn.close()

    result = []
    for row in rows:
        seats_left = row["total_seats"] - row["booked"]
        result.append({"event_id": row["id"], "name": row["name"], "seats_left": seats_left})
    return result


def get_event(event_id):
    conn = get_conn()
    row = conn.execute("SELECT id, name, total_seats, booked FROM events WHERE id = ?", (event_id,)).fetchone()
    conn.close()
    if row is None:
        raise BookingError("EVENT_NOT_FOUND", "event not found")
    return {"event_id": row["id"], "name": row["name"], "total_seats": row["total_seats"],
            "seats_left": row["total_seats"] - row["booked"]}


def get_booking(booking_id):
    conn = get_conn()
    row = conn.execute("SELECT id, event_id, seats, status FROM bookings WHERE id = ?", (booking_id,)).fetchone()
    conn.close()
    if row is None:
        raise BookingError("BOOKING_NOT_FOUND", "booking not found")
    return {"booking_id": row["id"], "event_id": row["event_id"], "seats": row["seats"], "status": row["status"]}


def book_ticket(event_id, seats, idempotency_key=None):
    # idempotency_key: a unique string the caller makes once per booking attempt
    # and sends again on every retry. if we already saved a booking with this key,
    # we return that same booking instead of booking seats a second time.
    # result["replayed"] tells the caller if this was a repeat.
    if seats < 1 or seats > MAX_SEATS_PER_BOOKING:
        raise BookingError("INVALID_SEATS", "seats must be between 1 and " + str(MAX_SEATS_PER_BOOKING))
    if idempotency_key is not None and (len(idempotency_key) < 1 or len(idempotency_key) > 100):
        raise BookingError("INVALID_IDEMPOTENCY_KEY", "idempotency key must be 1-100 characters")

    conn = get_conn()
    try:
        # begin immediate locks the database for writing right away,
        # so two requests (or two containers) can't both grab the last seats,
        # and two retries with the same key can't both get past the check below
        conn.execute("BEGIN IMMEDIATE")

        event = conn.execute(
            "SELECT id, name, total_seats, booked FROM events WHERE id = ?", (event_id,)
        ).fetchone()
        if event is None:
            raise BookingError("EVENT_NOT_FOUND", "event not found")

        # safe repeat check: has this key been used before?
        if idempotency_key is not None:
            old = conn.execute(
                "SELECT id, event_id, seats, status FROM bookings WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if old is not None:
                conn.rollback()
                # same key but a different request means the caller made a mistake
                if old["event_id"] != event_id or old["seats"] != seats:
                    raise BookingError("IDEMPOTENCY_KEY_REUSED",
                                       "this idempotency key was already used for a different booking")
                return {"booking_id": old["id"], "event_id": old["event_id"], "event": event["name"],
                        "seats": old["seats"], "status": old["status"], "replayed": True}

        seats_left = event["total_seats"] - event["booked"]
        if seats > seats_left:
            raise BookingError("NOT_ENOUGH_SEATS", "not enough seats left")

        # everything is fine, so we save the booking
        conn.execute("UPDATE events SET booked = booked + ? WHERE id = ?", (seats, event_id))
        cursor = conn.execute(
            "INSERT INTO bookings (event_id, seats, status, idempotency_key) VALUES (?, ?, 'confirmed', ?)",
            (event_id, seats, idempotency_key),
        )
        booking_id = cursor.lastrowid
        conn.commit()
    except Exception:
        conn.rollback()  # undo anything half-done
        raise
    finally:
        conn.close()

    return {"booking_id": booking_id, "event_id": event_id, "event": event["name"],
            "seats": seats, "status": "confirmed", "replayed": False}


def cancel_booking(booking_id):
    conn = get_conn()
    try:
        conn.execute("BEGIN IMMEDIATE")

        booking = conn.execute(
            "SELECT id, event_id, seats, status FROM bookings WHERE id = ?", (booking_id,)
        ).fetchone()
        if booking is None:
            raise BookingError("BOOKING_NOT_FOUND", "booking not found")
        if booking["status"] == "cancelled":
            raise BookingError("ALREADY_CANCELLED", "already cancelled")

        # give the seats back
        conn.execute("UPDATE events SET booked = booked - ? WHERE id = ?",
                     (booking["seats"], booking["event_id"]))
        conn.execute("UPDATE bookings SET status = 'cancelled' WHERE id = ?", (booking_id,))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {"booking_id": booking_id, "event_id": booking["event_id"],
            "seats": booking["seats"], "status": "cancelled"}


def total_booked_seats():
    # used to set the seats_currently_booked gauge from the real data
    conn = get_conn()
    total = conn.execute("SELECT COALESCE(SUM(booked), 0) FROM events").fetchone()[0]
    conn.close()
    return total
