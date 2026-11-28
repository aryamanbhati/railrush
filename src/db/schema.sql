-- RailRush schema (Phase 0)

CREATE TABLE IF NOT EXISTS events (
  id           BIGSERIAL PRIMARY KEY,
  name         TEXT NOT NULL,
  total_seats  INTEGER NOT NULL CHECK (total_seats > 0),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS seats (
  id        BIGSERIAL PRIMARY KEY,
  event_id  BIGINT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  seat_no   INTEGER NOT NULL,
  status    TEXT NOT NULL DEFAULT 'AVAILABLE'
    CHECK (status IN ('AVAILABLE', 'HELD', 'BOOKED')),
  UNIQUE (event_id, seat_no)
);

CREATE INDEX IF NOT EXISTS idx_seats_event_status
  ON seats (event_id, status);

CREATE TABLE IF NOT EXISTS bookings (
  id           BIGSERIAL PRIMARY KEY,
  request_id   UUID NOT NULL UNIQUE,
  user_id      TEXT NOT NULL,
  event_id     BIGINT NOT NULL REFERENCES events(id),
  seat_id      BIGINT REFERENCES seats(id),
  status       TEXT NOT NULL
    CHECK (status IN ('HELD', 'CONFIRMED', 'EXPIRED', 'REJECTED')),
  held_until   TIMESTAMPTZ,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bookings_event_status
  ON bookings (event_id, status);

CREATE INDEX IF NOT EXISTS idx_bookings_held_until
  ON bookings (held_until)
  WHERE status = 'HELD';
