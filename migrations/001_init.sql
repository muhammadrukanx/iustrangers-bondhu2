-- IUStrangers Bondhu — initial schema.
-- Stores ONLY hashed anonymous identifiers (HMAC of a random browser token). No chat messages. No IPs.

-- One row per anonymous browser token. Used for "Total Active Users" (last_seen within 24h).
CREATE TABLE visitors (
  token_hash text PRIMARY KEY,
  first_seen timestamptz NOT NULL DEFAULT now(),
  last_seen  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX visitors_last_seen_idx ON visitors (last_seen);

-- One row per started chat (no messages).
CREATE TABLE chat_sessions (
  id         uuid PRIMARY KEY,
  mode       text NOT NULL CHECK (mode IN ('random', 'iu')),
  stage      text NOT NULL CHECK (stage IN ('department', 'hall', 'random')),
  started_at timestamptz NOT NULL DEFAULT now(),
  ended_at   timestamptz
);
CREATE INDEX chat_sessions_started_idx ON chat_sessions (started_at);

-- Who took part in each chat (hashed). PRIMARY KEY prevents duplicate counting.
CREATE TABLE session_members (
  session_id uuid NOT NULL REFERENCES chat_sessions (id) ON DELETE CASCADE,
  token_hash text NOT NULL,
  PRIMARY KEY (session_id, token_hash)
);

-- Privacy-preserving blocks between anonymous tokens.
CREATE TABLE blocks (
  blocker_hash text NOT NULL,
  blocked_hash text NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (blocker_hash, blocked_hash),
  CHECK (blocker_hash <> blocked_hash)
);
CREATE INDEX blocks_created_idx ON blocks (created_at);

-- User reports (category + optional short note). Chat text is not attached.
CREATE TABLE reports (
  id            bigserial PRIMARY KEY,
  session_id    uuid,
  reporter_hash text NOT NULL,
  reported_hash text NOT NULL,
  category      text NOT NULL CHECK (category IN ('Harassment', 'Spam', 'Inappropriate Content', 'Abusive Behaviour', 'Other')),
  note          text CHECK (note IS NULL OR char_length(note) <= 300),
  created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX reports_created_idx ON reports (created_at);
CREATE INDEX reports_reported_idx ON reports (reported_hash);
