-- Spec §7 "Data model and state handling".

CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY);

CREATE TABLE events (
  event_id     text primary key,          -- dedup is enforced here
  run_id       text not null,
  type         text not null,
  occurred_at  timestamptz not null,
  call_id      text, agent_id text,
  payload      jsonb not null,             -- the raw body, for replay/audit
  received_at  timestamptz not null default now(),
  processed_at timestamptz, attempts int not null default 0, failed bool not null default false
);
create index on events (received_at) where processed_at is null and not failed;
create index on events (run_id);

CREATE TABLE calls (
  run_id text, call_id text,
  queued_at   timestamptz,   answered_at timestamptz, ended_at timestamptz,
  end_reason  text,          agent_id text,  ringing_at timestamptz,
  from_number text, queue text,
  primary key (run_id, call_id)
);

CREATE TABLE agents (
  run_id text, agent_id text, name text,
  status text, status_at timestamptz, status_event_id text,   -- null status = never announced
  primary key (run_id, agent_id)
);

CREATE TABLE runs (
  run_id text primary key,
  first_event_at timestamptz, last_occurred_at timestamptz,   -- "now" for the run's clock
  last_received_at timestamptz
);
