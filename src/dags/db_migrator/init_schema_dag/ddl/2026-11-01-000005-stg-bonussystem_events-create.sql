create table if not exists stg.bonussystem_events (
	id int constraint bonussystem_events_pkey PRIMARY key
	, event_ts timestamp NOT NULL
	, event_type varchar NOT NULL
	, event_value text NOT NULL
);
CREATE INDEX if not exists idx_bonussystem_events__event_ts ON stg.bonussystem_events USING btree (event_ts);