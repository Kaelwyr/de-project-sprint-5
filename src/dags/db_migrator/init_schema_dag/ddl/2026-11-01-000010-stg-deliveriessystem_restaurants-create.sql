CREATE TABLE IF NOT EXISTS stg.deliveriessystem_restaurants(
	id int PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
	object_id varchar NOT NULL UNIQUE,
	object_value text NOT NULL,
	update_ts timestamp NOT NULL
);