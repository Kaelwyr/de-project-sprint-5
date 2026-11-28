CREATE TABLE IF NOT EXISTS stg.deliveriessystem_deliveries(
	id int PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
	object_id varchar NOT NULL,
	object_value text NOT NULL,
	restaurant_id varchar NOT NULL,
	update_ts timestamp NOT NULL,
	CONSTRAINT deliveriessystem_deliveries_restaurant_delivery_uniq UNIQUE (restaurant_id, object_id)
);