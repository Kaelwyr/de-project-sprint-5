CREATE TABLE IF NOT EXISTS dds.dm_couriers(
	id int PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
	courier_id varchar NOT NULL UNIQUE,
	courier_name text NOT NULL
);