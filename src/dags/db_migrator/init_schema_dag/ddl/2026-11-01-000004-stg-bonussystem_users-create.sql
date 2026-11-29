create table if not exists stg.bonussystem_users (
	id int constraint bonussystem_users_pkey PRIMARY KEY
	, order_user_id text NOT NULL
);