create table if not exists stg.ordersystem_users (
	id serial constraint ordersystem_users_pkey PRIMARY key 
	, object_id varchar not null CONSTRAINT ordersystem_users_object_id_uindex UNIQUE
	, object_value text not null 
	, update_ts timestamp not null
);