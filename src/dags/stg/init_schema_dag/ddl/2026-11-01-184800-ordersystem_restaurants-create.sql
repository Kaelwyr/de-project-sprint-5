create table if not exists stg.ordersystem_restaurants (
	id serial constraint ordersystem_restaurants_pkey PRIMARY key 
	, object_id varchar not null CONSTRAINT ordersystem_restaurants_object_id_uindex UNIQUE
	, object_value text not null 
	, update_ts timestamp not null
);