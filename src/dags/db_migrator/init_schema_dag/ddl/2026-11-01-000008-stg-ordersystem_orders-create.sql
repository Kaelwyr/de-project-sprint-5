create table if not exists stg.ordersystem_orders (
	id serial constraint ordersystem_orders_pkey PRIMARY key 
	, object_id varchar not null CONSTRAINT ordersystem_orders_object_id_uindex UNIQUE
	, object_value text not null 
	, update_ts timestamp not null
);