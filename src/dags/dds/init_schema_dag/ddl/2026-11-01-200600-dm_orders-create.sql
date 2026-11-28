create table if not exists dds.dm_orders (
	id int GENERATED ALWAYS AS IDENTITY primary key 
	, order_key varchar not null 
	, order_status varchar not null 
	, timestamp_id int not null
	, user_id int not null
	, restaurant_id int not null
	, constraint dm_orders_timestamp_id_fkey foreign key (timestamp_id) references dds.dm_timestamps(id)
	, constraint dm_orders_user_id_fkey foreign key (user_id) references dds.dm_users(id)
	, constraint dm_orders_restaurant_id_fkey foreign key (restaurant_id) references dds.dm_restaurants(id)
	, constraint dm_orders_restaurant_order_uniq UNIQUE (restaurant_id, order_key)
);