create table if not exists dds.dm_timestamps(
	id int GENERATED ALWAYS AS IDENTITY  primary key
	, ts timestamp not null 
	, "year" int not null
		constraint dm_timestamps_year_check check (year >= 2022 and year < 2500)
	, "month" int not null
		constraint dm_timestamps_month_check check (month >= 1 and month <= 12)
	, "day" int not null
		constraint dm_timestamps_day_check check (day >= 1 and day <= 31)
	, "time" time not null 
	, "date" date  not null
);