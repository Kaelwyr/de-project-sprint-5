CREATE TABLE if not exists public_test.testing_result (
	id int4 GENERATED ALWAYS AS IDENTITY( INCREMENT BY 1 MINVALUE 1 MAXVALUE 2147483647 START 1 CACHE 1 NO CYCLE) NOT NULL,
	test_date_time timestamp NOT NULL,
	test_name text NOT NULL,
	test_result bool NOT NULL,
	CONSTRAINT testing_result_pkey PRIMARY KEY (id)
);