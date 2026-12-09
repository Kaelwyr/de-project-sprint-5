CREATE TABLE if not exists dds.dm_users (
    id         int         NOT NULL PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    user_id    varchar     NOT NULL,
    user_name  varchar     NOT NULL,
    user_login varchar     NOT NULL,
    CONSTRAINT dm_users_user_id_unique UNIQUE (user_id)
);