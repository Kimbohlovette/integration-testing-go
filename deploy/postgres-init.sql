-- docker compose runs this once, when the Postgres volume is new.
-- One server with one database per service keeps the laptop setup small.
-- In production each service would usually get its own server.
CREATE DATABASE orders;   -- also used by the cleanup job
CREATE DATABASE stock;
CREATE DATABASE notifications;
CREATE DATABASE payments;
