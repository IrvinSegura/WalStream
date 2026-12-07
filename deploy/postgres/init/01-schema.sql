-- Demo schema and the role WalStream connects with. Runs once, on an empty data directory.

CREATE TABLE products (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE prices (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id  bigint        NOT NULL REFERENCES products (id),
    amount      numeric(12, 2) NOT NULL,
    currency    char(3)       NOT NULL,
    observed_at timestamptz   NOT NULL DEFAULT now()
);

-- REPLICATION lets the role create slots and open replication connections. It is not a
-- superuser, but it is still powerful: through a slot it can decode changes to every table in
-- the database, and a replication connection could copy the whole cluster. SELECT only governs
-- normal queries. In production, restrict the role in pg_hba.conf (its host, `replication` and
-- this database) and require TLS. Development password only.
CREATE ROLE walstream WITH LOGIN REPLICATION PASSWORD 'walstream';
GRANT SELECT ON products, prices TO walstream;

-- CREATE PUBLICATION needs to own the tables, so the database owner creates it here, the way
-- a DBA would in production. `walstream init` checks it and creates the slot.
CREATE PUBLICATION walstream_pub FOR TABLE products, prices;
