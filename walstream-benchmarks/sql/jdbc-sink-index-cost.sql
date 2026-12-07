-- What an extra index on the jdbc sink's events table costs each insert (ADR-0014).
--
-- Run against a throwaway database; it creates and drops the table jdbc_sink_index_cost:
--
--   docker run -d --rm --name index-cost -e POSTGRES_PASSWORD=bench postgres:18-alpine
--   docker cp walstream-benchmarks/sql/jdbc-sink-index-cost.sql index-cost:/cost.sql
--   docker exec index-cost psql -U postgres -f /cost.sql
--
-- Each case inserts 200,000 events of about 400 bytes, spread over 20 source tables and one
-- sink, in transactions of 1,000 rows, six times; psql prints the time of each CALL. Compare
-- medians, and repeat the whole run: on a laptop the cost of the index by every table varied
-- from +37 % to +147 % between runs.

\set ON_ERROR_STOP on

DROP TABLE IF EXISTS jdbc_sink_index_cost;
-- The same definition JdbcSink creates.
CREATE TABLE jdbc_sink_index_cost (sink text NOT NULL, commit_lsn pg_lsn NOT NULL,
    event_index integer NOT NULL, op text NOT NULL, table_name text NOT NULL,
    committed_at timestamptz NOT NULL, event json NOT NULL,
    PRIMARY KEY (sink, commit_lsn, event_index));

CREATE OR REPLACE PROCEDURE jdbc_sink_index_cost_load(rounds int) LANGUAGE plpgsql AS $$
DECLARE
    r int;
BEGIN
    TRUNCATE jdbc_sink_index_cost;
    FOR r IN 1..rounds LOOP
        INSERT INTO jdbc_sink_index_cost
        SELECT 'warehouse', '0/0'::pg_lsn + ((r::bigint * 1000000 + g) * 256), 0, 'u',
               'public.table_' || (g % 20), now(),
               json_build_object('id', r || ':' || g, 'op', 'u',
                                 'after', json_build_object('id', g, 'name', repeat('x', 300)))
        FROM generate_series(1, 1000) g;
        COMMIT;
    END LOOP;
END $$;

-- Warm up.
CALL jdbc_sink_index_cost_load(200);

\timing on
\echo 'primary key only'
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);

\echo 'plus a partial index for one table'
CREATE INDEX jdbc_sink_index_cost_one_table ON jdbc_sink_index_cost (commit_lsn, event_index)
    WHERE sink = 'warehouse' AND table_name = 'public.table_7';
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
DROP INDEX jdbc_sink_index_cost_one_table;

\echo 'plus a b-tree by time'
CREATE INDEX jdbc_sink_index_cost_by_time ON jdbc_sink_index_cost (committed_at);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
DROP INDEX jdbc_sink_index_cost_by_time;

\echo 'plus a BRIN by time'
CREATE INDEX jdbc_sink_index_cost_brin ON jdbc_sink_index_cost USING brin (committed_at);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
DROP INDEX jdbc_sink_index_cost_brin;

\echo 'plus an index by table for every table'
CREATE INDEX jdbc_sink_index_cost_by_table ON jdbc_sink_index_cost (sink, table_name, commit_lsn, event_index);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200); CALL jdbc_sink_index_cost_load(200);
\timing off

SELECT pg_size_pretty(pg_relation_size('jdbc_sink_index_cost_pkey')) AS primary_key,
       pg_size_pretty(pg_relation_size('jdbc_sink_index_cost_by_table')) AS by_table;

DROP TABLE jdbc_sink_index_cost;
DROP PROCEDURE jdbc_sink_index_cost_load;
