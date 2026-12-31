-- Single-node benchmark only. Use a fresh keyspace for each run.
CREATE KEYSPACE tsbs_flush
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
AND durable_writes = false;

CREATE TABLE tsbs_flush.series_bigint (
    series_id text,
    timestamp_ns bigint,
    value bigint,
    PRIMARY KEY (series_id, timestamp_ns)
) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};

CREATE TABLE tsbs_flush.series_double (
    series_id text,
    timestamp_ns bigint,
    value double,
    PRIMARY KEY (series_id, timestamp_ns)
) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};
