-- Run as a Hive admin through Beeline before pointing Flink at HMS.
-- Names here are JDBC users, not Kerberos principals.
-- The Gateway service principal (flink) must not receive SELECT/CREATE/ALL.
-- Hive treats that principal as a metastore superuser because it is a proxyuser,
-- so a grant is unnecessary and a missed proxy would skip authorization.

CREATE ROLE analyst;

GRANT ROLE analyst TO USER alice;
GRANT SELECT ON DATABASE db_a TO ROLE analyst;

-- bob is intentionally absent: SHOW should hide db_a and DESCRIBE db_a.t1 must fail.
