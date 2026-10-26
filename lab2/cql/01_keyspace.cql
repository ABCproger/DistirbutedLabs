CREATE KEYSPACE IF NOT EXISTS bess_monitoring
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

DESCRIBE KEYSPACES;

DESCRIBE KEYSPACE bess_monitoring;
