-- À exécuter une fois, quand Trino et le Hive Metastore sont démarrés :
--   docker compose exec trino trino --file /init.sql --ignore-errors
-- On n'expose PAS les tables bronze : elles contiennent les numéros de carte en clair.

CREATE SCHEMA IF NOT EXISTS delta.fraud WITH (location = 's3a://datalake/trino-schemas/fraud');

CALL delta.system.register_table(schema_name => 'fraud', table_name => 'silver_transactions_enriched', table_location => 's3a://datalake/silver/transactions_enriched');
CALL delta.system.register_table(schema_name => 'fraud', table_name => 'gold_scores', table_location => 's3a://datalake/gold/scores');
CALL delta.system.register_table(schema_name => 'fraud', table_name => 'gold_alerts', table_location => 's3a://datalake/gold/alerts');

SHOW TABLES FROM delta.fraud;
