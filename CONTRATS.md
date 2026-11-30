# Contrats du projet (à ne pas changer sans mise à jour de ce fichier)

## Kafka
| Topic | Producteur | Clé | Contenu |
|---|---|---|---|
| `transactions` | simulateur Python | `card_number` | une transaction JSON |
| `bank.public.clients` | Debezium | `client_id` | enveloppe Debezium (`before`, `after`, `op`, `ts_ms`) |

## Message `transactions` (JSON)
| Champ | Type | Exemple |
|---|---|---|
| transaction_id | string (UUID) | `3f2b...` |
| card_number | string (16 chiffres) | `4970000000000042` |
| amount | entier (XOF) | `15000` |
| currency | string | `XOF` |
| merchant | string | `Station Essence` |
| country | string (ISO 2) | `CI` |
| timestamp | string ISO 8601 UTC | `2026-11-30T20:15:03.120Z` |
| is_fraud | booléen | `false` |
| fraud_type | string ou null | `rafale` |

`is_fraud` et `fraud_type` servent uniquement à mesurer la détection et à entraîner le modèle.
Le scoring (règles et modèle) ne doit JAMAIS les lire.

## Table PostgreSQL `clients`
`client_id`, `card_number`, `credit_limit` (XOF), `home_country`, `home_city`.

## MinIO
Bucket `datalake` avec les préfixes `bronze/`, `silver/`, `gold/`.

## Tables Delta (nom -> chemin)
- `bronze_transactions` -> `s3a://datalake/bronze/transactions`
- `bronze_clients` -> `s3a://datalake/bronze/clients`
- `silver_transactions_enriched` -> `s3a://datalake/silver/transactions_enriched`
- `gold_scores` -> `s3a://datalake/gold/scores`
- `gold_alerts` -> `s3a://datalake/gold/alerts`

## Accès (local uniquement)
- PostgreSQL : `localhost:5433`, base `bank`, user `bank`, mot de passe `bank`
- MinIO : API `localhost:9000`, console `localhost:9001`, `minioadmin` / `minioadmin123`
- Kafka : `localhost:9092` (depuis le PC), `kafka:19092` (entre conteneurs)
- Debezium Connect : `localhost:8083`

## Colonnes des tables bronze (identiques pour transactions et clients)
`kafka_key`, `raw_value` (JSON brut en texte), `kafka_topic`, `kafka_partition`, `kafka_offset`,
`kafka_timestamp`, `ingested_at`. Aucune transformation : le JSON est décodé en silver.
Checkpoints Spark : `s3a://datalake/_checkpoints/bronze_<nom>`.
