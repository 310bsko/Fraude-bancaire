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

## Table silver `silver_transactions_enriched`
`transaction_id`, `card_hash` (SHA-256 salé du n° de carte, secret `CARD_HASH_SECRET` dans `.env`),
`card_masked` (6 premiers + `******` + 4 derniers chiffres), `amount`, `currency`, `merchant`, `country`,
`event_time` (timestamp UTC), `client_id`, `credit_limit`, `home_country`, `home_city`,
`profile_found` (faux si la carte est inconnue de la base clients), `is_fraud`, `fraud_type`, `silver_processed_at`.
Le n° de carte en clair n'existe qu'en bronze. Dès silver, on ne manipule que `card_hash` et `card_masked`.

## Tables gold
- `gold_scores` (`s3a://datalake/gold/scores`) : toutes les transactions notées. Colonnes : celles de silver utiles
  (`transaction_id`, `card_hash`, `card_masked`, `amount`, `currency`, `merchant`, `country`, `event_time`, `client_id`,
  `credit_limit`, `home_country`, `profile_found`) + `tx_count_window`, `prev_country`, `gap_sec`, `score` (entier),
  `reasons` (règles déclenchées, séparées par des virgules), `is_suspect`, `scored_at`
  + `is_fraud`, `fraud_type` (étiquettes, uniquement pour mesurer la détection).
- `gold_alerts` (`s3a://datalake/gold/alerts`) : seulement les transactions suspectes (`score >= seuil`), SANS étiquettes.
  C'est la table que lisent Trino et le tableau de bord des analystes.
- Règles (points) : montant_eleve 40, pays_inhabituel 30, rafale 50, voyage_impossible 60. Seuil : 40 (le cahier propose 70,
  mais avec ces points seul le voyage impossible dépasse 70 : voir `evaluate_gold.py`).
- Simulateur : pour mesurer la détection, utiliser `--tps 5` (au-delà de ~10 tps, les 500 clients font tous des "rafales" normales).

## Trino et tableau de bord
- Trino : http://localhost:8081 (utilisateur quelconque, pas de mot de passe). Catalogue `delta`, schéma `fraud`.
- Tables exposées : `silver_transactions_enriched`, `gold_scores`, `gold_alerts`. Les tables bronze ne sont PAS exposées
  (elles contiennent les numéros de carte en clair).
- Tableau de bord : http://localhost:8501 (lit `gold_alerts` et `gold_scores` via Trino).
- Version de Trino fixée à 478 : à partir de la 481, la propriété `fs.native-s3.enabled` devient `fs.s3.enabled`.

## Airflow
- Interface : http://localhost:8080 (utilisateur `admin`, mot de passe généré au premier démarrage : `docker compose logs airflow`).
- DAG `fraude_pipeline` : bronze_ingestion -> silver_transformation -> gold_scoring -> controle_qualite -> rapport_detection,
  toutes les 15 minutes ou à la demande. Chaque tâche lance un job Spark avec `docker exec spark ...` (jobs `--once`, idempotents).
- Variable optionnelle `eval_since` (UTC, ex. 2026-12-01T07:20:00) : limite le rapport de détection à une période.
- Ne pas lancer en même temps les jobs Spark à la main : ils partagent les mêmes checkpoints.
