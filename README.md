# Détection de fraude bancaire en temps réel

Projet du cours **Intégration de solution big data** (Master) : une chaîne complète qui note chaque paiement par carte
au moment où il arrive et affiche les paiements suspects à des analystes antifraude.
Tout tourne **en local avec Docker Compose**, sur des **données 100 % simulées** (aucune vraie donnée bancaire).

**Auteurs** : BAKAYOKO SOUMAILA, *(coéquipier 2)*, *(coéquipier 3)*
**Dernière mise à jour** : 1er décembre 2026

## Sommaire
1. [Architecture](#architecture)
2. [Technologies](#technologies)
3. [Prérequis](#prérequis)
4. [Lancement pas à pas](#lancement-pas-à-pas)
5. [Les zones du data lake](#les-zones-du-data-lake)
6. [Détection : règles et résultats](#détection--règles-et-résultats)
7. [Confidentialité](#confidentialité)
8. [Orchestration avec Airflow](#orchestration-avec-airflow)
9. [Captures d'écran](#captures-décran)
10. [Structure du dépôt](#structure-du-dépôt)
11. [Problèmes rencontrés et limites](#problèmes-rencontrés-et-limites)

## Architecture

```mermaid
flowchart LR
    SIM[Simulateur Python<br/>transactions + fraudes] -->|topic transactions| K[(Kafka)]
    PG[(PostgreSQL<br/>base clients)] -->|CDC| DBZ[Debezium]
    DBZ -->|topic bank.public.clients| K
    K --> BRONZE[Spark : bronze<br/>copie brute]
    BRONZE --> SILVER[Spark : silver<br/>nettoyage, jointure client,<br/>pseudonymisation]
    SILVER --> GOLD[Spark : gold<br/>score de risque par règles]
    BRONZE & SILVER & GOLD --- LAKE[(MinIO + Delta Lake<br/>bronze / silver / gold)]
    AF{{Airflow}} -.orchestre.-> BRONZE
    AF -.-> SILVER
    AF -.-> GOLD
    AF -.contrôle qualité,<br/>rapport.-> LAKE
    LAKE --> HMS[Hive Metastore]
    HMS --> TRINO[Trino<br/>SQL sur Delta]
    TRINO --> DASH[Tableau de bord<br/>Streamlit]
```

Trajet d'une transaction : le simulateur la publie dans Kafka, Spark la copie en **bronze**, la décode, la joint au profil
du client (plafond, pays habituel, mis à jour en direct par Debezium) et pseudonymise la carte en **silver**, puis calcule un
score de risque en **gold**. Trino lit les tables silver et gold, et le tableau de bord affiche les alertes.

## Technologies

| Rôle | Outil | Version |
|---|---|---|
| File de messages | Apache Kafka (mode KRaft) | 3.8.1 |
| Base clients | PostgreSQL (`wal_level=logical`) | 16 |
| CDC | Debezium (Kafka Connect) | 2.7.3 |
| Traitement | Apache Spark (Structured Streaming, mode local) | 3.5.7 |
| Format de stockage | Delta Lake | 3.2.1 |
| Data lake compatible S3 | MinIO, via son fork maintenu **Silo** (`pgsty/silo`) | latest |
| Requêtes SQL | Trino + Hive Metastore | 478 / 4.0.0 |
| Orchestration | Apache Airflow (mode standalone) | 2.10.5 |
| Tableau de bord | Streamlit | 1.45.1 |

## Prérequis

- Windows 10/11 avec **Docker Desktop** (backend WSL2), PowerShell, Git, Python 3.10 ou plus.
- Environ **16 Go de RAM alloués à Docker**. Dans `C:\Users\<toi>\.wslconfig` :
  ```
  [wsl2]
  memory=16GB
  processors=8
  ```
  puis `wsl --shutdown` et redémarrage de Docker Desktop.
- Ports libres : 5433, 8080, 8081, 8083, 8501, 9000, 9001, 9092.

## Lancement pas à pas

Toutes les commandes sont en PowerShell, depuis la racine du dépôt.

### 1. Secret de pseudonymisation (une seule fois, avant le premier lancement de silver)
```powershell
$secret = -join ((48..57)+(97..122) | Get-Random -Count 32 | ForEach-Object {[char]$_})
Set-Content -Path .env -Value "CARD_HASH_SECRET=$secret" -Encoding ascii
```
Le fichier `.env` n'est jamais commité (voir `.gitignore`). Ne change pas ce secret ensuite : tous les `card_hash` changeraient.

### 2. Démarrer la plateforme
```powershell
docker compose --profile cdc up -d --build
docker compose ps
```
Le premier démarrage télécharge plusieurs Go d'images. Services : `kafka`, `postgres`, `minio` (+ `minio-init` qui crée le
bucket `datalake`), `connect` (Debezium), `spark`, `hive-metastore`, `trino`, `dashboard`, `airflow`.

### 3. Brancher Debezium sur la base clients
```powershell
curl.exe -X POST -H "Content-Type: application/json" --data "@debezium/postgres-connector.json" http://localhost:8083/connectors
curl.exe http://localhost:8083/connectors/clients-connector/status
```
Le statut doit afficher `RUNNING` pour le connecteur et sa tâche.

### 4. Générer des transactions
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r simulator\requirements.txt
python simulator\simulator.py --max 3000 --tps 5
```
**Garde 5 transactions par seconde (ou moins)** : à 50 tps, les 500 clients font tous des « rafales » normales et la règle
correspondante déclenche de fausses alertes partout.

### 5. Faire passer les zones bronze, silver et gold
Soit avec Airflow (recommandé, voir plus bas), soit à la main :
```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/bronze.py --once
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/silver.py --once
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/gold.py --once
```
Sans `--once`, chaque job tourne en continu (un terminal par job). Le premier lancement télécharge les paquets Spark
(Kafka, Delta, S3), ensuite ils sont en cache.

### 6. Exposer les tables dans Trino (après l'étape 5 : les tables Delta doivent exister)
```powershell
docker compose exec trino trino --file /init.sql --ignore-errors
docker compose exec trino trino --file /requetes.sql
```

### 7. Ouvrir les interfaces

| Interface | Adresse | Identifiants (locaux) |
|---|---|---|
| Tableau de bord des alertes | http://localhost:8501 | aucun |
| Airflow | http://localhost:8080 | `admin` / mot de passe dans `docker compose logs airflow` |
| Console MinIO | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Trino | http://localhost:8081 | aucun |

### Arrêter
```powershell
docker compose --profile cdc down        # garde les données (volumes)
docker compose --profile cdc down -v     # efface tout
```

## Les zones du data lake

Format Delta Lake, stockées dans le bucket MinIO `datalake` (chemins et colonnes détaillés dans [`CONTRATS.md`](CONTRATS.md)).

| Zone | Contenu | Table |
|---|---|---|
| **Bronze** | Messages Kafka tels quels (JSON brut + métadonnées Kafka) | `bronze/transactions`, `bronze/clients` |
| **Silver** | Transactions décodées, dédoublonnées, jointes au profil client, **carte pseudonymisée** | `silver/transactions_enriched` |
| **Gold** | Score de risque, règles déclenchées, alertes | `gold/scores`, `gold/alerts` |

Les écritures silver et gold utilisent un `MERGE` sur `transaction_id` : rejouer un lot ne crée pas de doublon.

## Détection : règles et résultats

| Règle | Condition | Points |
|---|---|---|
| Montant élevé | montant supérieur au plafond du client | 40 |
| Pays inhabituel | pays différent du pays habituel | 30 |
| Rafale | plus de 5 transactions en 60 secondes sur la même carte | 50 |
| Voyage impossible | pays différent de la transaction précédente en moins de 30 min, hors du pays habituel | 60 |

**Seuil retenu : 40.** Le cahier des charges propose 70, mais avec ces points seul le voyage impossible (60 + 30 = 90) le
dépasse : les trois autres types de fraude ne seraient jamais détectés seuls. Le tableau de bord permet de filtrer plus haut.

**Mesure** (`evaluate_gold.py`, 3000 transactions envoyées à 5 tps, seuil 40, 61 transactions frauduleuses évaluées) :

| Type de fraude | Transactions détectées | Cas trouvés |
|---|---|---|
| montant_eleve | 4/4 | 4/4 |
| pays_inhabituel | 4/6 | 4/6 |
| rafale | 19/46 | 7/7 |
| voyage_impossible | 5/5 | 5/5 |

- **20 cas de fraude sur 22 retrouvés (91 %)**. Un « cas » est une carte avec un type de fraude : dès la première alerte, l'analyste peut bloquer la carte.
- 32 transactions frauduleuses sur 61 signalées (52 %) : la règle « rafale » ne se déclenche qu'à la 6e transaction, les 5 premières ne peuvent pas l'être.
- 12 fausses alertes, soit une précision d'environ 73 % : 9 viennent de paiements légitimes à l'étranger, 3 de coïncidences de rafale.

Relancer la mesure : `docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/evaluate_gold.py --since 2026-12-01T07:20:00`
(heure UTC de départ des transactions à évaluer).

## Confidentialité

- Le numéro de carte en clair n'existe qu'en **bronze**, que Trino n'expose pas.
- En silver et gold, la carte est remplacée par `card_hash` (SHA-256 avec un secret, `CARD_HASH_SECRET`, jamais dans Git) et
  `card_masked` (6 premiers et 4 derniers chiffres : `497000******0472`).
- Sans secret, un hash SHA-256 de numéro de carte serait retrouvable en testant toutes les combinaisons (12 chiffres libres).
- `gold/alerts`, lue par les analystes, ne contient pas les étiquettes de fraude du simulateur.
- Contrôle : la requête 5 de `trino/requetes.sql` et la tâche `controle_qualite` d'Airflow vérifient qu'aucune valeur de 16 chiffres ne figure en silver/gold.

## Orchestration avec Airflow

Le DAG `fraude_pipeline` (`airflow/dags/fraude_pipeline.py`) s'exécute toutes les 15 minutes ou à la demande :

```
bronze_ingestion -> silver_transformation -> gold_scoring -> controle_qualite -> rapport_detection
```

Chaque tâche lance un job Spark dans le conteneur `spark` (`docker exec`, grâce au socket Docker monté dans le conteneur Airflow).
Les jobs sont idempotents (checkpoints Spark + `MERGE`), donc une tâche relancée ne crée pas de doublons.

- `controle_qualite` échoue si les volumes silver/gold divergent, s'il y a des doublons ou des valeurs manquantes, ou si un
  numéro de carte apparaît en clair.
- `rapport_detection` écrit précision, rappel et fausses alertes dans les logs. La variable Airflow `eval_since`
  limite le rapport à une période : `docker compose exec airflow airflow variables set eval_since 2026-12-01T07:20:00`.

```powershell
docker compose logs airflow | Select-String "password"                  # mot de passe de l'utilisateur admin
docker compose exec airflow airflow dags unpause fraude_pipeline
docker compose exec airflow airflow dags trigger fraude_pipeline
```

## Captures d'écran

Les images sont à placer dans `docs/captures/`.

| | |
|---|---|
| Conteneurs démarrés (`docker compose ps`) | ![docker compose ps](docs/captures/01-docker-compose-ps.png) |
| Bucket `datalake` dans la console MinIO | ![MinIO](docs/captures/02-minio-bucket.png) |
| Changement de plafond capté par Debezium (`op: u`) | ![Debezium](docs/captures/03-debezium-update.png) |
| Contrôle qualité : toutes les vérifications OK | ![Qualité](docs/captures/04-controle-qualite.png) |
| Mesure de la détection (`evaluate_gold.py`) | ![Évaluation](docs/captures/05-evaluation.png) |
| Requêtes Trino, dont la confidentialité à 0 | ![Trino](docs/captures/06-trino-requetes.png) |
| DAG Airflow exécuté (vue Graph, tâches vertes) | ![Airflow](docs/captures/07-airflow-dag.png) |
| Tableau de bord des alertes | ![Tableau de bord](docs/captures/08-dashboard.png) |

## Structure du dépôt

```
.
├── docker-compose.yml        plateforme complète
├── CONTRATS.md               topics, formats de messages, chemins, tables, accès
├── .env.example              modèle du secret (copier en .env)
├── simulator/                simulateur de transactions et de fraudes
├── postgres/init.sql         base clients (500 clients fictifs)
├── debezium/                 configuration du connecteur CDC
├── spark/
│   ├── spark-defaults.conf   Kafka, Delta Lake, MinIO
│   └── jobs/                 bronze, silver, gold, evaluate_gold, quality_check, check_*
├── hive/                     accès S3 du Hive Metastore
├── trino/                    catalogue Delta, enregistrement des tables, requêtes de démonstration
├── dashboard/                application Streamlit
└── airflow/                  image Airflow et DAG fraude_pipeline
```

## Problèmes rencontrés et limites

- **MinIO** : les images officielles `minio/minio` et `minio/mc` ne sont plus disponibles sur Docker Hub. Le projet utilise le fork
  compatible **Silo** (`pgsty/silo`, `pgsty/mc`) : mêmes ports, mêmes variables, même protocole S3.
- **Trino** : version fixée à 478 car, à partir de la 481, la propriété `fs.native-s3.enabled` devient `fs.s3.enabled`. Trino exige
  un Hive Metastore pour lire du Delta Lake. Les tables sont enregistrées avec `register_table` et ne sont pas exposées avant
  que Spark les ait créées.
- **Vitesse du simulateur** : au-delà d'environ 10 tps, la règle « rafale » se déclenche sur du trafic normal.
- **Rafale** : le score est calculé à l'arrivée de chaque transaction, donc les 5 premières d'une rafale ne sont pas signalées.
- **Fausses alertes** : une règle ne distingue pas un voyageur légitime d'un fraudeur. Un modèle de Machine Learning (MLlib, bonus
  du cahier des charges) pourrait exploiter le montant et l'historique de la carte. **Non réalisé à ce jour.**
- **Tests automatiques et intégration continue (GitHub Actions)** : **à compléter**.
- Spark tourne en mode local dans un seul conteneur, sans cluster, pour tenir sur un PC portable.
