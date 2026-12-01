"""DAG du projet : bronze -> silver -> gold, contrôle qualité, rapport de détection.

Chaque tâche lance un job Spark dans le conteneur "spark" (docker exec).
Les jobs utilisent --once : ils traitent ce qui est arrivé dans Kafka depuis le dernier passage, puis s'arrêtent.
Ils sont idempotents (checkpoints Spark + MERGE sur transaction_id) : relancer une tâche ne crée pas de doublons.

Variable Airflow optionnelle "eval_since" (ex. 2026-12-01T07:20:00, heure UTC) : limite le rapport de détection
aux transactions plus récentes que cette date.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = "docker exec spark /opt/spark/bin/spark-submit"

with DAG(
    dag_id="fraude_pipeline",
    description="Bronze -> Silver -> Gold, contrôle qualité et évaluation de la détection de fraude",
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",          # toutes les 15 minutes (ou lancement manuel depuis l'interface)
    catchup=False,
    max_active_runs=1,                # jamais deux exécutions en même temps (même checkpoint Spark)
    default_args={
        "owner": "equipe-fraude",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["fraude", "spark", "delta"],
) as dag:

    bronze = BashOperator(
        task_id="bronze_ingestion",
        bash_command=f"{SPARK_SUBMIT} /opt/jobs/bronze.py --once",
        doc_md="Copie brute de Kafka (transactions + clients Debezium) vers Delta Lake (zone bronze).",
    )

    silver = BashOperator(
        task_id="silver_transformation",
        bash_command=f"{SPARK_SUBMIT} /opt/jobs/silver.py --once",
        doc_md="Décodage JSON, nettoyage, jointure avec le profil client, pseudonymisation de la carte.",
    )

    gold = BashOperator(
        task_id="gold_scoring",
        bash_command=f"{SPARK_SUBMIT} /opt/jobs/gold.py --once",
        doc_md="Score de risque par règles (montant, pays, rafale, voyage impossible) et table des alertes.",
    )

    quality = BashOperator(
        task_id="controle_qualite",
        bash_command=f"{SPARK_SUBMIT} /opt/jobs/quality_check.py",
        doc_md="Vérifie volumes, doublons, valeurs manquantes et confidentialité. Échoue si une vérification échoue.",
    )

    evaluation = BashOperator(
        task_id="rapport_detection",
        bash_command=(
            "SINCE=\"{{ var.value.get('eval_since', '') }}\"\n"
            "ARGS=\"\"\n"
            "if [ -n \"$SINCE\" ]; then ARGS=\"--since $SINCE\"; fi\n"
            f"{SPARK_SUBMIT} /opt/jobs/evaluate_gold.py $ARGS\n"
        ),
        doc_md="Précision, rappel et fausses alertes par seuil, comparés aux étiquettes du simulateur (voir les logs).",
    )

    bronze >> silver >> gold >> quality >> evaluation
