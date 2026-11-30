# Détection de fraude bancaire en temps réel

Projet du cours Intégration de solution big data (Kafka, Debezium, Spark, MinIO, Delta Lake, Airflow, Trino).
Voir `CONTRATS.md` pour les formats de messages, topics et chemins.

## Lancer le socle (étapes 1 à 3)
```powershell
docker compose up -d
python -m venv .venv ; .\.venv\Scripts\Activate.ps1
pip install -r simulator\requirements.txt
python simulator\simulator.py --tps 5
```
