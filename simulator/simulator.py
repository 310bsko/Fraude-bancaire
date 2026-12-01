"""Simulateur de transactions bancaires par carte (données 100 % fictives).

Lit les clients dans PostgreSQL (pour que les numéros de carte correspondent),
génère un flux de transactions avec 1 à 3 % de fraudes injectées,
et publie chaque transaction en JSON dans le topic Kafka "transactions".

Exemples :
    python simulator.py --dry-run --max 20      # affiche sans envoyer à Kafka
    python simulator.py --tps 5                 # 5 scénarios par seconde, sans fin (Ctrl+C pour arrêter)
    python simulator.py --max 2000 --tps 50     # 2000 transactions environ, puis arrêt
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import psycopg2
from confluent_kafka import Producer

MERCHANTS = [
    "Supermarché Plateau", "Station Essence", "Pharmacie Centrale", "Restaurant Maquis",
    "Boutique Mode", "Transfert Mobile", "Abonnement TV", "Boutique en ligne",
    "Garage Auto", "Hôtel Lagune",
]
USUAL_COUNTRIES = ("CI", "SN", "GH", "FR")        # pays "normaux" occasionnels
FOREIGN_COUNTRIES = ["FR", "US", "CN", "RU", "NG", "AE"]
CURRENCY = "XOF"
FRAUD_KINDS = ["montant_eleve", "pays_inhabituel", "rafale", "voyage_impossible"]
BURST_SIZE = 7                                    # > 5 transactions en 1 minute
AVG_FRAUD_TX_PER_SCENARIO = (1 + 1 + BURST_SIZE + 1) / 4   # pour viser le taux de fraude demandé


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def make_tx(client, amount, country, ts, fraud_type=None):
    return {
        "transaction_id": str(uuid.uuid4()),
        "card_number": client["card_number"],
        "amount": int(amount),
        "currency": CURRENCY,
        "merchant": random.choice(MERCHANTS),
        "country": country,
        "timestamp": iso(ts),
        "is_fraud": fraud_type is not None,   # étiquette : sert UNIQUEMENT à évaluer / entraîner
        "fraud_type": fraud_type,
    }


def normal_amount(client):
    return max(500, min(random.lognormvariate(9.5, 0.8), client["credit_limit"] * 0.8))


def make_scenario(client, scenario_rate, abroad_rate=0.003):
    """Retourne la liste des transactions d'un scénario (1 normale, ou une fraude)."""
    now = datetime.now(timezone.utc)
    home = client["home_country"]

    if random.random() >= scenario_rate:
        country = home
        if random.random() < abroad_rate:   # paiements à l'étranger NON frauduleux (réalisme)
            country = random.choice([c for c in USUAL_COUNTRIES if c != home])
        return [make_tx(client, normal_amount(client), country, now)]

    kind = random.choice(FRAUD_KINDS)
    if kind == "montant_eleve":
        return [make_tx(client, client["credit_limit"] * random.uniform(1.2, 3.0), home, now, kind)]
    if kind == "pays_inhabituel":
        return [make_tx(client, random.uniform(50_000, 300_000), random.choice(FOREIGN_COUNTRIES), now, kind)]
    if kind == "rafale":
        return [
            make_tx(client, random.uniform(500, 5_000), home,
                    now - timedelta(seconds=(BURST_SIZE - 1 - i) * 8), kind)
            for i in range(BURST_SIZE)
        ]
    # voyage_impossible : paiement normal puis, 5 minutes plus tard, paiement dans un autre pays
    first = make_tx(client, normal_amount(client), home, now - timedelta(minutes=5))
    second = make_tx(client, random.uniform(20_000, 150_000), random.choice(FOREIGN_COUNTRIES), now, kind)
    return [first, second]


def load_clients(args):
    conn = psycopg2.connect(host=args.pg_host, port=args.pg_port, dbname="bank",
                            user="bank", password=os.getenv("PG_PASSWORD", "bank"))
    with conn, conn.cursor() as cur:
        cur.execute("SELECT card_number, credit_limit, home_country FROM clients")
        rows = cur.fetchall()
    conn.close()
    return [{"card_number": r[0], "credit_limit": float(r[1]), "home_country": r[2]} for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--pg-host", default="localhost")
    ap.add_argument("--pg-port", type=int, default=5433)
    ap.add_argument("--tps", type=float, default=5, help="scénarios par seconde")
    ap.add_argument("--fraud-rate", type=float, default=0.02, help="part visée de transactions frauduleuses")
    ap.add_argument("--legit-abroad-rate", type=float, default=0.003,
                    help="part de paiements légitimes faits à l'étranger (voyageurs)")
    ap.add_argument("--max", type=int, default=0, help="nombre de transactions à envoyer (0 = sans fin)")
    ap.add_argument("--dry-run", action="store_true", help="affiche les messages sans les envoyer à Kafka")
    args = ap.parse_args()

    clients = load_clients(args)
    print(f"{len(clients)} clients chargés depuis PostgreSQL")
    scenario_rate = args.fraud_rate / AVG_FRAUD_TX_PER_SCENARIO

    producer = None if args.dry_run else Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    def on_delivery(err, msg):
        if err is not None:
            print(f"ERREUR d'envoi : {err}")

    sent = frauds = 0
    last_log = time.time()
    try:
        while args.max == 0 or sent < args.max:
            client = random.choice(clients)
            for tx in make_scenario(client, scenario_rate, args.legit_abroad_rate):
                payload = json.dumps(tx, ensure_ascii=False)
                if producer is None:
                    print(payload)
                else:
                    producer.produce(args.topic, key=tx["card_number"], value=payload, callback=on_delivery)
                sent += 1
                frauds += tx["is_fraud"]
            if producer is not None:
                producer.poll(0)
            if time.time() - last_log >= 5:
                print(f"{sent} transactions envoyées dont {frauds} frauduleuses ({100 * frauds / sent:.1f} %)")
                last_log = time.time()
            time.sleep(1 / args.tps)
    except KeyboardInterrupt:
        pass
    finally:
        if producer is not None:
            producer.flush(10)
        if sent:
            print(f"Terminé : {sent} transactions, {frauds} frauduleuses ({100 * frauds / sent:.1f} %)")


if __name__ == "__main__":
    main()
