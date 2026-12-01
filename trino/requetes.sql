-- Requêtes de démonstration :  docker compose exec trino trino --file /requetes.sql

-- 1. Volumes par zone
SELECT 'silver' AS zone, count(*) AS lignes FROM delta.fraud.silver_transactions_enriched
UNION ALL SELECT 'gold_scores', count(*) FROM delta.fraud.gold_scores
UNION ALL SELECT 'gold_alerts', count(*) FROM delta.fraud.gold_alerts;

-- 2. Alertes par règle déclenchée
SELECT t.rule, count(*) AS alertes
FROM delta.fraud.gold_alerts a CROSS JOIN UNNEST(split(a.reasons, ',')) AS t(rule)
GROUP BY 1 ORDER BY 2 DESC;

-- 3. Les 5 alertes les plus récentes (carte masquée)
SELECT event_time, card_masked, amount, country, score, reasons
FROM delta.fraud.gold_alerts ORDER BY event_time DESC LIMIT 5;

-- 4. Cartes avec le plus d'alertes
SELECT card_masked, count(*) AS alertes, max(score) AS score_max
FROM delta.fraud.gold_alerts GROUP BY 1 ORDER BY 2 DESC LIMIT 5;

-- 5. Confidentialité : aucun numéro de carte en clair (attendu : 0)
SELECT count(*) AS numeros_en_clair
FROM delta.fraud.silver_transactions_enriched
WHERE regexp_like(card_hash, '^[0-9]{16}$') OR regexp_like(card_masked, '^[0-9]{16}$');
