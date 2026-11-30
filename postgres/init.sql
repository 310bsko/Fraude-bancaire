-- Base clients (données fictives). Exécuté automatiquement au premier démarrage.
CREATE TABLE clients (
    client_id     SERIAL PRIMARY KEY,
    card_number   VARCHAR(16) UNIQUE NOT NULL,
    credit_limit  NUMERIC(12,2) NOT NULL,   -- plafond en XOF
    home_country  CHAR(2) NOT NULL,         -- pays habituel (code ISO)
    home_city     VARCHAR(50) NOT NULL
);

-- Pour que Debezium envoie aussi l'ancienne valeur ("before") lors d'un UPDATE
ALTER TABLE clients REPLICA IDENTITY FULL;

-- 500 clients fictifs, numéros de carte de 16 chiffres
INSERT INTO clients (card_number, credit_limit, home_country, home_city)
SELECT
    '4970' || lpad(g::text, 12, '0'),
    (ARRAY[300000, 500000, 1000000, 2000000])[1 + (g % 4)],
    (ARRAY['CI','CI','CI','SN','GH'])[1 + (g % 5)],
    (ARRAY['Abidjan','Bouaké','Yamoussoukro','Dakar','Accra'])[1 + (g % 5)]
FROM generate_series(1, 500) AS g;
