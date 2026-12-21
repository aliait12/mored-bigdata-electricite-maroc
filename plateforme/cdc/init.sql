-- Clients FICTIFS (aucune personne reelle) pour tester la capture des changements (CDC).
CREATE TABLE clients (
    id            SERIAL PRIMARY KEY,
    nom           TEXT NOT NULL,
    prenom        TEXT NOT NULL,
    ville         TEXT NOT NULL,
    email         TEXT NOT NULL UNIQUE,
    type_contrat  TEXT NOT NULL,
    puissance_kva INTEGER NOT NULL,
    modifie_le    TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- avec FULL, un UPDATE et un DELETE transportent toute l'ancienne ligne (champ "before")
ALTER TABLE clients REPLICA IDENTITY FULL;

INSERT INTO clients (nom, prenom, ville, email, type_contrat, puissance_kva) VALUES
    ('Fictif', 'Client A', 'Rabat',      'client.a@exemple.invalid', 'residentiel', 6),
    ('Fictif', 'Client B', 'Casablanca', 'client.b@exemple.invalid', 'residentiel', 9),
    ('Fictif', 'Client C', 'Sale',       'client.c@exemple.invalid', 'residentiel', 6),
    ('Fictif', 'Client D', 'Fes',        'client.d@exemple.invalid', 'professionnel', 12),
    ('Fictif', 'Client E', 'Tanger',     'client.e@exemple.invalid', 'residentiel', 3);
