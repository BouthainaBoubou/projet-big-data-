DROP TABLE IF EXISTS fact_livres      CASCADE;
DROP TABLE IF EXISTS dim_livre        CASCADE;
DROP TABLE IF EXISTS dim_categorie    CASCADE;
DROP TABLE IF EXISTS dim_auteur       CASCADE;
DROP TABLE IF EXISTS dim_source       CASCADE;
DROP TABLE IF EXISTS dim_langue       CASCADE;
DROP TABLE IF EXISTS dim_disponibilite CASCADE;
DROP TABLE IF EXISTS dim_date         CASCADE;
DROP TABLE IF EXISTS temp_staging     CASCADE;

--DIMENSIONS

--#dim_date
CREATE TABLE dim_date (
    date_id    SERIAL PRIMARY KEY,
    date_full  DATE        NOT NULL UNIQUE,
    annee      SMALLINT    NOT NULL,
    mois       SMALLINT    NOT NULL,   
    jour       SMALLINT    NOT NULL,   
    trimestre  SMALLINT    NOT NULL,   
    semaine    SMALLINT,               
    nom_mois   VARCHAR(20)             
);

--#dim_categorie 
CREATE TABLE dim_categorie (
    cat_id      SERIAL PRIMARY KEY,
    nom_cat     VARCHAR(100) NOT NULL UNIQUE,
    descrip     TEXT,                 
    date_creat  TIMESTAMPTZ DEFAULT NOW() 
);

--#dim_auteur
CREATE TABLE dim_auteur (
    auteur_id     SERIAL PRIMARY KEY,
    nom_auteurs   VARCHAR(255) NOT NULL UNIQUE,
    nb_livres     INT     DEFAULT 0,   
    nb_avis       BIGINT  DEFAULT 0,  
    premiere_pub  SMALLINT,            
    last_pub      SMALLINT,            
    date_maj      TIMESTAMPTZ DEFAULT NOW()  
);

--#dim_source
CREATE TABLE dim_source (
    id_src      SERIAL PRIMARY KEY,
    nom         VARCHAR(100) NOT NULL UNIQUE,  
    type        VARCHAR(20)  CHECK (type IN ('API', 'Scraping', 'Manual')),
    fiabilite   NUMERIC(4,2) CHECK (fiabilite BETWEEN 0 AND 10), 
    descrip     TEXT,
    score       NUMERIC(4,2),          
    date_ajout  TIMESTAMPTZ DEFAULT NOW()
);

--#dim_langue
CREATE TABLE dim_langue (
    id          SERIAL PRIMARY KEY,
    code_iso    VARCHAR(10) NOT NULL UNIQUE,  
    nom         VARCHAR(50),                  
    date_creat  TIMESTAMPTZ DEFAULT NOW()
);

--#dim_disponibilite
CREATE TABLE dim_disponibilite (
    id      SERIAL PRIMARY KEY,
    statut  VARCHAR(30) NOT NULL UNIQUE,  
    descrip TEXT                          
);

-- Insertion des 3 valeurs fixes de disponibilité
INSERT INTO dim_disponibilite (statut, descrip) VALUES
    ('available',   'Livre disponible à la commande'),
    ('unavailable', 'Livre actuellement épuisé'),
    ('unknown',     'Statut de disponibilité non renseigné');

--#dim_livre
CREATE TABLE dim_livre (
    livre_sk        SERIAL PRIMARY KEY,   -- surrogate key (clé artificielle)
    titre           VARCHAR(500) NOT NULL,
    isbn            VARCHAR(20),
    url             TEXT,
    pks             VARCHAR(50),          -- identifiant métier (clé naturelle)
    descrip         TEXT,
    annee_pub       SMALLINT,
    date_debut      DATE NOT NULL,        
    date_fin        DATE,                 
    est_actuelle    BOOLEAN DEFAULT TRUE  
);

-- Index pour accélérer la recherche de la version actuelle
CREATE INDEX idx_dim_livre_actuelle ON dim_livre(isbn, est_actuelle);
CREATE INDEX idx_dim_livre_titre    ON dim_livre(titre);


--#temp_staging
-- Table temporaire de transit : reçoit les données Gold brutes
CREATE TABLE temp_staging (
    staging_id      SERIAL PRIMARY KEY,
    titre           VARCHAR(500),
    auteur          VARCHAR(255),
    isbn            VARCHAR(20),
    url             TEXT,
    prix            NUMERIC(8,2),
    note_etoiles    NUMERIC(3,1),
    nb_avis         INT,
    categorie       VARCHAR(100),
    disponibilite   VARCHAR(30),
    langue          VARCHAR(10),
    annee_pub       SMALLINT,
    qualite_score   SMALLINT,
    source          VARCHAR(100),
    date_scraping   TEXT,               -- on stocke en texte, converti après
    date_insert     TIMESTAMPTZ DEFAULT NOW(),  -- quand la ligne a atterri ici
    statut_traitement VARCHAR(20) DEFAULT 'PENDING'
    
);

--#fact_livres
CREATE TABLE fact_livres (
    livre_id        SERIAL PRIMARY KEY,

    date_id         INT  REFERENCES dim_date(date_id),
    cat_id          INT  NOT NULL REFERENCES dim_categorie(cat_id),
    auteur_id       INT  REFERENCES dim_auteur(auteur_id),
    src_id          INT  NOT NULL REFERENCES dim_source(id_src),
    langue_id       INT  REFERENCES dim_langue(id),
    dispo_id        INT  REFERENCES dim_disponibilite(id),
    livre_sk        INT  REFERENCES dim_livre(livre_sk), -- lien vers dim_livre SCD

     prix            NUMERIC(8,2),
    note            NUMERIC(3,1),          -- note en étoiles (1-5)
    nb_avis         INT     DEFAULT 0,
    qualite_score   SMALLINT,  
    score_pop       NUMERIC(8,4),

      -- is_bestseller : 1 si dans le top 10 de sa catégorie par score_pop
    is_bestseller   SMALLINT DEFAULT 0 CHECK (is_bestseller IN (0,1)),

     -- promo : 1 si le prix est < 5£ (seuil arbitraire, ajustable)
    promo           SMALLINT DEFAULT 0 CHECK (promo IN (0,1)),

    date_insert     TIMESTAMPTZ DEFAULT NOW()  
);

-- Index pour accélérer les requêtes Superset les plus fréquentes
CREATE INDEX idx_fact_cat       ON fact_livres(cat_id);
CREATE INDEX idx_fact_auteur    ON fact_livres(auteur_id);
CREATE INDEX idx_fact_src       ON fact_livres(src_id);
CREATE INDEX idx_fact_date      ON fact_livres(date_id);
CREATE INDEX idx_fact_prix      ON fact_livres(prix);
CREATE INDEX idx_fact_note      ON fact_livres(note);
CREATE INDEX idx_fact_bestseller ON fact_livres(is_bestseller);