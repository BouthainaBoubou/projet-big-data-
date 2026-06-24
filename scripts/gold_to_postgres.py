
import boto3
import pandas as pd
import pyarrow.parquet as pq
import io
import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from datetime import datetime, timezone, date
import os
import sys

# Fix encodage Windows — DOIT être avant tout import
os.environ["PYTHONIOENCODING"]  = "utf-8"
os.environ["PYTHONUTF8"]        = "1"
os.environ["PGCLIENTENCODING"]  = "UTF8"

# Force la page de code UTF-8 sur Windows
if sys.platform == "win32":
    os.system("chcp 65001 > nul")
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')

# CONFIGURATION

# Connexion MinIO — même config que les fichiers de ton binôme
s3 = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='minioadmin',
    aws_secret_access_key='minioadmin123',
)
BUCKET = 'datalake'

# Connexion PostgreSQL

DB_USER = "bigdata"
DB_PASS = "bigdata123"
DB_HOST = "127.0.0.1"
DB_PORT = "5432"
DB_NAME = "books_dw"

DB_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(
    DB_URL,
    connect_args={"client_encoding": "utf8"}  # ← AJOUTE ÇA
    
)

now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
today   = date.today()  # utilisé pour SCD Type 2

# UTILITAIRE — Lire un Parquet Gold depuis MinIO

def read_gold_parquet(table_name):
    """
    Télécharge et lit le fichier Parquet d'une table Gold.
    Retourne un DataFrame vide si le fichier n'existe pas.
    """
    key = f"gold/analytics/{table_name}/data.parquet"
    try:
        # Télécharge le fichier en mémoire (pas sur disque)
        body = s3.get_object(Bucket=BUCKET, Key=key)['Body'].read()
        # Convertit les bytes Parquet → DataFrame pandas
        return pq.read_table(io.BytesIO(body)).to_pandas()
    except Exception as e:
        print(f"  Fichier introuvable : {key} ({e})")
        return pd.DataFrame()



# TEMP_STAGING
# Première zone d'atterrissage des données Gold


def load_staging(df):
    """
    Charge les données Gold brutes dans temp_staging.
    Toutes les lignes arrivent avec statut PENDING.
    On vide la table avant chaque rechargement (données temporaires).
    """
    if df.empty:
        print("  DataFrame vide — staging skippé")
        return

    print(f"\n[STAGING] {len(df)} lignes → temp_staging...")

    with engine.begin() as conn:
        # Vide la table de staging proprement
        conn.execute(text("TRUNCATE TABLE temp_staging RESTART IDENTITY"))

    # Liste des colonnes attendues dans temp_staging
    cols_staging = [
        'titre', 'auteur', 'isbn', 'url', 'prix', 'note_etoiles',
        'nb_avis', 'categorie', 'disponibilite', 'langue',
        'annee_publication', 'qualite_score', 'source', 'date_scraping'
    ]

    # Garde uniquement les colonnes présentes dans le DataFrame Gold
    cols_dispo = [c for c in cols_staging if c in df.columns]
    df_stg = df[cols_dispo].copy()

    # Renomme pour correspondre au schéma de temp_staging
    df_stg = df_stg.rename(columns={'annee_publication': 'annee_pub'})

    # Toutes les lignes démarrent avec le statut PENDING
    df_stg['statut_traitement'] = 'PENDING'
    df_stg['date_insert']       = now_str

    # Insère par blocs de 500 lignes pour éviter les timeouts
    df_stg.to_sql(
        'temp_staging', engine,
        if_exists='append',
        index=False,
        method='multi',
        chunksize=500
    )
    print(f"  {len(df_stg)} lignes insérées ✓")



#  CHARGEMENT DES DIMENSIONS


def load_dim_date(conn, dates_series):
    """
    Insère les dates uniques dans dim_date.
    Chaque date est décomposée pour faciliter les filtres Superset.
    Retourne un dict {date_string: date_id}.
    """
    mois_fr = ['Janvier','Février','Mars','Avril','Mai','Juin',
               'Juillet','Août','Septembre','Octobre','Novembre','Décembre']

    for d in dates_series.dropna().unique():
        try:
            dt = pd.to_datetime(d).date()
            conn.execute(text("""
                INSERT INTO dim_date
                    (date_full, annee, mois, jour, trimestre, semaine, nom_mois)
                VALUES (:df, :a, :m, :j, :t, :s, :nm)
                ON CONFLICT (date_full) DO NOTHING
            """), {
                "df": dt,
                "a":  dt.year,
                "m":  dt.month,
                "j":  dt.day,
                "t":  (dt.month - 1) // 3 + 1,  
                "s":  dt.isocalendar()[1],         
                "nm": mois_fr[dt.month - 1]        
            })
        except Exception:
            pass  # date invalide → on skippe sans crasher

    result = conn.execute(text(
        "SELECT date_id, CAST(date_full AS TEXT) FROM dim_date"
    ))
    return {row[1]: row[0] for row in result}


def load_dim_categorie(conn, categories):
    """
    Insère les catégories uniques.
    ON CONFLICT DO NOTHING = pas d'erreur si la catégorie existe déjà.
    Retourne {nom_cat: cat_id}.
    """
    for cat in categories:
        if pd.notna(cat) and str(cat).strip():
            conn.execute(text("""
                INSERT INTO dim_categorie (nom_cat)
                VALUES (:v)
                ON CONFLICT (nom_cat) DO NOTHING
            """), {"v": str(cat).strip()})

    result = conn.execute(text(
        "SELECT cat_id, nom_cat FROM dim_categorie"
    ))
    return {row[1]: row[0] for row in result}


def load_dim_auteur(conn, df_livres):
    """
    Insère les auteurs avec leurs stats calculées depuis le DataFrame :
    - nb_livres  : nombre de livres dans ce chargement
    - nb_avis    : total des avis sur tous ses livres
    - premiere_pub / last_pub : années min/max
    ON CONFLICT DO UPDATE = met à jour les stats si l'auteur existe déjà.
    """
    # Calcule les stats par auteur depuis le DataFrame Gold
    auteurs_stats = (
        df_livres[df_livres['auteur'].notna()]
        .groupby('auteur')
        .agg(
            nb_livres    =('titre',             'count'),
            nb_avis      =('nb_avis',           'sum'),
            premiere_pub =('annee_publication', 'min'),
            last_pub     =('annee_publication', 'max'),
        )
        .reset_index()
    )

    for _, row in auteurs_stats.iterrows():
        nom = str(row['auteur']).strip()
        if not nom:
            continue
        conn.execute(text("""
            INSERT INTO dim_auteur
                (nom_auteurs, nb_livres, nb_avis, premiere_pub, last_pub, date_maj)
            VALUES (:nom, :nl, :na, :pp, :lp, NOW())
            ON CONFLICT (nom_auteurs) DO UPDATE SET
                nb_livres    = EXCLUDED.nb_livres,
                nb_avis      = EXCLUDED.nb_avis,
                premiere_pub = EXCLUDED.premiere_pub,
                last_pub     = EXCLUDED.last_pub,
                date_maj     = NOW()
        """), {
            "nom": nom,
            "nl":  int(row['nb_livres']),
            "na":  int(row['nb_avis'])      if pd.notna(row['nb_avis'])      else 0,
            "pp":  int(row['premiere_pub']) if pd.notna(row['premiere_pub']) else None,
            "lp":  int(row['last_pub'])     if pd.notna(row['last_pub'])     else None,
        })

    result = conn.execute(text(
        "SELECT auteur_id, nom_auteurs FROM dim_auteur"
    ))
    return {row[1]: row[0] for row in result}


def load_dim_source(conn, sources):
    """
    Insère les sources en devinant le type (API ou Scraping) depuis le nom.
    Retourne {nom_source: id_src}.
    """
    type_map = {
        'openlibrary_org':    'API',
        'openlibrary.org':    'API',
        'books_toscrape_com': 'Scraping',
        'books.toscrape.com': 'Scraping',
    }
    for src in sources:
        src_str  = str(src).strip()
        src_type = type_map.get(src_str, 'Scraping')  # Scraping par défaut
        conn.execute(text("""
            INSERT INTO dim_source (nom, type, fiabilite, date_ajout)
            VALUES (:nom, :type, :fid, NOW())
            ON CONFLICT (nom) DO NOTHING
        """), {"nom": src_str, "type": src_type, "fid": 8.0})

    result = conn.execute(text("SELECT id_src, nom FROM dim_source"))
    return {row[1]: row[0] for row in result}


def load_dim_langue(conn, langues):
    """
    Insère les codes langue avec leur nom complet.
    Retourne {code_iso: id}.
    """
    noms_langue = {
        'en': 'English',    'fr': 'Français',  'es': 'Español',
        'de': 'Deutsch',    'it': 'Italiano',  'ar': 'العربية',
        'ja': '日本語',      'zh': '中文',       'pt': 'Português',
        'ru': 'Русский',    'nl': 'Nederlands', 'ko': '한국어'
    }
    for lang in langues:
        if pd.notna(lang) and str(lang).strip():
            code = str(lang).strip()
            conn.execute(text("""
                INSERT INTO dim_langue (code_iso, nom)
                VALUES (:code, :nom)
                ON CONFLICT (code_iso) DO NOTHING
            """), {"code": code, "nom": noms_langue.get(code, code)})

    result = conn.execute(text("SELECT id, code_iso FROM dim_langue"))
    return {row[1]: row[0] for row in result}


def load_dim_disponibilite(conn):
    """
    dim_disponibilite est statique (déjà insérée dans le SQL).
    On lit juste le mapping {statut: id}.
    """
    result = conn.execute(text("SELECT id, statut FROM dim_disponibilite"))
    return {row[1]: row[0] for row in result}


def load_dim_livre_scd(conn, df):
    """
    Gestion SCD Type 2 pour dim_livre :
    - Nouveau livre (isbn inconnu)  → INSERT (est_actuelle=TRUE)
    - Livre existant SANS changement → on garde le SK existant
    - Livre existant AVEC changement → on ferme l'ancienne ligne
      (date_fin=aujourd'hui, est_actuelle=FALSE) puis INSERT nouvelle ligne
    Cela préserve tout l'historique des modifications.
    Retourne {isbn: livre_sk}.
    """
    # Récupère les versions actuellement actives
    existing = conn.execute(text("""
        SELECT livre_sk, isbn, titre, url
        FROM dim_livre
        WHERE est_actuelle = TRUE
    """)).fetchall()

    # Dict pour comparer rapidement : {isbn: {sk, titre, url}}
    existing_map = {
        row[1]: {'sk': row[0], 'titre': row[2], 'url': row[3]}
        for row in existing if row[1]
    }

    sk_map = {}  # {isbn: livre_sk} — résultat final

    # Déduplique par isbn pour ne traiter chaque livre qu'une fois
    for _, row in df.drop_duplicates(subset=['isbn']).iterrows():
        isbn  = str(row.get('isbn',  '') or '').strip() or None
        titre = str(row.get('titre', '') or '').strip()
        url   = str(row.get('url',   '') or '').strip() or None
        annee = int(row['annee_publication']) \
                if pd.notna(row.get('annee_publication')) else None

        if isbn and isbn in existing_map:
            ancien = existing_map[isbn]
            if ancien['titre'] != titre or ancien['url'] != url:
                # Quelque chose a changé → SCD Type 2
                # 1) Ferme l'ancienne version
                conn.execute(text("""
                    UPDATE dim_livre
                    SET date_fin = :today, est_actuelle = FALSE
                    WHERE livre_sk = :sk
                """), {"today": today, "sk": ancien['sk']})
                # 2) Crée la nouvelle version
                result = conn.execute(text("""
                    INSERT INTO dim_livre
                        (titre, isbn, url, annee_pub, date_debut, est_actuelle)
                    VALUES (:t, :i, :u, :ap, :dd, TRUE)
                    RETURNING livre_sk
                """), {"t": titre, "i": isbn, "u": url,
                       "ap": annee, "dd": today})
                sk_map[isbn] = result.fetchone()[0]
            else:
                # Rien n'a changé → on réutilise le SK existant
                sk_map[isbn] = ancien['sk']
        else:
            # Nouveau livre → INSERT simple
            result = conn.execute(text("""
                INSERT INTO dim_livre
                    (titre, isbn, url, annee_pub, date_debut, est_actuelle)
                VALUES (:t, :i, :u, :ap, :dd, TRUE)
                RETURNING livre_sk
            """), {"t": titre, "i": isbn, "u": url,
                   "ap": annee, "dd": today})
            new_sk = result.fetchone()[0]
            if isbn:
                sk_map[isbn] = new_sk

    return sk_map

#  CHARGEMENT DE LA TABLE DE FAITS

def compute_score_pop(note, nb_avis):
    """
    score_pop = note × log(nb_avis + 1)
    Récompense les livres bien notés ET beaucoup commentés.
    log(1) = 0 donc si nb_avis = 0, score_pop = 0.
    """
    try:
        return round(float(note) * np.log(float(nb_avis) + 1), 4)
    except Exception:
        return 0.0


def load_fact_livres(df):
    """
    Charge la table de faits fact_livres.
    1. Passe par temp_staging (zone tampon)
    2. Charge toutes les dimensions
    3. Construit la fact avec les FK + colonnes calculées
    4. Insère dans PostgreSQL
    5. Marque le staging DONE
    """
    if df.empty:
        print("  livres_flat vide — fact skippé")
        return

    #  charger le staging d'abord 
    load_staging(df)

    print(f"\n[FACT] Chargement de {len(df)} lignes dans fact_livres...")

    with engine.begin() as conn:

        # Vide fact_livres avant rechargement complet
        conn.execute(text(
            "TRUNCATE TABLE fact_livres RESTART IDENTITY CASCADE"
        ))

        #  Charger toutes les dimensions 
        map_date   = load_dim_date(conn,
                        df.get('date_scraping', pd.Series()))
        map_cat    = load_dim_categorie(conn,
                        df['categorie'].dropna().unique())
        map_auteur = load_dim_auteur(conn, df)
        map_src    = load_dim_source(conn,
                        df['source'].dropna().unique())
        map_langue = load_dim_langue(conn,
                        df['langue'].dropna().unique()
                        if 'langue' in df.columns else [])
        map_dispo  = load_dim_disponibilite(conn)
        map_livre  = load_dim_livre_scd(conn, df)

        print("  Dimensions chargées ✓")

        #  Construire le DataFrame fact 
        fact = pd.DataFrame()

        # Helper : convertit une date en date_id
        def get_date_id(val):
            if pd.isna(val):
                return None
            try:
                return map_date.get(str(pd.to_datetime(val).date()))
            except Exception:
                return None

        # Remplace chaque valeur texte par son ID de dimension
        fact['date_id']   = df.get('date_scraping',
                                pd.Series()).map(get_date_id)
        fact['cat_id']    = df['categorie'].map(
                                lambda x: map_cat.get(x))
        fact['auteur_id'] = df['auteur'].map(
                                lambda x: map_auteur.get(
                                    str(x).strip()) if pd.notna(x) else None)
        fact['src_id']    = df['source'].map(
                                lambda x: map_src.get(str(x)))
        fact['langue_id'] = df['langue'].map(
                                lambda x: map_langue.get(
                                    str(x)) if pd.notna(x) else None) \
                            if 'langue' in df.columns else None
        fact['dispo_id']  = df['disponibilite'].map(
                                lambda x: map_dispo.get(str(x))
                                if pd.notna(x) else map_dispo.get('unknown'))
        fact['livre_sk']  = df['isbn'].map(
                                lambda x: map_livre.get(
                                    str(x).strip()) if pd.notna(x) else None)

        # Mesures numériques
        fact['prix']          = pd.to_numeric(df.get('prix'),
                                    errors='coerce')
        fact['note']          = pd.to_numeric(df.get('note_etoiles'),
                                    errors='coerce')
        fact['nb_avis']       = pd.to_numeric(df.get('nb_avis'),
                                    errors='coerce').fillna(0).astype(int)
        fact['qualite_score'] = pd.to_numeric(df.get('qualite_score'),
                                    errors='coerce')

        # score_pop = note × log(nb_avis + 1)
        fact['score_pop'] = fact.apply(
            lambda r: compute_score_pop(r['note'], r['nb_avis']), axis=1
        )

        # is_bestseller : top 10 par catégorie selon score_pop
        df_tmp = fact[['cat_id', 'score_pop']].copy()
        df_tmp['rang'] = df_tmp.groupby('cat_id')['score_pop'] \
                                .rank(method='first', ascending=False)
        fact['is_bestseller'] = (df_tmp['rang'] <= 10).astype(int)

        # promo : 1 si prix < 5 £
        fact['promo']       = (fact['prix'].fillna(999) < 5).astype(int)
        fact['date_insert'] = now_str

        #  Insérer dans PostgreSQL 
        fact.to_sql(
            'fact_livres', engine,
            if_exists='append',
            index=False,
            method='multi',
            chunksize=500
        )

        # Marquer staging comme DONE 
        conn.execute(text(
            "UPDATE temp_staging SET statut_traitement = 'DONE'"
        ))

        # Rapport final 
        print(f"  {len(fact)} lignes insérées dans fact_livres ✓")
        print(f"  Bestsellers    : {fact['is_bestseller'].sum()}")
        print(f"  En promo (<5£) : {fact['promo'].sum()}")
        print(f"  Score pop moy  : {fact['score_pop'].mean():.2f}")



# CHARGEMENT DES TABLES KPI GOLD

def load_gold_kpi_tables():
    """
    Charge les 4 tables KPI Gold agrégées directement dans PostgreSQL.
    if_exists='replace' : recrée la table à chaque run (simple et propre).
    """
    tables = {
        'kpi_par_categorie':  'gold_kpi_categorie',
        'distribution_notes': 'gold_distribution_notes',
        'top_livres_chers':   'gold_top_livres',
        'kpi_par_auteur':     'gold_kpi_auteur',
    }
    for gold_name, pg_name in tables.items():
        df = read_gold_parquet(gold_name)
        if df.empty:
            print(f"  {gold_name} vide — skippé")
            continue
        df['loaded_at'] = now_str
        df.to_sql(
            pg_name, engine,
            if_exists='replace',
            index=False,
            method='multi',
            chunksize=500
        )
        print(f"  ✓ {pg_name} : {len(df)} lignes")


# POINT D'ENTRÉE


if __name__ == "__main__":
    print("=" * 60)
    print("GOLD → POSTGRESQL — Chargement Data Warehouse")
    print(f"Run : {now_str}")
    print("=" * 60)

    print("\n[1/2] Schéma en étoile (staging + dims + fact)...")
    df_flat = read_gold_parquet('livres_flat')
    load_fact_livres(df_flat)

    print("\n[2/2] Tables KPI Gold...")
    load_gold_kpi_tables()

    print("\n Data Warehouse chargé avec succès !")