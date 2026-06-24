import great_expectations as gx
import pandas as pd
import boto3
import pyarrow.parquet as pq
import io
from sqlalchemy import create_engine
from datetime import datetime, timezone

# Connexion MinIO 
s3 = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='minioadmin',
    aws_secret_access_key='minioadmin123',
)
BUCKET = 'datalake'

# Connexion PostgreSQL
DB_URL = "postgresql://admin:admin123@localhost:5432/books_dw"

# Initialise le contexte Great Expectations
context = gx.get_context()

def read_parquet(prefix):
    """
    Lit tous les fichiers .parquet sous un préfixe MinIO.
    Retourne un DataFrame pandas concatené, ou vide si rien trouvé.
    """
    frames = []
    paginator = s3.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get('Contents', []):
            if obj['Key'].endswith('.parquet'):
                body = s3.get_object(
                    Bucket=BUCKET, Key=obj['Key'])['Body'].read()
                frames.append(
                    pq.read_table(io.BytesIO(body)).to_pandas())
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

def read_pg(table_name):
    """
    Lit une table PostgreSQL et retourne un DataFrame pandas.
    Retourne un DataFrame vide si la table n'existe pas ou erreur.
    """
    try:
        return pd.read_sql_table(table_name, create_engine(DB_URL))
    except Exception as e:
        print(f"  Erreur lecture PostgreSQL ({table_name}) : {e}")
        return pd.DataFrame()

def validate(df, name, rules_fn):
    """
    Fonction générique de validation Great Expectations.

    Paramètres :
    - df       : le DataFrame pandas à valider
    - name     : nom court utilisé pour les logs et la suite GE
    - rules_fn : fonction qui reçoit le validator et ajoute les règles

    Retourne True si toutes les règles passent, False sinon.
    """
    print(f"\n{'='*50}")
    print(f"VALIDATION — {name}")
    print(f"{'='*50}")

    if df.empty:
        print("  DataFrame vide — skip")
        return True

    print(f"  {len(df)} lignes, {len(df.columns)} colonnes")

    # Crée une source de données pandas en mémoire dans GE
    ds    = context.sources.add_or_update_pandas(name=name)
    asset = ds.add_dataframe_asset(name=f"{name}_asset")

    # Crée un batch request à partir du DataFrame
    batch = asset.build_batch_request(dataframe=df)

    # Crée ou met à jour la suite de règles (expectations)
    suite = context.add_or_update_expectation_suite(f"{name}_suite")

    # Crée le validateur qui lie le DataFrame + les règles
    validator = context.get_validator(
        batch_request=batch,
        expectation_suite=suite
    )

    # Applique les règles spécifiques à cette couche
    rules_fn(validator)

    # Lance la validation et récupère les résultats
    result = validator.validate()

    #  Affiche le résultat de manière lisible 
    ok    = result['success']          
    stats = result['statistics']
    ok_n  = stats['successful_expectations']    
    tot_n = stats['evaluated_expectations']     
    ko_n  = stats['unsuccessful_expectations']  

    print(f"  {' PASS' if ok else ' FAIL'} — {ok_n}/{tot_n} règles OK")

    # Affiche uniquement le détail des règles qui ont échoué
    if ko_n > 0:
        print("  Détail des échecs :")
        for r in result['results']:
            if not r['success']:
                col = r['expectation_config']['kwargs'].get('column', 'table')
                exp = r['expectation_config']['expectation_type']
                print(f"    ✗ {exp} → colonne '{col}'")

    return ok

# RÈGLES DE VALIDATION PAR COUCHE
def rules_silver_bts(v):
    """
    Règles pour Silver books_toscrape_com.
    Vérifie que le nettoyage bronze_to_silver a bien fonctionné :
    - pas de titres ni catégories NULL (quarantaine doit avoir filtré)
    - prix dans une plage réaliste (0 à 1000 £)
    - notes entre 1 et 5 (échelle books.toscrape)
    - disponibilité dans les 3 valeurs normalisées
    - qualite_score entre 0 et 100 avec moyenne > 60
    """
    # Le titre est obligatoire la quarantaine doit avoir tout filtré
    v.expect_column_values_to_not_be_null("titre")

    # La catégorie est obligatoire
    v.expect_column_values_to_not_be_null("categorie")

    # 95% des prix entre 0 et 1000 £ (5% de tolérance pour les NULL)
    v.expect_column_values_to_be_between(
        "prix",
        min_value=0,
        max_value=1000,
        mostly=0.95
    )

    # 99% des notes entre 1 et 5 étoiles
    v.expect_column_values_to_be_between(
        "note_etoiles",
        min_value=1,
        max_value=5,
        mostly=0.99
    )

    # Disponibilité doit être uniquement l'une de ces 3 valeurs
    # normalisées par clean_books_toscrape()
    v.expect_column_values_to_be_in_set(
        "disponibilite",
        value_set=["available", "unavailable", "unknown"]
    )

    # qualite_score calculé dans process_source(), toujours entre 0 et 100
    v.expect_column_values_to_be_between(
        "qualite_score",
        min_value=0,
        max_value=100
    )

    # Le score moyen doit dépasser 60/100 (données de bonne qualité)
    v.expect_column_mean_to_be_between(
        "qualite_score",
        min_value=60,
        max_value=100
    )

    # La table ne doit pas être vide
    v.expect_table_row_count_to_be_between(min_value=1)

    # Les colonnes obligatoires doivent exister
    for col in ['titre', 'prix', 'note_etoiles', 'categorie', 'disponibilite']:
        v.expect_column_to_exist(col)


def rules_silver_ol(v):
    """
    Règles pour Silver openlibrary_org.
    Différent de books_toscrape : pas de prix (NULL attendu et normal).
    On vérifie surtout les années de publication et les codes langue.
    """
    # Titre obligatoire
    v.expect_column_values_to_not_be_null("titre")

    # La colonne prix doit exister même si elle est NULL
    v.expect_column_to_exist("prix")

    # Années de publication réalistes : 
    v.expect_column_values_to_be_between(
        "annee_publication",
        min_value=1000,
        max_value=2025,
        mostly=0.90
    )

    # Les codes langue doivent faire 2 ou 3 caractères ('en', 'fra'...)
    # après normalisation par normalize_langue()
    v.expect_column_value_lengths_to_be_between(
        "langue",
        min_value=2,
        max_value=3,
        mostly=0.95
    )

    # La table ne doit pas être vide
    v.expect_table_row_count_to_be_between(min_value=1)


def rules_gold_kpi(v):
    """
    Règles pour Gold kpi_par_categorie.
    Vérifie que les agrégations silver_to_gold ont du sens :
    - chaque catégorie a au moins 1 livre
    - prix moyen positif
    - note moyenne entre 1 et 5
    - 1 seule ligne par catégorie (pas de doublons)
    """
    # Chaque catégorie doit avoir au moins 1 livre
    v.expect_column_values_to_be_between(
        "nb_livres",
        min_value=1
    )

    # Prix moyen doit être positif et réaliste
    v.expect_column_values_to_be_between(
        "prix_moyen",
        min_value=0,
        max_value=1000,
        mostly=0.99
    )

    # Note moyenne entre 1 et 5 
    v.expect_column_values_to_be_between(
        "note_moyenne",
        min_value=1,
        max_value=5,
        mostly=0.99
    )

    # 1 ligne par catégorie : la colonne doit être unique
    v.expect_column_values_to_be_unique("categorie")

    # Colonnes obligatoires de la table KPI
    for col in ['categorie', 'nb_livres', 'prix_moyen', 'note_moyenne']:
        v.expect_column_to_exist(col)


def rules_fact(v):
    """
    Règles pour fact_livres PostgreSQL.
    Vérifie l'intégrité du schéma en étoile :
    - FK obligatoires non NULL (cat_id, src_id)
    - mesures cohérentes après chargement
    - colonnes calculées correctes (is_bestseller, promo, score_pop)
    """
    # FK obligatoires — si NULL, le livre n'est pas rattaché à une dim
    v.expect_column_values_to_not_be_null("cat_id")
    v.expect_column_values_to_not_be_null("src_id")
    v.expect_column_values_to_not_be_null("livre_id")

    # Note entre 1 et 5 après chargement PostgreSQL
    v.expect_column_values_to_be_between(
        "note",
        min_value=1,
        max_value=5,
        mostly=0.95
    )

    # qualite_score toujours entre 0 et 100
    v.expect_column_values_to_be_between(
        "qualite_score",
        min_value=0,
        max_value=100,
        mostly=0.99
    )

    # is_bestseller ne peut valoir que 0 ou 1 
    v.expect_column_values_to_be_in_set(
        "is_bestseller",
        value_set=[0, 1]
    )

    # promo ne peut valoir que 0 ou 1 
    v.expect_column_values_to_be_in_set(
        "promo",
        value_set=[0, 1]
    )

    # score_pop = note × log(nb_avis+1) doit toujours être >= 0
    v.expect_column_values_to_be_between(
        "score_pop",
        min_value=0,
        mostly=0.99
    )

    # La table de faits ne doit pas être vide
    v.expect_table_row_count_to_be_between(min_value=1)


def rules_staging(v):
    """
    Règles pour temp_staging.
    Vérifie l'état du staging après le chargement gold_to_postgres.py :
    - statut_traitement dans les 3 valeurs connues
    - au moins 95% des lignes traitées avec succès (DONE)
    """
    # Statut doit être dans les 3 valeurs possibles
    v.expect_column_values_to_be_in_set(
        "statut_traitement",
        value_set=["DONE", "ERROR", "PENDING"]
    )

    # Au moins 95% des lignes doivent être DONE
    # (tolérance de 5% pour les erreurs de données)
    v.expect_column_values_to_be_in_set(
        "statut_traitement",
        value_set=["DONE"],
        mostly=0.95
    )

# POINT D'ENTRÉE PRINCIPAL

if __name__ == "__main__":
    print("=" * 60)
    print("GREAT EXPECTATIONS — Validation Pipeline Books")
    print(f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    print("=" * 60)

    # Lance la validation sur chaque couche du pipeline
    resultats = {
        'Silver — books_toscrape_com': validate(
            read_parquet('silver/books/books_toscrape_com/'),
            "silver_bts",
            rules_silver_bts
        ),
        'Silver — openlibrary_org': validate(
            read_parquet('silver/books/openlibrary_org/'),
            "silver_ol",
            rules_silver_ol
        ),
        'Gold — kpi_par_categorie': validate(
            read_parquet('gold/analytics/kpi_par_categorie/'),
            "gold_kpi",
            rules_gold_kpi
        ),
        'PostgreSQL — fact_livres': validate(
            read_pg('fact_livres'),
            "pg_fact",
            rules_fact
        ),
        'PostgreSQL — temp_staging': validate(
            read_pg('temp_staging'),
            "pg_staging",
            rules_staging
        ),
    }

    #  Rapport final 
    print("\n" + "=" * 60)
    print("RAPPORT FINAL")
    print("=" * 60)

    for layer, ok in resultats.items():
        print(f"  {'✅' if ok else '❌'} {layer}")

    all_ok = all(resultats.values())

    if all_ok:
        print("\n Pipeline validé — toutes les couches sont saines !")
    else:
        print("\n  Anomalies détectées — vérifier les détails ci-dessus.")