# Taxi ETA ML Platform

Estimer la durée d'un trajet de taxi new-yorkais : préparation des données avec PySpark, modèle Gradient Boosted Trees, API FastAPI et stockage des prédictions dans PostgreSQL.

Projet d'apprentissage en data engineering, sur les données publiques de la [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Vue d'ensemble

```mermaid
flowchart LR
  A[Fichier Parquet<br/>NYC Taxi] --> B[Bronze<br/>DAG Airflow]
  A --> C[Silver<br/>notebook PySpark]
  C --> D[(PostgreSQL)]
  C --> E[Entraînement<br/>GBTRegressor]
  E --> F[API FastAPI]
  D --> F
  F --> D
```

- **Bronze** : le DAG `ingest_bronze_taxi` recopie le fichier brut (environ 3,5 millions de trajets, 20 colonnes).
- **Silver** : le notebook retire les valeurs nulles et aberrantes (distance, durée, passagers, règle IQR) et ajoute la durée, l'heure, le jour et la vitesse.
- **Modèle** : `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, puis `GBTRegressor` (100 itérations).
- **API** : authentification JWT, prédiction enregistrée dans `eta_predictions`, deux analyses SQL.

## Résultats

| Mesure, sur 507 371 trajets de test | Valeur |
|---|---|
| Erreur absolue moyenne | 0,51 min |
| RMSE | 1,14 min |
| R² | 0,9769 |

> [!WARNING]
> Ces scores sont trop optimistes. La variable `speed` est calculée à partir de la durée réelle, c'est-à-dire de la valeur à prédire. Le prix, le pourboire et le total ne sont connus qu'après la course. Au moment d'une vraie prédiction, l'API remplace la vitesse par 10 mph : son erreur réelle n'a pas été mesurée.

La correction à faire est de réentraîner sans `speed` ni montants, puis de comparer à une règle simple (distance divisée par la vitesse moyenne de l'heure).

## Démarrage

Prérequis : Python 3.11, Java 17, PostgreSQL.

```bash
git clone https://github.com/manalfarouq/Taxi-ETL-ML-Platform.git
cd Taxi-ETL-ML-Platform
pip install -r requirements.txt
cp .env.example .env        # remplir les mots de passe et la clé JWT
set -a; . ./.env; set +a    # init.sql lit DB_PASSWORD
psql -U postgres -f init.sql
python -c "from app.db.db_connection import Base, engine; import app.models.prediction, app.models.user; Base.metadata.create_all(engine)"
```

La dernière ligne crée la table des prédictions. `init.sql` crée l'utilisateur `taxi_user` avec le mot de passe `DB_PASSWORD` de `.env`.

1. Télécharger un mois de trajets « Yellow Taxi » (Parquet) sur le site de la TLC.
2. Exécuter `ML/notebook/main.ipynb` : il produit la table Silver et le modèle, qui n'est pas versionné.
3. Lancer l'API depuis la racine :

```bash
uvicorn app.main:app --reload
```

Documentation interactive : `http://localhost:8000/docs`. `docker compose up` démarre seulement PostgreSQL et Airflow, pas l'API.

## API

| Route | Rôle |
|---|---|
| `POST /auth/register`, `POST /auth/login` | compte et jeton JWT |
| `POST /predict/` | durée estimée (jeton requis) |
| `GET /analytics/avg-duration-by-hour` | durée moyenne par heure |
| `GET /analytics/payment-analysis` | statistiques par type de paiement |

## Tests

`pytest` lance trois tests de l'API. Ils demandent une base PostgreSQL démarrée et le modèle entraîné ; ils créent leur propre compte, avec un mot de passe aléatoire.

## Limites

- Fuite de données décrite plus haut.
- Les mots de passe sont enregistrés en clair : à hacher avant tout usage réel.
- Le DAG Airflow couvre l'étape Bronze ; Silver et l'entraînement restent dans le notebook.
- `api.py`, à la racine, est un ancien essai qui n'est pas utilisé par l'application.
