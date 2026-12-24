-- Créer la base de données
CREATE DATABASE taxi_nyc;

-- Créer un nouvel utilisateur ; son mot de passe vient de la variable DB_PASSWORD
\set db_password `printf '%s' "$DB_PASSWORD"`
CREATE USER taxi_user WITH PASSWORD :'db_password';

-- Donner tous les droits sur la base taxi_nyc
GRANT ALL PRIVILEGES ON DATABASE taxi_nyc TO taxi_user;

-- Se placer dans la base taxi_nyc avant de créer les tables
\c taxi_nyc

-- Donner les droits sur le schéma public
GRANT ALL ON SCHEMA public TO taxi_user;

-- Table des utilisateurs pour l'authentification
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    username VARCHAR(255) UNIQUE NOT NULL,
    password VARCHAR(255) NOT NULL
);

-- Index pour accélérer les recherches par username
CREATE INDEX idx_users_username ON users(username);

-- Créer la table
CREATE TABLE taxi_trips (
    trip_id SERIAL PRIMARY KEY,
    VendorID INTEGER,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count INTEGER,
    trip_distance DOUBLE PRECISION,
    RatecodeID INTEGER,
    store_and_fwd_flag VARCHAR(1),
    PULocationID INTEGER,
    DOLocationID INTEGER,
    payment_type INTEGER,
    fare_amount DOUBLE PRECISION,
    extra DOUBLE PRECISION,
    mta_tax DOUBLE PRECISION,
    tip_amount DOUBLE PRECISION,
    tolls_amount DOUBLE PRECISION,
    improvement_surcharge DOUBLE PRECISION,
    total_amount DOUBLE PRECISION,
    congestion_surcharge DOUBLE PRECISION,
    Airport_fee DOUBLE PRECISION,
    cbd_congestion_fee DOUBLE PRECISION,
    trip_duration DOUBLE PRECISION,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Donner les droits sur les tables à l'utilisateur de l'application
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO taxi_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO taxi_user;
