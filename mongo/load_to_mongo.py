import pandas as pd
from pymongo import MongoClient

# --- Lire le Parquet ---
df = pd.read_parquet("data/processed/offres_clean.parquet")
print(f"{len(df)} offres lues depuis Parquet")

# --- Connexion MongoDB ---
client = MongoClient("mongodb://admin:password@localhost:27017/")
db = client["opendata"]           # la base
collection = db["offres"]         # la collection

# --- Vider la collection avant de recharger (idempotence) ---
collection.delete_many({})

# --- Insérer les documents ---
records = df.to_dict(orient="records")   # DataFrame -> liste de dicts
collection.insert_many(records)
print(f"{collection.count_documents({})} documents insérés dans MongoDB")

client.close()