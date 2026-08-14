from pymongo import MongoClient

client = MongoClient("mongodb://admin:password@localhost:27017/")
db = client["opendata"]
collection = db["offres"]

# --- Requête 1 : répartition par type de contrat ---
print("=== Top types de contrat ===")
pipeline1 = [
    {"$group": {"_id": "$typeContratLibelle", "nb": {"$sum": 1}}},
    {"$sort": {"nb": -1}},
    {"$limit": 5},
]
for doc in collection.aggregate(pipeline1):
    print(f"  {doc['_id']}: {doc['nb']}")

# --- Requête 2 : top départements ---
print("\n=== Top 10 départements ===")
pipeline2 = [
    {"$match": {"departement": {"$ne": None}}},   # exclure les nulls
    {"$group": {"_id": "$departement", "nb": {"$sum": 1}}},
    {"$sort": {"nb": -1}},
    {"$limit": 10},
]
for doc in collection.aggregate(pipeline2):
    print(f"  Dép {doc['_id']}: {doc['nb']} offres")

# --- Requête 3 : offres CDI en Île-de-France (75, 92, 93, 78...) ---
print("\n=== Offres CDI à Paris (75) ===")
count = collection.count_documents({
    "typeContrat": "CDI",
    "departement": "75"
})
print(f"  {count} offres CDI dans le 75")

# --- Requête 4 : recherche full-text simple (offres 'analyst') ---
print("\n=== Offres avec 'analyst' dans l'intitulé ===")
count = collection.count_documents({
    "intitule": {"$regex": "analyst", "$options": "i"}   # i = insensible à la casse
})
print(f"  {count} offres 'analyst'")

client.close()