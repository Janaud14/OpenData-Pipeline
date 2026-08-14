from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("OpenDataPipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")  # moins de bruit

# --- Charger le JSON brut ---
df = spark.read.option("multiLine", "true").json("data/raw/offres_data.json")

# --- Explorer ---
print("Nombre d'offres :", df.count())
print("\n--- Schéma (structure des données) ---")
df.printSchema()

print("\n--- Aperçu de 5 offres (quelques colonnes) ---")
df.select("intitule", "typeContrat", "lieuTravail").show(5, truncate=50)

spark.stop()