from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring, when, lower

spark = SparkSession.builder.appName("OpenDataPipeline").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.option("multiLine", "true").json("data/raw/offres_data.json")
print("Offres chargées :", df.count())

# --- Transformation 1 : sélection + aplatissement des structs ---
df_clean = df.select(
    col("id"),
    col("intitule"),
    col("typeContrat"),
    col("typeContratLibelle"),
    col("alternance"),
    col("experienceLibelle"),
    col("lieuTravail.libelle").alias("lieu"),
    col("lieuTravail.codePostal").alias("code_postal"),
    col("lieuTravail.commune").alias("commune"),
    col("entreprise.nom").alias("entreprise"),
    col("salaire.libelle").alias("salaire"),
    col("romeLibelle"),
    col("description"),
)

# département = 2 premiers chiffres du code postal
df_clean = df_clean.withColumn("departement", substring(col("code_postal"), 1, 2))

df_clean.select("intitule", "typeContrat", "lieu", "departement").show(5, truncate=40)
print("Colonnes :", df_clean.columns)
print("Total lignes :", df_clean.count())

from pyspark.sql.functions import lower, concat_ws, when, col, count, sum as _sum

# --- Transformation 2 : détecter les technos ---

# on concatène titre + description en minuscules pour chercher dedans
df_tech = df_clean.withColumn(
    "texte",
    lower(concat_ws(" ", col("intitule"), col("description")))
)

# liste des technos à détecter (clé = nom affiché, valeur = motif cherché)
technos = {
    "python": "python",
    "sql": "sql",
    "spark": "spark",
    "power_bi": "power bi",
    "tableau": "tableau",
    "dbt": "dbt",
    "airflow": "airflow",
    "aws": "aws",
    "azure": "azure",
    "gcp": "gcp",
    "snowflake": "snowflake",
    "docker": "docker",
}

# une colonne 0/1 par techno : 1 si le motif est présent dans le texte
for nom, motif in technos.items():
    df_tech = df_tech.withColumn(
        nom,
        when(col("texte").contains(motif), 1).otherwise(0)
    )

# --- Agrégation : combien d'offres demandent chaque techno ---
sommes = [ _sum(col(nom)).alias(nom) for nom in technos.keys() ]
resultat = df_tech.agg(*sommes)

print("\n=== Nombre d'offres mentionnant chaque techno (sur 1200) ===")
resultat.show(truncate=False)

from pyspark.sql.functions import count, desc

# --- Transformation 3 : analyses groupBy ---

# 1) Répartition par type de contrat
print("\n=== Répartition par type de contrat ===")
df_clean.groupBy("typeContratLibelle") \
    .agg(count("*").alias("nb_offres")) \
    .orderBy(desc("nb_offres")) \
    .show(truncate=False)

# 2) Top 10 des départements qui recrutent en data
print("\n=== Top 10 départements ===")
df_clean.groupBy("departement") \
    .agg(count("*").alias("nb_offres")) \
    .orderBy(desc("nb_offres")) \
    .show(10, truncate=False)

# 3) Top 10 des entreprises qui postent le plus
print("\n=== Top 10 entreprises ===")
df_clean.filter(col("entreprise").isNotNull()) \
    .groupBy("entreprise") \
    .agg(count("*").alias("nb_offres")) \
    .orderBy(desc("nb_offres")) \
    .show(10, truncate=False)

# 4) Part de l'alternance
print("\n=== Alternance ===")
df_clean.groupBy("alternance") \
    .agg(count("*").alias("nb_offres")) \
    .orderBy(desc("nb_offres")) \
    .show(truncate=False)

# --- Écriture en Parquet (couche 'processed') ---
df_clean.write.mode("overwrite").parquet("data/processed/offres_clean.parquet")
print("\n✓ Données écrites en Parquet dans data/processed/")

# Vérif : relire le Parquet
df_relu = spark.read.parquet("data/processed/offres_clean.parquet")
print("Lignes relues depuis Parquet :", df_relu.count())

spark.stop()