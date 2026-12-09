# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "fe9b2433-a712-4889-b3f0-8477044bc532",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "d86663e1-4bb2-4b6b-9b25-0a61566832d7",
# META       "known_lakehouses": [
# META         {
# META           "id": "9e4a5367-4ec4-4a92-841d-4442790d4c2d"
# META         },
# META         {
# META           "id": "fe9b2433-a712-4889-b3f0-8477044bc532"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# 
# ![Mapa Mundi](https://upload.wikimedia.org/wikipedia/commons/8/80/World_map_-_low_resolution.svg)
#                                 
# #### WORLD POPULATION


# CELL ********************


import pandas as pd

df_bronze = pd.read_csv("/lakehouse/default/Files/Dell-G3/world_population.csv", sep=';')
display(df_bronze)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **ETL World Population 2022**

# CELL ********************

## Spark 
df_bronze = (spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("sep", ";")
    .csv("Files/Dell-G3/world_population.csv", sep=';')
    
    )
display(df_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, DoubleType

# 1. Padronizar nomes de colunas (snake_case, sem caracteres especiais)
mapa_colunas = {
    "Rank": "rank",
    "CCA3": "cca3",
    "Country/Territory": "pais",
    "Capital": "capital",
    "Continent": "continente",
    "2022 Population": "populacao_2022",
    "2020 Population": "populacao_2020",
    "2015 Population": "populacao_2015",
    "2010 Population": "populacao_2010",
    "2000 Population": "populacao_2000",
    "1990 Population": "populacao_1990",
    "1980 Population": "populacao_1980",
    "1970 Population": "populacao_1970",
    "Area (km²)": "area_km2",
    "Density (per km²)": "densidade_km2",
    "Growth Rate": "taxa_crescimento",
    "World Population Percentage": "percentual_populacao_mundial",
}
df_silver = df_bronze.select([F.col(f"`{c}`").alias(mapa_colunas.get(c, c)) for c in df_bronze.columns])

# 2. Tipos corretos
for c in [c for c in df_silver.columns if c.startswith("populacao_")] + ["area_km2"]:
    df_silver = df_silver.withColumn(c, F.col(c).cast(LongType()))
for c in ["densidade_km2", "taxa_crescimento", "percentual_populacao_mundial"]:
    df_silver = df_silver.withColumn(c, F.regexp_replace(F.col(c).cast("string"), ",", ".").cast(DoubleType()))
df_silver = df_silver.withColumn("rank", F.col("rank").cast("int"))

# 2b. Correção: taxa_crescimento veio x10 em 171 países; densidade recalculada (100 nulos e x10)
df_silver = df_silver.withColumn("taxa_crescimento", F.when(F.col("taxa_crescimento") > 2, F.col("taxa_crescimento") / 10).otherwise(F.col("taxa_crescimento")))
df_silver = df_silver.withColumn("densidade_km2", F.round(F.col("populacao_2022") / F.col("area_km2"), 4))

# 3. Limpeza: espaços, duplicados, chave nula
df_silver = (df_silver
    .withColumn("pais", F.trim("pais"))
    .withColumn("capital", F.trim("capital"))
    .withColumn("continente", F.trim("continente"))
    .filter(F.col("cca3").isNotNull())
    .dropDuplicates(["cca3"])
    .withColumn("data_carga", F.current_timestamp())
)

df_silver.printSchema()
display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Contagem de nulos por coluna.
display(df_silver.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df_silver.columns]))

#Checagens básicas.
total = df_silver.count()
distintos = df_silver.select("cca3").distinct().count()
soma_pct = df_silver.agg(F.round(F.sum("percentual_populacao_mundial"), 2)).first()[0]
soma_pct 
print(f"linha: {total} | cca3: {distintos} | Soma % mundial: {soma_pct}")

#Validação de qualidade dos dados.
assert total == distintos, "existem cca3 duplicados"
assert df_silver.filter(F.col("populacao_2022") <= 0).count() == 0, "Populacao 2022 inválida!"
assert df_silver.filter(~F.col("taxa_crescimento").between(0.8, 1.2)).count() == 0, "taxa_crescimento fora da faixa"
assert df_silver.filter(F.col("densidade_km2").isNull()).count() == 0, "densidade nula"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM lh_silver.dbo.tb_world_population LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(df_silver.write
    .mode("overwrite")
    .format("delta")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_silver.dbo.tb_world_population"))

print(f"Silver gravada: {spark.read.table('lh_silver.dbo.tb_world_population').count()} linhas")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("DROP TABLE IF EXISTS lh_silver.dbo.dbtable_world_population")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
