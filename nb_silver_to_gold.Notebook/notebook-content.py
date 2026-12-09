# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "492de895-bdae-4b00-9c9f-afcc8e889804",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "d86663e1-4bb2-4b6b-9b25-0a61566832d7",
# META       "known_lakehouses": [
# META         {
# META           "id": "492de895-bdae-4b00-9c9f-afcc8e889804"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.read.table("lh_silver.dbo.tb_world_population")
anos = sorted(int(c.split("_")[1]) for c in df.columns if c.startswith("populacao_"))

def salvar(df_out, nome):
    (df_out.withColumn("data_carga", F.current_timestamp())
        .write.mode("overwrite").format("delta")
        .option("overwriteSchema", "true")
        .saveAsTable(f"lh_gold.dbo.{nome}"))
    print(f"{nome}: {df_out.count()} linhas")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Dimensões
dim_continente = (df.select("continente").distinct()
    .withColumn("sk_continente", F.row_number().over(Window.orderBy("continente"))))

dim_pais = (df.join(dim_continente, "continente")
    .select("cca3", "pais", "capital", "sk_continente", "area_km2"))

dim_ano = spark.createDataFrame([(a,) for a in anos], "ano INT")

salvar(dim_continente, "dim_continente")
salvar(dim_pais, "dim_pais")
salvar(dim_ano, "dim_ano")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fato: população por país e ano (unpivot das colunas populacao_AAAA)
stack = "stack({}, {}) as (ano, populacao)".format(
    len(anos), ", ".join(f"{a}, populacao_{a}" for a in anos))

fato_populacao = (df.select("cca3", F.expr(stack))
    .filter(F.col("populacao").isNotNull())
    .withColumn("ano", F.col("ano").cast("int")))

# Fato: indicadores de 2022 (um registro por país)
fato_indicadores_2022 = df.select("cca3", "rank", "densidade_km2",
    "taxa_crescimento", "percentual_populacao_mundial")

salvar(fato_populacao, "fato_populacao")
salvar(fato_indicadores_2022, "fato_indicadores_2022")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Validação: a Gold deve bater com a Silver
pop_silver = df.agg(F.sum("populacao_2022")).first()[0]
pop_gold = fato_populacao.filter("ano = 2022").agg(F.sum("populacao")).first()[0]
assert pop_silver == pop_gold, f"Divergência: {pop_silver} x {pop_gold}"
assert dim_pais.count() == df.count(), "dim_pais não tem todos os países"
print("Gold OK – população 2022:", f"{pop_gold:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
