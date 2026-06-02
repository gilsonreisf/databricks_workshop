# Databricks notebook source
# MAGIC %md
# MAGIC # Publicação da Gold — task final do job
# MAGIC Executa **apenas se o gate de qualidade passou** (controlado pelo condition_task).
# MAGIC Aqui você faria a publicação/otimização final. Para o workshop, registramos um
# MAGIC resumo das tabelas Gold como evidência de promoção bem-sucedida.

# COMMAND ----------

dbutils.widgets.text("catalog", "db_seguros_workshop", "Catálogo")
dbutils.widgets.text("gold_schema", "gold", "Schema Gold")
catalog = dbutils.widgets.get("catalog").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
spark.sql("USE CATALOG IDENTIFIER(:cat)", args={"cat": catalog})

# COMMAND ----------

print("✅ Gate de qualidade aprovado — publicando Gold.\n")
tabelas = [r.tableName for r in spark.sql("SHOW TABLES IN IDENTIFIER(:s)", args={"s": gold_schema}).collect()]
for t in tabelas:
    n = spark.table(f"{gold_schema}.{t}").count()
    print(f"  gold.{t:30} {n:>8} linhas")

print("\nMarcando publicação como concluída (exemplo de 'data contract' satisfeito).")
