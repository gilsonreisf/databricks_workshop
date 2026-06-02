# Databricks notebook source
# MAGIC %md
# MAGIC # Gate de Qualidade (DQX) — task do job orquestrador
# MAGIC Roda as regras DQX sobre `silver.clientes`, grava as tabelas de resultado em `ops`
# MAGIC e define o valor de task **`quality_passed`** (true/false) lido pelo `condition_task`.
# MAGIC Não lança exceção: quem decide o caminho é o condition_task no job.

# COMMAND ----------

# MAGIC %pip install --quiet databricks-labs-dqx==0.13.0
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "db_seguros_workshop", "Catálogo")
dbutils.widgets.text("silver_schema", "silver", "Schema Silver")
dbutils.widgets.text("ops_schema", "ops", "Schema Ops")
dbutils.widgets.text("threshold", "0.10", "Limite de taxa de erro")
catalog = dbutils.widgets.get("catalog").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
ops_schema = dbutils.widgets.get("ops_schema").strip()
THRESHOLD = float(dbutils.widgets.get("threshold"))
spark.sql("USE CATALOG IDENTIFIER(:cat)", args={"cat": catalog})

# COMMAND ----------

# Garante as funções UC de validação (idempotente)
spark.sql("USE SCHEMA IDENTIFIER(:sch)", args={"sch": ops_schema})
spark.sql("""
CREATE OR REPLACE FUNCTION valida_cpf(cpf STRING) RETURNS BOOLEAN
RETURN (SELECT CASE WHEN n IS NULL OR length(n)<>11 OR n=repeat(substr(n,1,1),11) THEN false
  ELSE cast(substr(n,10,1) AS INT)=(CASE WHEN s1%11<2 THEN 0 ELSE 11-(s1%11) END)
   AND cast(substr(n,11,1) AS INT)=(CASE WHEN s2%11<2 THEN 0 ELSE 11-(s2%11) END) END
  FROM (SELECT n, aggregate(sequence(0,8),0,(a,i)->a+cast(substr(n,i+1,1) AS INT)*(10-i)) s1,
               aggregate(sequence(0,9),0,(a,i)->a+cast(substr(n,i+1,1) AS INT)*(11-i)) s2
        FROM (SELECT regexp_replace(cpf,'[^0-9]','') n)))
""")
spark.sql("""
CREATE OR REPLACE FUNCTION valida_cnpj(cnpj STRING) RETURNS BOOLEAN
RETURN (SELECT CASE WHEN n IS NULL OR length(n)<>14 OR n=repeat(substr(n,1,1),14) THEN false
  ELSE cast(substr(n,13,1) AS INT)=(CASE WHEN s1%11<2 THEN 0 ELSE 11-(s1%11) END)
   AND cast(substr(n,14,1) AS INT)=(CASE WHEN s2%11<2 THEN 0 ELSE 11-(s2%11) END) END
  FROM (SELECT n, aggregate(sequence(0,11),0,(a,i)->a+cast(substr(n,i+1,1) AS INT)*element_at(array(5,4,3,2,9,8,7,6,5,4,3,2),i+1)) s1,
               aggregate(sequence(0,12),0,(a,i)->a+cast(substr(n,i+1,1) AS INT)*element_at(array(6,5,4,3,2,9,8,7,6,5,4,3,2),i+1)) s2
        FROM (SELECT regexp_replace(cnpj,'[^0-9]','') n)))
""")

# COMMAND ----------

from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

UFS = ["AC","AL","AP","AM","BA","CE","DF","ES","GO","MA","MT","MS","MG","PA",
       "PB","PR","PE","PI","RJ","RN","RS","RO","RR","SC","SP","SE","TO"]
checks = [
    {"name": "uf_no_dominio", "criticality": "error",
     "check": {"function": "is_in_list", "arguments": {"column": "uf", "allowed": UFS}}},
    {"name": "cliente_id_unico", "criticality": "error",
     "check": {"function": "is_unique", "arguments": {"columns": ["cliente_id"]}}},
    {"name": "cpf_digito_verificador", "criticality": "error", "filter": "tipo_pessoa = 'PF'",
     "check": {"function": "sql_expression",
               "arguments": {"expression": f"CASE WHEN cpf IS NOT NULL THEN {catalog}.{ops_schema}.valida_cpf(cpf) ELSE false END",
                             "msg": "CPF inválido"}}},
    {"name": "cnpj_digito_verificador", "criticality": "error", "filter": "tipo_pessoa = 'PJ'",
     "check": {"function": "sql_expression",
               "arguments": {"expression": f"CASE WHEN cnpj IS NOT NULL THEN {catalog}.{ops_schema}.valida_cnpj(cnpj) ELSE false END",
                             "msg": "CNPJ inválido"}}},
]

dq = DQEngine(WorkspaceClient())
df = spark.read.table(f"{catalog}.{silver_schema}.clientes")
valid_df, quarantine_df = dq.apply_checks_by_metadata_and_split(df, checks)

(valid_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{ops_schema}.clientes_dqx_validos"))
(quarantine_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{ops_schema}.clientes_dqx_quarentena"))

total = df.count()
n_quar = quarantine_df.count()
taxa = n_quar / total if total else 0.0
passou = "true" if taxa <= THRESHOLD else "false"
print(f"Total={total}  Quarentena={n_quar}  Taxa={taxa:.2%}  Limite={THRESHOLD:.0%}  → quality_passed={passou}")

# Grava o valor lido pelo condition_task do job
dbutils.jobs.taskValues.set(key="quality_passed", value=passou)

# COMMAND ----------

# Também devolve via notebook exit (útil em execução interativa)
dbutils.notebook.exit(passou)
