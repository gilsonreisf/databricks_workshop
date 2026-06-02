# Databricks notebook source
# MAGIC %md
# MAGIC # 🛠️ Módulo 2 — Hands-On: DQX na prática
# MAGIC
# MAGIC Fluxo do hands-on:
# MAGIC 1. Instalar o DQX e criar as **funções UC** de validação de CPF/CNPJ.
# MAGIC 2. **Perfilar** `silver.clientes` (profiling automático).
# MAGIC 3. Definir um **conjunto curado de regras** (incl. checksum de CPF/CNPJ).
# MAGIC 4. **Aplicar com quarentena** (split válidos × inválidos) e gravar em `ops`.
# MAGIC 5. **Relatório** de qualidade + **gate de threshold**.
# MAGIC
# MAGIC **Pré-requisito:** Módulo 1 concluído (tabela `silver.clientes` existente).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Instalar o DQX (versão fixada)

# COMMAND ----------

# MAGIC %pip install --quiet databricks-labs-dqx==0.13.0
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# Parâmetros + convenção de parametrização (IDENTIFIER(:param))
dbutils.widgets.text("catalog", "db_seguros_workshop", "Catálogo")
dbutils.widgets.text("silver_schema", "silver", "Schema Silver")
dbutils.widgets.text("ops_schema", "ops", "Schema Ops")
catalog = dbutils.widgets.get("catalog").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
ops_schema = dbutils.widgets.get("ops_schema").strip()
spark.sql("USE CATALOG IDENTIFIER(:cat)", args={"cat": catalog})
print(f"Catálogo ativo: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Funções UC de validação (CPF/CNPJ com dígito verificador)
# MAGIC
# MAGIC Criamos **funções governadas no Unity Catalog** — reutilizáveis por qualquer
# MAGIC pipeline, query ou regra DQX. É a forma correta de encapsular regra de negócio
# MAGIC complexa (o algoritmo do dígito verificador) de modo versionável e auditável.

# COMMAND ----------

spark.sql(f"USE SCHEMA IDENTIFIER(:sch)", args={"sch": ops_schema})

spark.sql("""
CREATE OR REPLACE FUNCTION valida_cpf(cpf STRING)
RETURNS BOOLEAN
COMMENT 'Valida CPF: 11 dígitos + dígitos verificadores (true=válido)'
RETURN (
  SELECT CASE
    WHEN n IS NULL OR length(n) <> 11 OR n = repeat(substr(n,1,1), 11) THEN false
    ELSE
      cast(substr(n,10,1) AS INT) = (CASE WHEN s1 % 11 < 2 THEN 0 ELSE 11 - (s1 % 11) END)
      AND cast(substr(n,11,1) AS INT) = (CASE WHEN s2 % 11 < 2 THEN 0 ELSE 11 - (s2 % 11) END)
  END
  FROM (
    SELECT n,
      aggregate(sequence(0,8), 0, (acc,i) -> acc + cast(substr(n,i+1,1) AS INT)*(10-i)) AS s1,
      aggregate(sequence(0,9), 0, (acc,i) -> acc + cast(substr(n,i+1,1) AS INT)*(11-i)) AS s2
    FROM (SELECT regexp_replace(cpf, '[^0-9]', '') AS n)
  )
)
""")

spark.sql("""
CREATE OR REPLACE FUNCTION valida_cnpj(cnpj STRING)
RETURNS BOOLEAN
COMMENT 'Valida CNPJ: 14 dígitos + dígitos verificadores (true=válido)'
RETURN (
  SELECT CASE
    WHEN n IS NULL OR length(n) <> 14 OR n = repeat(substr(n,1,1), 14) THEN false
    ELSE
      cast(substr(n,13,1) AS INT) = (CASE WHEN s1 % 11 < 2 THEN 0 ELSE 11 - (s1 % 11) END)
      AND cast(substr(n,14,1) AS INT) = (CASE WHEN s2 % 11 < 2 THEN 0 ELSE 11 - (s2 % 11) END)
  END
  FROM (
    SELECT n,
      aggregate(sequence(0,11), 0, (acc,i) -> acc + cast(substr(n,i+1,1) AS INT)*element_at(array(5,4,3,2,9,8,7,6,5,4,3,2), i+1)) AS s1,
      aggregate(sequence(0,12), 0, (acc,i) -> acc + cast(substr(n,i+1,1) AS INT)*element_at(array(6,5,4,3,2,9,8,7,6,5,4,3,2), i+1)) AS s2
    FROM (SELECT regexp_replace(cnpj, '[^0-9]', '') AS n)
  )
)
""")
spark.sql("USE SCHEMA IDENTIFIER(:sch)", args={"sch": silver_schema})  # volta p/ contexto de leitura
print("✅ Funções ops.valida_cpf e ops.valida_cnpj criadas.")
display(spark.sql("SELECT ops.valida_cpf('111.444.777-35') AS valido, ops.valida_cpf('111.444.777-00') AS invalido"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Profiling automático
# MAGIC
# MAGIC O DQProfiler gera estatísticas e o DQGenerator sugere regras candidatas.
# MAGIC Use como **ponto de partida** — depois curamos manualmente.

# COMMAND ----------

from databricks.labs.dqx.profiler.profiler import DQProfiler
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

ws = WorkspaceClient()
df_clientes = spark.read.table("silver.clientes")

profiler = DQProfiler(ws)
summary_stats, profiles = profiler.profile(df_clientes)
print(f"Perfis gerados para {len(profiles)} colunas. Exemplo de regras candidatas:\n")
candidatas = DQGenerator(ws).generate_dq_rules(profiles)
for c in candidatas[:8]:
    print(" •", c)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conjunto curado de regras (qualidade como código)
# MAGIC
# MAGIC Definimos as regras como **metadata** (versionável). Note o uso de:
# MAGIC - `criticality` (`error` → quarentena; `warn` → marca),
# MAGIC - `filter` (aplica CPF só a PF e CNPJ só a PJ),
# MAGIC - `sql_expression` chamando nossas **funções UC**.

# COMMAND ----------

UFS = ["AC","AL","AP","AM","BA","CE","DF","ES","GO","MA","MT","MS","MG","PA",
       "PB","PR","PE","PI","RJ","RN","RS","RO","RR","SC","SP","SE","TO"]

checks = [
    {"name": "cliente_id_nao_nulo", "criticality": "error",
     "check": {"function": "is_not_null", "arguments": {"column": "cliente_id"}}},
    {"name": "nome_nao_nulo", "criticality": "error",
     "check": {"function": "is_not_null", "arguments": {"column": "nome_razao_social"}}},
    {"name": "uf_no_dominio", "criticality": "error",
     "check": {"function": "is_in_list", "arguments": {"column": "uf", "allowed": UFS}}},
    {"name": "email_formato_valido", "criticality": "warn",
     "check": {"function": "regex_match",
               "arguments": {"column": "email", "regex": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"}}},
    {"name": "cliente_id_unico", "criticality": "error",
     "check": {"function": "is_unique", "arguments": {"columns": ["cliente_id"]}}},
    # ----- validação PROFUNDA: dígito verificador via função UC -----
    {"name": "cpf_digito_verificador", "criticality": "error", "filter": "tipo_pessoa = 'PF'",
     "check": {"function": "sql_expression",
               "arguments": {"expression": f"CASE WHEN cpf IS NOT NULL THEN {catalog}.ops.valida_cpf(cpf) ELSE false END",
                             "msg": "CPF com dígito verificador inválido"}}},
    {"name": "cnpj_digito_verificador", "criticality": "error", "filter": "tipo_pessoa = 'PJ'",
     "check": {"function": "sql_expression",
               "arguments": {"expression": f"CASE WHEN cnpj IS NOT NULL THEN {catalog}.ops.valida_cnpj(cnpj) ELSE false END",
                             "msg": "CNPJ com dígito verificador inválido"}}},
]

# Validar a sintaxe das regras ANTES de aplicar
dq = DQEngine(ws)
status = dq.validate_checks(checks)
print("Erros de validação das regras:", status.errors if hasattr(status, "errors") else status)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Aplicar com quarentena (split) e gravar em `ops`

# COMMAND ----------

valid_df, quarantine_df = dq.apply_checks_by_metadata_and_split(df_clientes, checks)

(valid_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("ops.clientes_dqx_validos"))
(quarantine_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("ops.clientes_dqx_quarentena"))

total = df_clientes.count()
n_quar = quarantine_df.count()
print(f"Total: {total}  |  Válidos: {total - n_quar}  |  Quarentena: {n_quar}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Relatório de qualidade — quais regras mais falharam?
# MAGIC
# MAGIC Explodimos a coluna `_errors` para agregar as falhas por regra. Veja que o
# MAGIC **`cpf_digito_verificador`** captura os ~172 CPFs que a pipeline deixou passar.

# COMMAND ----------

from pyspark.sql import functions as F

erros_por_regra = (
    quarantine_df
    .select(F.explode("_errors").alias("e"))
    .groupBy(F.col("e.name").alias("regra"))
    .count().orderBy(F.desc("count"))
)
display(erros_por_regra)

# COMMAND ----------

# Exemplos concretos de CPFs reprovados (formato OK, checksum inválido)
display(spark.sql("""
SELECT cliente_id, tipo_pessoa, cpf, _errors
FROM ops.clientes_dqx_quarentena
WHERE exists(_errors, e -> e.name = 'cpf_digito_verificador')
LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Gate de qualidade (threshold) — simulando uma esteira
# MAGIC
# MAGIC Em produção, este gate vira uma **task** do job (Módulo 3 - DABs): se a taxa de
# MAGIC erro ultrapassar o limite, o job **falha** e bloqueia a promoção para a Gold.
# MAGIC Alternativamente, um **Databricks SQL Alert** sobre `ops.clientes_dqx_quarentena`.

# COMMAND ----------

THRESHOLD = 0.10  # 10% de tolerância
taxa_erro = n_quar / total if total else 0.0
print(f"Taxa de erro: {taxa_erro:.2%}  (limite: {THRESHOLD:.0%})")

if taxa_erro > THRESHOLD:
    # grava o valor para um eventual condition_task do job
    dbutils.jobs.taskValues.set(key="quality_passed", value="false")
    raise Exception(f"❌ GATE REPROVADO: taxa de erro {taxa_erro:.2%} acima do limite {THRESHOLD:.0%}")
else:
    dbutils.jobs.taskValues.set(key="quality_passed", value="true")
    print("✅ GATE APROVADO — qualidade dentro do limite.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎓 Exercícios
# MAGIC
# MAGIC 1. **Nova regra:** adicione um check `is_not_null` (warn) para `telefone` e veja
# MAGIC    aparecer em `_warnings` (não em `_errors`).
# MAGIC 2. **Regra de negócio:** crie um `sql_expression` que reprove `renda_faturamento`
# MAGIC    negativa ou nula.
# MAGIC 3. **DQX em outra tabela:** aplique um conjunto de regras à `silver.apolices`
# MAGIC    (ex.: `is_in_range` para `premio_total`, `foreign_key` de `produto_id`).
# MAGIC 4. **Persistir regras:** salve `checks` como YAML em um Volume e recarregue com
# MAGIC    `dq.load_checks(...)` — qualidade versionável como código.
# MAGIC
# MAGIC ---
# MAGIC **➡️ Próximo módulo:** `03-dabs/` — empacotar pipeline + este gate de qualidade em um
# MAGIC **Databricks Asset Bundle**, com deploy parametrizado por ambiente.
