# Databricks notebook source
# MAGIC %md
# MAGIC # 🛠️ Setup do Ambiente — Workshop DB Seguros
# MAGIC
# MAGIC Este notebook provisiona toda a base do workshop em **Unity Catalog**:
# MAGIC
# MAGIC 1. Um **catálogo** dedicado (padrão: `db_seguros_workshop`).
# MAGIC 2. Os **schemas** da arquitetura Medallion: `bronze`, `silver`, `gold` + `ops` (governança/qualidade).
# MAGIC 3. Os **volumes** para arquivos crus (*landing*) e metadados de pipeline (*checkpoints* / schema do Auto Loader).
# MAGIC
# MAGIC > **Idempotente:** pode ser executado várias vezes sem efeitos colaterais (usa `IF NOT EXISTS`).
# MAGIC >
# MAGIC > **Parametrizado:** ajuste os *widgets* no topo para rodar em qualquer workspace.
# MAGIC
# MAGIC ---
# MAGIC ### Pré-requisitos
# MAGIC - Unity Catalog habilitado e permissão `CREATE CATALOG` no metastore
# MAGIC   (ou aponte os widgets para um catálogo onde você já tenha `CREATE SCHEMA`).
# MAGIC - Compute **serverless** ou um cluster com acesso a UC.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros (widgets)
# MAGIC
# MAGIC Edite os valores abaixo conforme o seu ambiente. Eles são reaproveitados por **todos**
# MAGIC os notebooks do workshop, mantendo o material portável.

# COMMAND ----------

# Cria os widgets apenas uma vez (não falha se já existirem)
dbutils.widgets.text("catalog", "db_seguros_workshop", "01 - Catálogo")
dbutils.widgets.text("bronze_schema", "bronze", "02 - Schema Bronze")
dbutils.widgets.text("silver_schema", "silver", "03 - Schema Silver")
dbutils.widgets.text("gold_schema", "gold", "04 - Schema Gold")
dbutils.widgets.text("ops_schema", "ops", "05 - Schema Ops/Governança")

catalog = dbutils.widgets.get("catalog").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
ops_schema = dbutils.widgets.get("ops_schema").strip()

# Volumes (na camada bronze): arquivos crus e metadados de pipeline
LANDING_VOLUME = "landing"          # arquivos CSV/JSON crus de DB Seguros, particionados por dt=
PIPELINE_META_VOLUME = "pipeline_meta"  # schema locations / checkpoints do Auto Loader

print("Parâmetros do workshop:")
for k, v in {
    "catalog": catalog,
    "bronze_schema": bronze_schema,
    "silver_schema": silver_schema,
    "gold_schema": gold_schema,
    "ops_schema": ops_schema,
}.items():
    print(f"  {k:>15} = {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Criação do catálogo
# MAGIC
# MAGIC Criamos um catálogo dedicado para isolar o workshop. Caso não tenha permissão de
# MAGIC `CREATE CATALOG`, aponte o widget `catalog` para um catálogo existente — as próximas
# MAGIC células criarão apenas os schemas e volumes.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}` COMMENT 'Workshop DB Seguros — Engenharia de Dados Avançada'")
print(f"✅ Catálogo `{catalog}` pronto.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Criação dos schemas (camadas Medallion + Ops)

# COMMAND ----------

schemas = {
    bronze_schema: "Camada Bronze — ingestão crua via Auto Loader",
    silver_schema: "Camada Silver — dados limpos, tipados e validados (com quarentena)",
    gold_schema:   "Camada Gold — dimensões (SCD2) e métricas de negócio",
    ops_schema:    "Ops/Governança — quarentena DQX, regras de qualidade e resultados",
}

for schema, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}` COMMENT '{comment}'")
    print(f"✅ Schema `{catalog}`.`{schema}` pronto.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Criação dos volumes
# MAGIC
# MAGIC - **`landing`** — onde o notebook gerador grava os arquivos crus (CSV/JSON) de DB Seguros,
# MAGIC   organizados por data de carga (`dt=YYYY-MM-DD`). É a *fonte* lida pelo Auto Loader.
# MAGIC - **`pipeline_meta`** — onde a pipeline guarda *schema locations* e *checkpoints* do Auto Loader.
# MAGIC   **Nunca** aponte o schema location para o mesmo diretório dos dados.

# COMMAND ----------

for vol, comment in [
    (LANDING_VOLUME, "Arquivos crus de DB Seguros (landing zone) — lidos pelo Auto Loader"),
    (PIPELINE_META_VOLUME, "Metadados do Auto Loader: schema locations e checkpoints"),
]:
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{bronze_schema}`.`{vol}` COMMENT '{comment}'"
    )
    print(f"✅ Volume `{catalog}`.`{bronze_schema}`.`{vol}` pronto.")

landing_path = f"/Volumes/{catalog}/{bronze_schema}/{LANDING_VOLUME}"
meta_path = f"/Volumes/{catalog}/{bronze_schema}/{PIPELINE_META_VOLUME}"
print(f"\n📁 Landing path        : {landing_path}")
print(f"📁 Pipeline meta path  : {meta_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verificação final
# MAGIC
# MAGIC Confirma que tudo foi criado e exibe um resumo para colar no chat do workshop.

# COMMAND ----------

print("=" * 60)
print("RESUMO DO AMBIENTE — WORKSHOP DB SEGUROS")
print("=" * 60)
display(spark.sql(f"SHOW SCHEMAS IN `{catalog}`"))

# COMMAND ----------

display(spark.sql(f"SHOW VOLUMES IN `{catalog}`.`{bronze_schema}`"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Pronto!
# MAGIC
# MAGIC Ambiente provisionado. **Próximo passo:** execute o notebook
# MAGIC **`01_gerar_dados_sinteticos`** para popular o Volume de *landing* com os dados de DB Seguros
# MAGIC (incluindo os erros propositais que usaremos nos módulos de qualidade).
