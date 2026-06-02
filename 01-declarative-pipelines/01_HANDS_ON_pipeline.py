# Databricks notebook source
# MAGIC %md
# MAGIC # 🛠️ Módulo 1 — Hands-On: Construindo a Pipeline Medallion
# MAGIC
# MAGIC Neste hands-on você vai **criar**, **executar** e **explorar** a pipeline
# MAGIC declarativa de DB Seguros, observando na prática os padrões da teoria:
# MAGIC quarentena, expectations, SCD Type 2 e event log.
# MAGIC
# MAGIC **Pré-requisitos:** ter rodado `00-setup/00_setup_ambiente` e `00-setup/01_gerar_dados_sinteticos`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parâmetros

# COMMAND ----------

dbutils.widgets.text("catalog", "db_seguros_workshop", "Catálogo")
dbutils.widgets.text("pipeline_id", "", "Pipeline ID (preencher após criar)")
catalog = dbutils.widgets.get("catalog").strip()
pipeline_id = dbutils.widgets.get("pipeline_id").strip()

# Convenção de parametrização (recomendada): usamos named markers (:param) e
# IDENTIFIER(:param) — a forma moderna e segura de injetar identificadores em
# spark.sql, evitando concatenação por f-string.
spark.sql("USE CATALOG IDENTIFIER(:cat)", args={"cat": catalog})
print(f"Catálogo ativo: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 1 — Criar a pipeline (uma vez)
# MAGIC
# MAGIC Os arquivos-fonte estão na pasta **`src/`** deste módulo. Crie a pipeline pela UI:
# MAGIC
# MAGIC 1. No menu lateral: **Jobs & Pipelines → Create → ETL pipeline** (Lakeflow Declarative).
# MAGIC 2. **Source code:** aponte para a pasta `01-declarative-pipelines/src` (ela contém os 5 arquivos `.sql`/`.py`).
# MAGIC 3. **Compute:** `Serverless`.
# MAGIC 4. **Destination:** Unity Catalog → catálogo `db_seguros_workshop`, schema padrão `bronze`.
# MAGIC 5. Em **Configuration** (Advanced), adicione os parâmetros:
# MAGIC
# MAGIC    | Key | Value |
# MAGIC    |---|---|
# MAGIC    | `catalog` | `db_seguros_workshop` |
# MAGIC    | `bronze_schema` | `bronze` |
# MAGIC    | `silver_schema` | `silver` |
# MAGIC    | `gold_schema` | `gold` |
# MAGIC    | `landing_path` | `/Volumes/db_seguros_workshop/bronze/landing` |
# MAGIC
# MAGIC 6. **Create** e copie o **Pipeline ID** (Settings) para o widget acima.
# MAGIC
# MAGIC > 🔭 **No Módulo 3 (DABs)** vamos versionar e automatizar TUDO isto — criar a
# MAGIC > pipeline manualmente aqui é só para entender as peças.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 2 — Executar (full refresh) e observar o grafo
# MAGIC
# MAGIC Clique em **Start** com **Full refresh all**. Observe o **DAG**: o motor descobre
# MAGIC as dependências automaticamente (bronze → silver → gold), sem você ordenar nada.
# MAGIC Repare nos indicadores de **data quality** (expectations) em cada nó.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 3 — Bronze: metadados de ingestão e `_rescued_data`
# MAGIC
# MAGIC O Auto Loader adicionou metadados de arquivo e capturou dados malformados.

# COMMAND ----------

display(spark.sql("""
SELECT _arquivo_origem, count(*) AS linhas
FROM bronze.clientes
GROUP BY _arquivo_origem ORDER BY _arquivo_origem
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 4 — Silver: o resultado da QUARENTENA 🎯
# MAGIC
# MAGIC Aqui está o grande ganho de maturidade: os registros inválidos não somem —
# MAGIC ficam isolados, auditáveis, prontos para correção.

# COMMAND ----------

display(spark.sql("""
SELECT 'clientes válidos'      AS conjunto, count(*) AS linhas FROM silver.clientes
UNION ALL SELECT 'clientes em quarentena', count(*) FROM silver.clientes_quarentena
UNION ALL SELECT 'sinistros válidos',      count(*) FROM silver.sinistros
UNION ALL SELECT 'sinistros em quarentena',count(*) FROM silver.sinistros_quarentena
ORDER BY conjunto
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Por que cada registro foi parar na quarentena?** Veja os motivos dos sinistros:

# COMMAND ----------

display(spark.sql("""
SELECT _motivo_quarentena, count(*) AS qtd
FROM silver.sinistros_quarentena
GROUP BY _motivo_quarentena ORDER BY qtd DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC E confirme que a **normalização** funcionou: o `ramo` sujo (`" Auto "`) virou `AUTO`.
# MAGIC Não deve sobrar nenhum ramo com espaços ou caixa errada.

# COMMAND ----------

display(spark.sql("SELECT DISTINCT ramo FROM silver.apolices ORDER BY ramo"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 5 — Gold: histórico SCD Type 2 da dimensão de produto
# MAGIC
# MAGIC Cada produto que teve **reajuste de preço** aparece com mais de uma versão.
# MAGIC `__END_AT IS NULL` = versão vigente.

# COMMAND ----------

display(spark.sql("""
SELECT produto_id, nome_produto, premio_base, __START_AT, __END_AT
FROM gold.dim_produto
WHERE produto_id IN (
  SELECT produto_id FROM gold.dim_produto GROUP BY produto_id HAVING count(*) > 1
)
ORDER BY produto_id, __START_AT
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC E as **métricas de negócio** (Materialized Views) prontas para BI:

# COMMAND ----------

display(spark.sql("SELECT * FROM gold.metricas_por_ramo ORDER BY ramo, status"))

# COMMAND ----------

display(spark.sql("SELECT * FROM gold.sinistros_por_uf ORDER BY qtd_sinistros DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 6 — Event log: métricas de qualidade das expectations
# MAGIC
# MAGIC Preencha o widget **`pipeline_id`** (Settings da pipeline) e rode a célula.
# MAGIC Veja quantos registros **passaram/falharam** em cada expectation das `apolices`.

# COMMAND ----------

if not pipeline_id:
    print("⚠️ Preencha o widget 'pipeline_id' com o ID da sua pipeline (Settings) e rode novamente.")
else:
    # named marker :pid (mesmo valor reutilizado nas duas chamadas a event_log)
    display(spark.sql("""
    WITH ultimo_update AS (
      SELECT origin.update_id AS update_id
      FROM event_log(:pid)
      WHERE event_type = 'create_update'
      ORDER BY timestamp DESC LIMIT 1
    )
    SELECT
      exp.dataset                          AS tabela,
      exp.name                             AS expectation,
      sum(exp.passed_records)              AS registros_ok,
      sum(exp.failed_records)              AS registros_falha
    FROM (
      SELECT explode(from_json(
               details:flow_progress:data_quality:expectations,
               'array<struct<name:string, dataset:string, passed_records:int, failed_records:int>>'
             )) AS exp
      FROM event_log(:pid), ultimo_update
      WHERE event_type = 'flow_progress'
        AND origin.update_id = ultimo_update.update_id
    )
    GROUP BY exp.dataset, exp.name
    ORDER BY registros_falha DESC
    """, args={"pid": pipeline_id}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎓 Exercícios
# MAGIC
# MAGIC 1. **Nova expectation:** em `src/03_silver_apolices.py`, adicione uma regra
# MAGIC    `@dp.expect("valor_segurado_nao_negativo", "valor_segurado >= 0")` e rode de novo.
# MAGIC    Quantos registros aparecem como falha no event log?
# MAGIC
# MAGIC 2. **Mudar política:** troque o `@dp.expect_or_drop("premio_positivo", ...)` para
# MAGIC    `@dp.expect` (warn). O que muda na contagem de `silver.apolices`? Por quê?
# MAGIC
# MAGIC 3. **Nova quarentena:** crie `silver.parcelas` (a partir de `bronze`… ⚠️ você
# MAGIC    precisará ingerir `parcelas` na bronze primeiro!) separando parcelas com
# MAGIC    `valor_parcela < 0` em uma tabela de quarentena.
# MAGIC
# MAGIC 4. **SCD Type 1:** crie uma `gold.dim_produto_atual` com `STORED AS SCD TYPE 1`
# MAGIC    e compare o número de linhas com a versão Type 2.
# MAGIC
# MAGIC ---
# MAGIC **➡️ Próximo módulo:** `02-dqx/` — validação **profunda** de qualidade como código
# MAGIC (incluindo o checksum de CPF/CNPJ que deixamos de fora aqui).
