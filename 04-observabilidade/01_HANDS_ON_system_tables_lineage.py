# Databricks notebook source
# MAGIC %md
# MAGIC # 🛠️ Módulo 4 — Hands-On: System Tables, Lineage e Governança
# MAGIC
# MAGIC Vamos observar e governar as pipelines que construímos, usando **só SQL** sobre o
# MAGIC catálogo `system` e DDL de governança.
# MAGIC
# MAGIC **Pré-requisito:** ter executado a pipeline/job dos módulos anteriores (há dados de
# MAGIC telemetria para consultar).

# COMMAND ----------

dbutils.widgets.text("catalog", "db_seguros_workshop", "Catálogo")
dbutils.widgets.text("filtro_nome", "db_seguros", "Filtro p/ nome de job/pipeline")
catalog = dbutils.widgets.get("catalog").strip()
filtro = dbutils.widgets.get("filtro_nome").strip()
prefixo_tabela = f"{catalog}.%"          # p/ filtrar lineage por catálogo
filtro_like = f"%{filtro}%"
spark.sql("USE CATALOG IDENTIFIER(:cat)", args={"cat": catalog})
print(f"Catálogo: {catalog} | filtro de nome: {filtro}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Execuções de PIPELINE (estado e duração)
# MAGIC `system.lakeflow.pipeline_update_timeline` + `pipelines` (nome).

# COMMAND ----------

display(spark.sql("""
SELECT p.name AS pipeline, u.result_state,
       count(*) AS updates,
       round(avg(timestampdiff(SECOND, u.period_start_time, u.period_end_time)),1) AS dur_media_seg
FROM system.lakeflow.pipeline_update_timeline u
JOIN system.lakeflow.pipelines p ON u.pipeline_id = p.pipeline_id
WHERE p.name LIKE :flt AND u.period_start_time >= current_date() - INTERVAL 2 DAYS
GROUP BY p.name, u.result_state
ORDER BY p.name, u.result_state
""", args={"flt": filtro_like}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Execuções de JOB — incluindo FALHAS ⚠️
# MAGIC A observabilidade captura também o que deu errado (ótimo para troubleshooting).

# COMMAND ----------

display(spark.sql("""
SELECT j.name AS job, t.result_state,
       count(*) AS execucoes,
       round(avg(timestampdiff(SECOND, t.period_start_time, t.period_end_time)),1) AS dur_media_seg
FROM system.lakeflow.job_run_timeline t
JOIN system.lakeflow.jobs j ON t.job_id = j.job_id
WHERE j.name LIKE :flt
  AND t.period_start_time >= current_date() - INTERVAL 2 DAYS
  AND t.result_state IS NOT NULL
GROUP BY j.name, t.result_state
ORDER BY j.name, t.result_state
""", args={"flt": filtro_like}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. LINEAGE — a medallion reconstruída automaticamente 🎯
# MAGIC Sem nenhuma instrumentação: o UC sabe de onde cada tabela veio.

# COMMAND ----------

display(spark.sql("""
SELECT source_table_full_name AS origem,
       target_table_full_name AS destino,
       max(event_time)         AS ultimo_evento
FROM system.access.table_lineage
WHERE target_table_full_name LIKE :pref
  AND source_table_full_name IS NOT NULL
  AND event_date >= current_date() - INTERVAL 3 DAYS
GROUP BY source_table_full_name, target_table_full_name
ORDER BY destino
""", args={"pref": prefixo_tabela}))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lineage de COLUNA (rastreabilidade fina)
# MAGIC Ex.: de onde vem cada coluna de `gold.metricas_por_ramo`.

# COMMAND ----------

display(spark.sql("""
SELECT source_table_full_name AS tabela_origem,
       source_column_name      AS coluna_origem,
       target_column_name      AS coluna_destino
FROM system.access.column_lineage
WHERE target_table_full_name = :tbl
  AND source_column_name IS NOT NULL
  AND event_date >= current_date() - INTERVAL 3 DAYS
GROUP BY ALL ORDER BY coluna_destino
""", args={"tbl": f"{catalog}.gold.metricas_por_ramo"}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. CUSTO (DBUs e US$) — consumo do workload
# MAGIC `system.billing.usage` × `list_prices`. ⚠️ Billing tem latência (pode levar horas);
# MAGIC se vier vazio para o seu workload recém-criado, veja a visão agregada logo abaixo.

# COMMAND ----------

# Custo atribuído ao NOSSO workload (via usage_metadata: job_id / dlt_pipeline_id)
display(spark.sql("""
SELECT u.billing_origin_product AS produto,
       round(sum(u.usage_quantity), 2)            AS dbus,
       round(sum(u.usage_quantity * p.pricing.default), 2) AS custo_usd_aprox
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
WHERE u.usage_date >= current_date() - INTERVAL 2 DAYS
  AND (
    u.usage_metadata.job_id IN (SELECT job_id FROM system.lakeflow.jobs WHERE name LIKE :flt)
    OR u.usage_metadata.dlt_pipeline_id IN (SELECT pipeline_id FROM system.lakeflow.pipelines WHERE name LIKE :flt)
  )
GROUP BY u.billing_origin_product
ORDER BY dbus DESC
""", args={"flt": filtro_like}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Governança como código: comentário + tags + owner
# MAGIC Documentamos e classificamos a `gold.metricas_por_ramo`.

# COMMAND ----------

spark.sql("COMMENT ON TABLE gold.metricas_por_ramo IS 'Métricas de apólices por ramo e status — produto de dados para BI (DB Seguros).'")
spark.sql("ALTER TABLE gold.metricas_por_ramo SET TAGS ('camada' = 'gold', 'dominio' = 'seguros', 'criticidade' = 'alta')")
# Owner: ideal um grupo/SP. Exemplo (descomente e ajuste ao seu grupo):
# spark.sql("ALTER TABLE gold.metricas_por_ramo OWNER TO `engenharia-dados`")
print("✅ Comentário e tags aplicados.")

# COMMAND ----------

# Confirma as tags aplicadas
display(spark.sql("""
SELECT tag_name, tag_value
FROM information_schema.table_tags
WHERE schema_name = 'gold' AND table_name = 'metricas_por_ramo'
ORDER BY tag_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. "Status do data contract" — juntando qualidade + linhagem
# MAGIC Um painel simples que cruza o que produzimos: volume válido vs quarentena.

# COMMAND ----------

display(spark.sql("""
SELECT 'clientes' AS entidade,
       (SELECT count(*) FROM silver.clientes)              AS validos,
       (SELECT count(*) FROM silver.clientes_quarentena)   AS quarentena
UNION ALL
SELECT 'sinistros',
       (SELECT count(*) FROM silver.sinistros),
       (SELECT count(*) FROM silver.sinistros_quarentena)
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎓 Exercícios
# MAGIC 1. Crie um **alerta** (Databricks SQL Alert) sobre a query do Passo 2 para avisar
# MAGIC    quando um job `db_seguros` tiver `result_state = 'ERROR'`.
# MAGIC 2. Use o Passo 3 para responder: *se a `bronze.apolices` mudar, quais tabelas a
# MAGIC    jusante são afetadas?* (análise de impacto).
# MAGIC 3. Aplique `COMMENT`/tags a TODAS as tabelas gold e crie uma tag `pii=true` nas
# MAGIC    colunas sensíveis de `silver.clientes` (`ALTER TABLE ... ALTER COLUMN ... SET TAGS`).
# MAGIC 4. Monte um **dashboard AI/BI** com as queries deste notebook (execuções, custo,
# MAGIC    qualidade) — o painel operacional das suas pipelines.
# MAGIC
# MAGIC ---
# MAGIC 🎉 **Fim do workshop!** Você levou a pipeline de "funciona" a **produto de dados
# MAGIC governado**: qualidade (Expectations + DQX), deploy versionado (DABs), gate de
# MAGIC qualidade, observabilidade e lineage. Veja o `README.md` para o mapa de maturidade.
# MAGIC