# Databricks notebook source
# MAGIC %md
# MAGIC # 📚 Módulo 4 — Observabilidade e Governança em Produção (Teoria)
# MAGIC
# MAGIC Construímos, validamos e fizemos deploy. Falta a última peça do ciclo de vida:
# MAGIC **operar com visibilidade e governança**. Como saber se as pipelines rodaram, quanto
# MAGIC custaram, de onde vêm os dados e quem é o dono?

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ System Tables — telemetria do workspace como dados
# MAGIC
# MAGIC O Unity Catalog expõe a operação do workspace como **tabelas SQL** no catálogo
# MAGIC `system`. As mais úteis para engenharia de dados:
# MAGIC
# MAGIC | Tabela | Para quê |
# MAGIC |---|---|
# MAGIC | `system.lakeflow.pipelines` / `pipeline_update_timeline` | pipelines e seus updates (estado, duração) |
# MAGIC | `system.lakeflow.jobs` / `job_run_timeline` / `job_task_run_timeline` | jobs, execuções, **falhas**, duração |
# MAGIC | `system.billing.usage` + `system.billing.list_prices` | **consumo (DBUs) e custo (US$)** por workload |
# MAGIC | `system.access.table_lineage` / `column_lineage` | **linhagem** automática de tabelas e colunas |
# MAGIC | `system.access.audit` | auditoria (quem fez o quê, quando) |
# MAGIC | `system.query.history` | histórico de queries SQL |
# MAGIC
# MAGIC > 💡 Por serem **tabelas**, você monitora tudo com **SQL, dashboards e alertas** — sem
# MAGIC > ferramentas externas. Algumas têm latência (minutos a horas), especialmente billing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Unity Catalog Lineage — de onde vêm e para onde vão os dados
# MAGIC
# MAGIC O UC captura **automaticamente** a linhagem de tabelas e colunas a cada execução —
# MAGIC sem instrumentação. Para a nossa pipeline, a linhagem reconstrói a medallion inteira:
# MAGIC
# MAGIC ```
# MAGIC bronze.clientes ──► silver.clientes ──► ops.clientes_dqx_validos
# MAGIC                 └─► silver.clientes_quarentena
# MAGIC bronze.apolices ──► silver.apolices ──► gold.metricas_por_ramo
# MAGIC bronze.produtos_cdc ──► gold.dim_produto
# MAGIC ```
# MAGIC
# MAGIC **Para que serve:** análise de impacto ("se eu mudar a bronze, o que quebra?"),
# MAGIC rastreabilidade regulatória, e descoberta de dependências. Visível na UI (aba
# MAGIC **Lineage** da tabela) **e** consultável em `system.access.table_lineage`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Governança como código: tags, owners e comentários
# MAGIC
# MAGIC Metadados de governança devem ser **parte do produto de dados**, não um "depois":
# MAGIC
# MAGIC - **Comentários** (`COMMENT ON`) — documentação viva da tabela/coluna.
# MAGIC - **Tags** (`ALTER TABLE ... SET TAGS`) — classificação (camada, domínio, PII,
# MAGIC   criticidade). Habilitam busca e políticas de governança.
# MAGIC - **Owner** (`ALTER TABLE ... OWNER TO`) — responsabilidade clara (idealmente um grupo
# MAGIC   ou service principal, não uma pessoa).
# MAGIC
# MAGIC > 🔗 **Conexão com o Módulo 3:** tudo isso pode ir **dentro do bundle** (no SQL da
# MAGIC > pipeline ou via tasks), versionado e aplicado a cada deploy — governança reproduzível.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Data Contracts — fechando o ciclo
# MAGIC
# MAGIC Um **data contract** é um acordo explícito entre quem **produz** e quem **consome**
# MAGIC um dado: schema, semântica, **garantias de qualidade**, SLAs e ownership.
# MAGIC
# MAGIC Você já tem **todas as peças** para implementá-lo neste workshop:
# MAGIC
# MAGIC | Cláusula do contrato | Implementado com |
# MAGIC |---|---|
# MAGIC | Schema & tipos | Declarative Pipelines (schema das tabelas) |
# MAGIC | Garantias de qualidade | **Expectations** (M1) + **DQX** (M2) + **quality gate** (M3) |
# MAGIC | Versionamento & deploy | **DABs** (M3) |
# MAGIC | Semântica & ownership | **comentários, tags, owner** (este módulo) |
# MAGIC | Observabilidade do SLA | **System Tables** (este módulo) |
# MAGIC
# MAGIC > O DQX 0.13 inclusive tem suporte a contratos no padrão **ODCS** (extra `[datacontract]`).
# MAGIC > O essencial: o "contrato" deixa de ser um documento e vira **código + telemetria**.
# MAGIC
# MAGIC **➡️ Próximo:** abra **`01_HANDS_ON_system_tables_lineage`** para consultar tudo isso
# MAGIC sobre as suas próprias pipelines.
