# Databricks notebook source
# MAGIC %md
# MAGIC # 📚 Módulo 3 — Databricks Asset Bundles (DABs): CI/CD para Pipelines (Teoria)
# MAGIC
# MAGIC > **O salto de maturidade mais impactante para o time de engenharia.**
# MAGIC > Sai do "deploy manual clica-clica" para **infraestrutura como código**: pipelines,
# MAGIC > jobs, qualidade e permissões versionados em Git e deployados de forma **parametrizada**
# MAGIC > e **reprodutível** por ambiente.
# MAGIC
# MAGIC Um **Asset Bundle** descreve, em YAML, **todos os recursos** de um projeto de dados
# MAGIC (pipelines, jobs, schemas, dashboards…) e permite deploy com um comando:
# MAGIC `databricks bundle deploy -t <ambiente>`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Estrutura do projeto (o nosso bundle)
# MAGIC
# MAGIC ```
# MAGIC 03-dabs/bundle/
# MAGIC ├── databricks.yml                 # raiz: nome, variáveis, targets (dev/prod)
# MAGIC ├── resources/
# MAGIC │   ├── medallion_pipeline.pipeline.yml   # a pipeline do Módulo 1
# MAGIC │   └── orchestration_job.yml             # job: pipeline → gate DQX → publicar
# MAGIC ├── src/
# MAGIC │   ├── pipeline/                   # fontes .sql/.py + transforms.py (puro/testável)
# MAGIC │   └── quality/                    # dqx_gate.py (gate) + finalize.py (publicação)
# MAGIC ├── tests/test_transforms.py        # pytest das transformações
# MAGIC └── pytest.ini
# MAGIC ```
# MAGIC
# MAGIC - **`databricks.yml`** é o único arquivo obrigatório; ele inclui os `resources/*.yml`.
# MAGIC - Recursos por convenção: `*.pipeline.yml`, `*.job.yml`.
# MAGIC - **Paths em `resources/*.yml` são relativos** (ex.: `../src/pipeline/01_bronze.sql`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Variáveis e Targets (parametrização por ambiente)
# MAGIC
# MAGIC ```yaml
# MAGIC variables:
# MAGIC   catalog: { default: db_seguros_workshop }
# MAGIC   silver_schema: { default: silver }
# MAGIC   ...
# MAGIC
# MAGIC targets:
# MAGIC   dev:   { mode: development, default: true,  variables: { silver_schema: silver } }
# MAGIC   prod:  { mode: production,                  variables: { silver_schema: silver_prod } }
# MAGIC ```
# MAGIC
# MAGIC O **mesmo código** vira `dev` ou `prod` só trocando o `-t`. O que o `mode` faz:
# MAGIC
# MAGIC | | `mode: development` | `mode: production` |
# MAGIC |---|---|---|
# MAGIC | Prefixo no nome | `[dev <user>]` | nenhum |
# MAGIC | Schedules/triggers | **pausados** | ativos |
# MAGIC | `pipelines.development` | `true` | **validado como `false`** |
# MAGIC | `root_path` | default (home do user) | **obrigatório explícito** |
# MAGIC
# MAGIC **Substituições úteis:** `${var.catalog}`, `${bundle.target}`, `${bundle.name}`,
# MAGIC `${workspace.current_user.userName}`, `${resources.pipelines.medallion.id}`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Recursos: Pipeline + Job com Gate de Qualidade
# MAGIC
# MAGIC O **job orquestrador** amarra tudo, com um **gate de qualidade** no meio:
# MAGIC
# MAGIC ```
# MAGIC rodar_pipeline ──► gate_qualidade_dqx ──► verificar_gate ─(true)─► publicar_gold
# MAGIC                    (grava quality_passed)   (condition_task)  └(false)─► (não publica)
# MAGIC ```
# MAGIC
# MAGIC - O gate (`dqx_gate.py`) roda o DQX e grava `quality_passed` via
# MAGIC   `dbutils.jobs.taskValues.set(...)`.
# MAGIC - O **`condition_task`** compara `{{tasks.gate_qualidade_dqx.values.quality_passed}}`
# MAGIC   com `"true"` e só então libera a `publicar_gold`.
# MAGIC - A pipeline é referenciada por `${resources.pipelines.medallion.id}` — **sem hardcode**.
# MAGIC
# MAGIC > É aqui que **Módulo 1 (pipeline)** + **Módulo 2 (DQX)** se unem num fluxo
# MAGIC > de promoção controlado — um mini **data contract** operacional.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Esteira de testes SEM CI/CD hospedado
# MAGIC
# MAGIC Não usamos GitHub Actions/Azure DevOps neste workshop. Simulamos a esteira com
# MAGIC **gates manuais locais** — cada um é um comando:
# MAGIC
# MAGIC | Gate | Comando | O que valida |
# MAGIC |---|---|---|
# MAGIC | 1. Schema/sintaxe | `databricks bundle validate -t dev` | YAML e referências |
# MAGIC | 2. Testes unitários | `pytest tests/ -v` | lógica de transformação (puro) |
# MAGIC | 3. Dry-run | `databricks bundle plan -t dev` | o que será criado/alterado |
# MAGIC | 4. Deploy dev | `databricks bundle deploy -t dev` | sobe recursos em dev |
# MAGIC | 5. Execução + gate | `databricks bundle run orquestracao_medallion -t dev` | roda e aplica o gate DQX |
# MAGIC | 6. Promoção | `validate/plan/deploy -t prod` | só após dev verde |
# MAGIC
# MAGIC O **gate de dados** (condition_task) é automático dentro do job; os demais são
# MAGIC comandos da esteira manual. Em produção real, esses comandos virariam *steps*
# MAGIC de um pipeline de CI/CD.
# MAGIC
# MAGIC **➡️ Próximo:** abra **`01_INSTRUCOES_DABS`** para executar a esteira passo a passo.
