# Databricks notebook source
# MAGIC %md
# MAGIC # 📚 Módulo 1 — Declarative Pipelines: Padrões Avançados (Teoria)
# MAGIC
# MAGIC > **Lakeflow Declarative Pipelines** é a evolução do Delta Live Tables (DLT).
# MAGIC > Você declara *o quê* quer (tabelas, qualidade, dependências) e o motor cuida
# MAGIC > do *como* (orquestração, incrementalidade, checkpoints, retries).
# MAGIC
# MAGIC Neste módulo vamos **além do básico** do workshop anterior, cobrindo 4 padrões
# MAGIC que separam uma pipeline "que roda" de uma pipeline "pronta para produção":
# MAGIC
# MAGIC 1. **Expectations avançadas** + **Quarentena** de dados
# MAGIC 2. **CDC** com **AUTO CDC** e **SCD Type 2** (histórico)
# MAGIC 3. **Parametrização** por ambiente (dev/prod)
# MAGIC 4. **Monitoramento** nativo via *event log*
# MAGIC
# MAGIC A arquitetura que vamos construir (Medallion) sobre os dados de **DB Seguros**:
# MAGIC
# MAGIC ```
# MAGIC  landing (Volume)        BRONZE                  SILVER                      GOLD
# MAGIC  ─────────────────  ─────────────────   ──────────────────────   ────────────────────────
# MAGIC  clientes.csv    →  clientes (ST)    →  clientes (válidos)        metricas_por_ramo (MV)
# MAGIC  apolices.csv    →  apolices (ST)    →  clientes_quarentena       sinistros_por_uf (MV)
# MAGIC  sinistros.json  →  sinistros (ST)   →  apolices (ST, drop)       dim_produto (SCD2 ← AUTO CDC)
# MAGIC  produtos_cdc.csv → produtos_cdc(ST) →  sinistros + quarentena
# MAGIC
# MAGIC  ST = Streaming Table   |   MV = Materialized View
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Streaming Tables vs Materialized Views
# MAGIC
# MAGIC | | **Streaming Table (ST)** | **Materialized View (MV)** |
# MAGIC |---|---|---|
# MAGIC | Natureza | Processa cada linha **uma vez** (append/CDC) | Resultado **pré-computado**, com refresh incremental |
# MAGIC | Ideal para | Ingestão, transformações *row-level*, alto volume | Agregações, joins de enriquecimento, BI |
# MAGIC | Fonte | `STREAM(...)` / `spark.readStream` | leitura batch (`FROM tabela`) |
# MAGIC | Na nossa pipeline | bronze.*, silver.apolices, gold.dim_produto | silver.clientes, silver.sinistros, gold.metricas_* |
# MAGIC
# MAGIC **Regra prática por camada:**
# MAGIC - **Bronze** → ST (ingestão incremental com Auto Loader)
# MAGIC - **Silver** → ST para limpeza *row-level*; MV quando há dedup/joins
# MAGIC - **Gold** → MV para métricas; ST + AUTO CDC para dimensões

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Ingestão Bronze com Auto Loader (`read_files` + `STREAM`)
# MAGIC
# MAGIC O Auto Loader detecta e processa **apenas arquivos novos**, de forma incremental,
# MAGIC gerenciando schema e checkpoints automaticamente dentro da pipeline.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze.sinistros AS
# MAGIC SELECT *, _metadata.file_path AS _arquivo_origem, current_timestamp() AS _ingerido_em
# MAGIC FROM STREAM read_files(
# MAGIC   '${landing_path}/sinistros',
# MAGIC   format              => 'json',
# MAGIC   schemaEvolutionMode => 'addNewColumns',   -- evolui quando surge coluna nova
# MAGIC   rescuedDataColumn   => '_rescued_data'     -- captura dados malformados
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC Dois recursos-chave para robustez:
# MAGIC - **`_rescued_data`** — dados que não casam com o schema vão para essa coluna
# MAGIC   (em vez de quebrar a ingestão). Ótimo para uma quarentena de baixo nível.
# MAGIC - **`schemaEvolutionMode = addNewColumns`** — quando o lote 2 de `sinistros`
# MAGIC   trouxe o campo novo `canal_aviso`, a tabela **evoluiu o schema** sozinha.
# MAGIC
# MAGIC 👉 Veja o arquivo-fonte: **`src/01_bronze.sql`**

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Expectations + Quarentena (o coração da qualidade *inline*)
# MAGIC
# MAGIC **Expectations** são regras de qualidade declaradas na tabela. Três políticas:
# MAGIC
# MAGIC | Política | SQL | Python | Efeito |
# MAGIC |---|---|---|---|
# MAGIC | **warn** (padrão) | `CONSTRAINT c EXPECT (cond)` | `@dp.expect` | Mantém o registro, **registra métrica** no event log |
# MAGIC | **drop** | `... ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | **Descarta** o registro inválido |
# MAGIC | **fail** | `... ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | **Aborta** a pipeline |
# MAGIC
# MAGIC ### Quarentena: separar em vez de descartar
# MAGIC O padrão **drop** perde o dado. Em muitos casos de negócio queremos **preservar**
# MAGIC os registros inválidos para análise/correção → padrão de **quarentena**:
# MAGIC computamos uma flag de validade e materializamos duas saídas (válidos × quarentena).
# MAGIC
# MAGIC ```sql
# MAGIC -- ver src/02_silver_clientes.sql
# MAGIC ... (nome IS NOT NULL AND uf IN (...) AND email RLIKE '...') AS _valido ...
# MAGIC -- silver.clientes            → WHERE _valido = true
# MAGIC -- silver.clientes_quarentena → WHERE _valido = false
# MAGIC ```
# MAGIC
# MAGIC Na nossa pipeline demonstramos **as duas abordagens**, de propósito:
# MAGIC - `silver.apolices` (Python) usa **drop** para prêmios ≤ 0 (`src/03_silver_apolices.py`)
# MAGIC - `silver.clientes` e `silver.sinistros` usam **quarentena** (`src/02`, `src/04`)
# MAGIC
# MAGIC > 💡 **Expectations vs DQX (Módulo 2):** Expectations fazem qualidade *inline*
# MAGIC > e estrutural (nulo, domínio, formato). A validação **profunda** — ex. dígito
# MAGIC > verificador de CPF/CNPJ, perfilamento — fica para o **DQX**. Por isso aqui só
# MAGIC > checamos a *estrutura* do CPF, não o checksum.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ CDC com AUTO CDC e SCD Type 2
# MAGIC
# MAGIC Para **dimensões que mudam ao longo do tempo** (ex.: o preço de um produto),
# MAGIC usamos um *feed* de mudanças (`operation`, `sequenceNum`) e o comando **AUTO CDC**:
# MAGIC
# MAGIC ```sql
# MAGIC -- ver src/05_gold.sql
# MAGIC CREATE OR REFRESH STREAMING TABLE gold.dim_produto;
# MAGIC
# MAGIC CREATE FLOW dim_produto_cdc AS AUTO CDC INTO gold.dim_produto
# MAGIC FROM STREAM(bronze.produtos_cdc)
# MAGIC KEYS (produto_id)
# MAGIC APPLY AS DELETE WHEN operation = 'DELETE'
# MAGIC SEQUENCE BY sequenceNum
# MAGIC COLUMNS * EXCEPT (operation, sequenceNum)
# MAGIC STORED AS SCD TYPE 2;       -- ← mantém HISTÓRICO
# MAGIC ```
# MAGIC
# MAGIC - **SCD Type 1** → sobrescreve (só estado atual).
# MAGIC - **SCD Type 2** → mantém histórico: cada versão ganha **`__START_AT`** / **`__END_AT`**.
# MAGIC   A versão **atual** tem `__END_AT IS NULL`. Um `DELETE` **fecha** o registro.
# MAGIC
# MAGIC No hands-on você verá o histórico de **reajuste de preço** dos produtos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5️⃣ Parametrização por ambiente (dev/prod)
# MAGIC
# MAGIC Nada de hardcode! Os nomes de catálogo/schema e o caminho da landing vêm da
# MAGIC **`configuration`** da pipeline e são lidos no código:
# MAGIC
# MAGIC - **SQL:** `${catalog}`, `${bronze_schema}`, `${landing_path}` (substituição textual)
# MAGIC - **Python:** `spark.conf.get("catalog")`
# MAGIC
# MAGIC ```json
# MAGIC // configuration da pipeline (no Módulo 3, isso vira variável de ambiente no DABs)
# MAGIC {
# MAGIC   "catalog": "db_seguros_workshop",
# MAGIC   "bronze_schema": "bronze", "silver_schema": "silver", "gold_schema": "gold",
# MAGIC   "landing_path": "/Volumes/db_seguros_workshop/bronze/landing"
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC 👉 É exatamente isso que permite, no **Módulo 3 (DABs)**, fazer deploy da **mesma**
# MAGIC pipeline em `dev` e `prod` apenas trocando os valores por *target*.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6️⃣ Monitoramento nativo: o *event log*
# MAGIC
# MAGIC Toda pipeline grava um **event log** com métricas de execução e de **qualidade**
# MAGIC (quantos registros passaram/falharam em cada expectation). Consultamos via TVF:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT * FROM event_log('<pipeline-id>')
# MAGIC WHERE event_type = 'flow_progress';
# MAGIC ```
# MAGIC
# MAGIC No hands-on vamos extrair as métricas de expectations das `apolices`
# MAGIC (quantos prêmios foram descartados, quantos status ficaram fora do domínio etc.).

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Resumo
# MAGIC
# MAGIC | Padrão | Onde, na nossa pipeline |
# MAGIC |---|---|
# MAGIC | Auto Loader + rescued data + schema evolution | `src/01_bronze.sql` |
# MAGIC | Quarentena (SQL) + dedup + expectations | `src/02_silver_clientes.sql` |
# MAGIC | Expectations Python (drop + warn) + normalização | `src/03_silver_apolices.py` |
# MAGIC | Integridade referencial (FK) + quarentena | `src/04_silver_sinistros.sql` |
# MAGIC | AUTO CDC + SCD Type 2 + Materialized Views | `src/05_gold.sql` |
# MAGIC | Parametrização por `configuration` | todos os arquivos |
# MAGIC
# MAGIC **➡️ Próximo:** abra **`01_HANDS_ON_pipeline`** para criar e executar a pipeline,
# MAGIC explorar os resultados e ler o event log.
