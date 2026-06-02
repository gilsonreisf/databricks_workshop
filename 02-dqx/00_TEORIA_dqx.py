# Databricks notebook source
# MAGIC %md
# MAGIC # 📚 Módulo 2 — DQX: Qualidade de Dados como Código (Teoria)
# MAGIC
# MAGIC O **Databricks DQX** (`databricks-labs-dqx`) é um framework open-source (Databricks Labs)
# MAGIC para **definir, medir e tratar** qualidade de dados em PySpark — batch ou streaming.
# MAGIC Ele **complementa** as Expectations das Declarative Pipelines.
# MAGIC
# MAGIC > Versão usada no workshop: **`databricks-labs-dqx==0.13.0`** (projeto Labs, sem SLA;
# MAGIC > **fixe a versão** pois há breaking changes entre minors).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ DLT Expectations × DQX — quando usar cada um
# MAGIC
# MAGIC | | **DLT Expectations** | **DQX** |
# MAGIC |---|---|---|
# MAGIC | Escopo | Só dentro de pipelines declarativas | Qualquer job Spark, batch/streaming, notebook |
# MAGIC | Momento | Qualidade **inline** durante a ingestão | Validação **profunda**, pós-ingestão / camadas analíticas |
# MAGIC | Quarentena nativa | Não (drop/fail/warn) | **Sim** (split válidos × quarentena) |
# MAGIC | Detalhe da falha | Limitado (contadores) | **Rico**: struct por linha (regra, mensagem, colunas, timestamp) |
# MAGIC | Definição de regras | Inline no código | **Python ou YAML/tabela** + **profiling automático** |
# MAGIC | Checks de dataset | Limitado | Unicidade, FK, agregações, anomalias, comparação |
# MAGIC
# MAGIC **Mensagem-chave do workshop:**
# MAGIC - **Expectations** (Módulo 1) → barreira estrutural barata, *inline*: nulo, domínio, formato.
# MAGIC - **DQX** (este módulo) → validação profunda e governada: ex. **dígito verificador de
# MAGIC   CPF/CNPJ**, perfis estatísticos, regras reutilizáveis versionadas, relatórios.
# MAGIC
# MAGIC > 💡 Lembra dos **172 CPFs inválidos** que passaram pela `silver.clientes`? Eles têm
# MAGIC > formato OK (11 dígitos), mas **checksum errado**. A pipeline não pegou (de propósito);
# MAGIC > o DQX vai pegar agora.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Conceitos centrais do DQX
# MAGIC
# MAGIC **Criticidade** de cada regra:
# MAGIC - `error` → falha **crítica** → no split, a linha vai para **quarentena**.
# MAGIC - `warn`  → não-crítico → a linha **permanece** nos válidos, mas fica **marcada**.
# MAGIC
# MAGIC **Colunas de resultado** anexadas ao DataFrame:
# MAGIC - **`_errors`**   → array de structs dos checks `error` que falharam.
# MAGIC - **`_warnings`** → array de structs dos checks `warn` que falharam.
# MAGIC
# MAGIC Cada struct traz: `name`, `message`, `columns`, `filter`, `function`, `run_time`, ...
# MAGIC
# MAGIC **Dois modos de aplicação:**
# MAGIC ```python
# MAGIC result_df               = dq.apply_checks_by_metadata(df, checks)         # marca tudo num só df
# MAGIC valid_df, quarantine_df = dq.apply_checks_by_metadata_and_split(df, checks) # separa válidos/quarentena
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Definindo regras: Python e/ou YAML (metadata)
# MAGIC
# MAGIC As regras podem ser código Python ou **metadata** (dict/YAML) — versionável em Git,
# MAGIC carregável de arquivo ou tabela Delta. Exemplo (metadata):
# MAGIC
# MAGIC ```yaml
# MAGIC - name: uf_no_dominio
# MAGIC   criticality: error
# MAGIC   check:
# MAGIC     function: is_in_list
# MAGIC     arguments: { column: uf, allowed: [SP, RJ, MG, ...] }
# MAGIC
# MAGIC - name: cpf_digito_verificador
# MAGIC   criticality: error
# MAGIC   filter: "tipo_pessoa = 'PF'"          # aplica só a Pessoa Física
# MAGIC   check:
# MAGIC     function: sql_expression
# MAGIC     arguments:
# MAGIC       expression: "CASE WHEN cpf IS NOT NULL THEN ops.valida_cpf(cpf) ELSE false END"
# MAGIC       msg: "CPF com dígito verificador inválido"
# MAGIC ```
# MAGIC
# MAGIC Funções de check úteis: `is_not_null`, `is_in_list`, `is_in_range`, `regex_match`,
# MAGIC `is_unique`, `foreign_key`, `is_not_in_future`, `sql_expression` (SQL custom), etc.
# MAGIC
# MAGIC > **`sql_expression`**: a expressão que **avalia TRUE = passa**, FALSE = falha.
# MAGIC > Proteja chamadas a funções com `CASE WHEN ... IS NOT NULL` para não lançar exceção.
# MAGIC > É assim que plugamos nossas **funções UC** `valida_cpf` / `valida_cnpj`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Profiling automático (ponto de partida, não produção)
# MAGIC
# MAGIC O **DQProfiler** perfila os dados e o **DQGenerator** sugere regras candidatas
# MAGIC automaticamente — ótimo para *começar* (depois você cura as regras):
# MAGIC
# MAGIC ```python
# MAGIC from databricks.labs.dqx.profiler.profiler import DQProfiler
# MAGIC from databricks.labs.dqx.profiler.generator import DQGenerator
# MAGIC summary, profiles = DQProfiler(ws).profile(df)
# MAGIC candidatas = DQGenerator(ws).generate_dq_rules(profiles)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5️⃣ Relatórios e alertas
# MAGIC
# MAGIC - **Relatório:** basta explodir `_errors`/`_warnings` e agregar por regra — ou usar o
# MAGIC   **dashboard de qualidade** que o DQX instala (`databricks labs install dqx`).
# MAGIC - **Alerta de threshold:** o padrão é um **Databricks SQL Alert** sobre a tabela de
# MAGIC   quarentena (ex.: disparar quando `count(*) > limite`), ou um *gate* no job que
# MAGIC   **falha** se a taxa de erro ultrapassar o limite — é o que ligamos ao DABs no Módulo 3.
# MAGIC
# MAGIC **➡️ Próximo:** abra **`01_HANDS_ON_dqx`** para perfilar, criar regras (incluindo o
# MAGIC checksum de CPF/CNPJ), aplicar com quarentena e montar o gate de qualidade.
