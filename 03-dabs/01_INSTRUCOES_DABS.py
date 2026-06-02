# Databricks notebook source
# MAGIC %md
# MAGIC # 🛠️ Módulo 3 — Hands-On: a esteira DABs passo a passo
# MAGIC
# MAGIC > ⚠️ **DABs roda na CLI, no seu TERMINAL local — não dentro do notebook.**
# MAGIC > Este notebook é o **guia de referência**. Abra um terminal na sua máquina e siga
# MAGIC > as seções **0 → 6** na ordem. Os comandos foram testados e são reproduzíveis.
# MAGIC
# MAGIC **Você vai construir:** um bundle que empacota a pipeline (Módulo 1) + um job com
# MAGIC **gate de qualidade DQX** (Módulo 2), e fazer deploy parametrizado em `dev` e `prod`.
# MAGIC
# MAGIC **Tempo estimado:** ~30–40 min. **Pré-conhecimento:** terminal básico.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Visão geral da esteira (o que vamos fazer)
# MAGIC
# MAGIC | Etapa | O quê | Comando |
# MAGIC |---|---|---|
# MAGIC | **Setup 0.1** | Instalar a Databricks CLI | (ver abaixo por SO) |
# MAGIC | **Setup 0.2** | Autenticar no workspace (SSO) | `databricks auth login ...` |
# MAGIC | **Setup 0.3** | Obter os arquivos do bundle na máquina | git / download |
# MAGIC | **Setup 0.4** | Configurar `databricks.yml` (host + profile) | editar arquivo |
# MAGIC | **Setup 0.5** | (opcional) Ambiente Python p/ o pytest | `venv` + `pip` |
# MAGIC | **Gate 1** | Validar schema/sintaxe | `bundle validate` |
# MAGIC | **Gate 2** | Testes unitários | `pytest` |
# MAGIC | **Gate 3** | Dry-run (plano) | `bundle plan` |
# MAGIC | **Gate 4** | Deploy em dev | `bundle deploy -t dev` |
# MAGIC | **Gate 5** | Executar + gate de qualidade | `bundle run ... -t dev` |
# MAGIC | **Gate 6** | Promover para prod | `... -t prod` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.1 — Instalar a Databricks CLI (nova, **não** a antiga via pip)
# MAGIC
# MAGIC > Precisamos da **CLI v0.240+** (escrita em Go). A antiga `pip install databricks-cli`
# MAGIC > **não** serve para bundles. Confira ao final com `databricks --version`.
# MAGIC
# MAGIC **macOS / Linux (Homebrew):**
# MAGIC ```bash
# MAGIC brew tap databricks/tap
# MAGIC brew install databricks
# MAGIC ```
# MAGIC
# MAGIC **macOS / Linux (script oficial, sem brew):**
# MAGIC ```bash
# MAGIC curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sudo sh
# MAGIC ```
# MAGIC
# MAGIC **Windows (winget ou Chocolatey):**
# MAGIC ```powershell
# MAGIC winget install Databricks.DatabricksCLI
# MAGIC # ou:  choco install databricks-cli
# MAGIC ```
# MAGIC
# MAGIC **Verificar:**
# MAGIC ```bash
# MAGIC databricks --version
# MAGIC # esperado: Databricks CLI v0.2xx.x  (>= 0.240)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.2 — Autenticar no workspace (SSO) e descobrir seu PROFILE
# MAGIC
# MAGIC Um **profile** é um conjunto de credenciais salvo em `~/.databrickscfg`. Vamos criar
# MAGIC um por SSO (OAuth U2M). Troque o host pelo **seu** workspace.
# MAGIC
# MAGIC ```bash
# MAGIC # cria/atualiza o profile "db-workshop" via login no navegador (SSO)
# MAGIC databricks auth login https://SEU-WORKSPACE.cloud.databricks.com --profile db-workshop
# MAGIC ```
# MAGIC
# MAGIC Uma janela do navegador abre → faça login → volte ao terminal. Valide:
# MAGIC ```bash
# MAGIC databricks auth profiles
# MAGIC # procure seu profile com  Valid: YES
# MAGIC
# MAGIC databricks current-user me --profile db-workshop   # confirma a identidade
# MAGIC ```
# MAGIC
# MAGIC > 📝 **Anote o nome do profile** (`db-workshop` no exemplo). Você vai colocá-lo no
# MAGIC > `databricks.yml`. Se já tiver um profile válido para o workspace, pode reutilizá-lo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.3 — Obter os arquivos do bundle na sua máquina
# MAGIC
# MAGIC O `databricks bundle` lê arquivos **locais**. Você precisa da pasta `03-dabs/bundle/`
# MAGIC (com o `databricks.yml`) no seu computador. Escolha **uma** opção:
# MAGIC
# MAGIC **Opção A — Git (recomendado):** se o material do workshop está num repositório:
# MAGIC ```bash
# MAGIC git clone <url-do-repo-do-workshop>
# MAGIC cd <repo>/workshop-db-seguros/03-dabs/bundle
# MAGIC ```
# MAGIC
# MAGIC **Opção B — Exportar do workspace** (se os arquivos estão no seu Workspace Databricks):
# MAGIC ```bash
# MAGIC databricks workspace export-dir \
# MAGIC   /Workspace/Users/SEU-USUARIO/workshop-db-seguros/03-dabs/bundle \
# MAGIC   ./bundle --profile db-workshop
# MAGIC cd bundle
# MAGIC ```
# MAGIC
# MAGIC **Opção C — Pasta compartilhada/zip:** descompacte o material recebido e entre na pasta:
# MAGIC ```bash
# MAGIC cd caminho/para/workshop-db-seguros/03-dabs/bundle
# MAGIC ```
# MAGIC
# MAGIC Confirme que você está no lugar certo (deve listar o `databricks.yml`):
# MAGIC ```bash
# MAGIC ls
# MAGIC # databricks.yml   resources/   src/   tests/   pytest.ini
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.4 — Configurar o `databricks.yml` (host + profile) ⚙️
# MAGIC
# MAGIC Abra `databricks.yml` e, em **cada target** (`dev` e `prod`), ajuste `host` e `profile`
# MAGIC para o **seu** workspace e o profile do Setup 0.2:
# MAGIC
# MAGIC ```yaml
# MAGIC targets:
# MAGIC   dev:
# MAGIC     mode: development
# MAGIC     default: true
# MAGIC     workspace:
# MAGIC       host: https://SEU-WORKSPACE.cloud.databricks.com   # ← troque
# MAGIC       profile: db-workshop                                # ← troque
# MAGIC     variables:
# MAGIC       catalog: db_seguros_workshop                        # ← seu catálogo (Módulo 0)
# MAGIC       ...
# MAGIC ```
# MAGIC
# MAGIC > 💡 As **variáveis** (`catalog`, `*_schema`, `landing_path`) devem bater com o que
# MAGIC > você criou no Módulo 0 (notebook de setup). O `prod` usa schemas `*_prod` — crie-os
# MAGIC > antes de rodar o `prod`, ou ajuste para schemas existentes.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.5 — (opcional) Ambiente Python para o pytest (Gate 2)
# MAGIC
# MAGIC Só necessário para rodar os testes unitários localmente:
# MAGIC ```bash
# MAGIC python3 -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
# MAGIC pip install pyspark==3.5.* pytest
# MAGIC ```
# MAGIC > Alternativa: usar **Databricks Connect** em vez de pyspark local. Para o workshop,
# MAGIC > `pyspark` local é mais simples.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup 0.6 — ⚠️ Se aparecer erro de Terraform (`openpgp: key expired`)
# MAGIC
# MAGIC Os comandos `validate`/`plan`/`deploy`/`run` usam o **Terraform** por baixo. A CLI
# MAGIC baixa o binário do Terraform e **verifica a assinatura GPG** — se você vir:
# MAGIC
# MAGIC ```
# MAGIC Error: error downloading Terraform: unable to verify checksums signature: openpgp: key expired
# MAGIC ```
# MAGIC
# MAGIC a solução é **usar um Terraform instalado localmente** (a CLI pula o download/verificação):
# MAGIC
# MAGIC ```bash
# MAGIC # 1) instalar o Terraform
# MAGIC brew install terraform                 # macOS
# MAGIC #   Linux: https://developer.hashicorp.com/terraform/install
# MAGIC #   Windows: choco install terraform   (ou winget install Hashicorp.Terraform)
# MAGIC
# MAGIC # 2) apontar a CLI do Databricks para o Terraform local
# MAGIC export DATABRICKS_TF_EXEC_PATH="$(which terraform)"
# MAGIC #    descubra a versão instalada e use o NÚMERO exato (ex.: 1.15.5):
# MAGIC terraform version        # ex.: "Terraform v1.15.5"
# MAGIC export DATABRICKS_TF_VERSION="1.15.5"   # ← ajuste para a versão que apareceu acima
# MAGIC
# MAGIC # confira:
# MAGIC echo "$DATABRICKS_TF_EXEC_PATH" && echo "$DATABRICKS_TF_VERSION"
# MAGIC ```
# MAGIC > A `DATABRICKS_TF_VERSION` deve ser **exatamente** a versão do binário local
# MAGIC > (`terraform version`), senão a CLI reclama (`terraform binary ... is X but expected Y`).
# MAGIC > 💡 Adicione os dois `export` ao seu `~/.zshrc`/`~/.bashrc` para não repetir a cada
# MAGIC > sessão. No Windows (PowerShell): `setx DATABRICKS_TF_EXEC_PATH "C:\caminho\terraform.exe"`.

# COMMAND ----------

# MAGIC %md
# MAGIC # ▶️ A ESTEIRA (gates 1 a 6)
# MAGIC A partir daqui, todos os comandos rodam **dentro de `03-dabs/bundle/`**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 1 — Validação de schema/sintaxe
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle validate -t dev
# MAGIC databricks bundle validate -t prod
# MAGIC ```
# MAGIC **Saída esperada:**
# MAGIC ```
# MAGIC Name: db_seguros_workshop
# MAGIC Target: dev
# MAGIC Workspace:
# MAGIC   Host: https://SEU-WORKSPACE.cloud.databricks.com
# MAGIC   User: voce@empresa.com
# MAGIC Validation OK!
# MAGIC ```
# MAGIC Erros aqui são de YAML, variáveis ou caminhos de arquivo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 2 — Testes unitários das transformações (pytest)
# MAGIC
# MAGIC ```bash
# MAGIC pytest tests/ -v
# MAGIC ```
# MAGIC **Saída esperada:** 3 testes `PASSED` (normalização de `ramo`, tipagem, contagem).
# MAGIC Testa a função pura `normalizar_apolices` (a MESMA usada pela pipeline) **sem tocar
# MAGIC o workspace**.
# MAGIC
# MAGIC > 💡 Padrão para Spark testável: extrair a lógica em **funções puras**
# MAGIC > (`src/pipeline/transforms.py`) e testá-las isoladamente. O `pytest.ini` já coloca
# MAGIC > `src/pipeline` no `PYTHONPATH`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 3 — Dry-run (plano)
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle plan -t dev
# MAGIC ```
# MAGIC Mostra **o que seria criado/alterado** (a pipeline e o job) antes de aplicar — a sua
# MAGIC "revisão de PR" local.

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚠️ Migração: remova a pipeline manual do Módulo 1 primeiro
# MAGIC
# MAGIC No Módulo 1 criamos a pipeline **manualmente** (pela UI). Agora ela passa a ser
# MAGIC **gerenciada pelo bundle**. Como uma tabela só pode ter **um dono**, a pipeline do
# MAGIC bundle não consegue assumir as tabelas `bronze/silver/gold` enquanto a pipeline
# MAGIC manual existir. Antes do deploy:
# MAGIC
# MAGIC 1. **Jobs & Pipelines** → abra a pipeline manual do Módulo 1 → **Delete**.
# MAGIC 2. Dropar as tabelas que ela publicou (serão recriadas pela pipeline do bundle):
# MAGIC ```sql
# MAGIC DROP TABLE IF EXISTS db_seguros_workshop.bronze.clientes;     -- e demais bronze/*
# MAGIC DROP TABLE IF EXISTS db_seguros_workshop.silver.clientes;     -- e demais silver/*
# MAGIC DROP TABLE IF EXISTS db_seguros_workshop.gold.dim_produto;    -- e demais gold/*
# MAGIC ```
# MAGIC > 💡 Essa é a história real de **promover** uma pipeline interativa para IaC: a partir
# MAGIC > de agora, o **bundle** é a fonte única da verdade — nada de criar/editar na UI.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 4 — Deploy em dev
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle deploy -t dev
# MAGIC ```
# MAGIC **Saída esperada:**
# MAGIC ```
# MAGIC Uploading bundle files to /Workspace/Users/voce@empresa.com/.bundle/db_seguros_workshop/dev/files...
# MAGIC Deploying resources...
# MAGIC Updating deployment state...
# MAGIC Deployment complete!
# MAGIC ```
# MAGIC Vá em **Jobs & Pipelines**: você verá a pipeline e o job com prefixo `[dev <user>]`
# MAGIC e schedules pausados (comportamento do `mode: development`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 5 — Executar + gate de qualidade 🎯
# MAGIC
# MAGIC ```bash
# MAGIC # roda o job completo: pipeline → DQX gate → condition → publicar gold
# MAGIC databricks bundle run orquestracao_medallion -t dev
# MAGIC
# MAGIC # (opcional) rodar só a pipeline, ou validar o grafo sem materializar:
# MAGIC databricks bundle run medallion -t dev
# MAGIC databricks bundle run medallion -t dev --validate-only
# MAGIC ```
# MAGIC O comando imprime a **URL do run** e acompanha até terminar. **Saída esperada (fim):**
# MAGIC ```
# MAGIC ... TERMINATED SUCCESS
# MAGIC Task gate_qualidade_dqx:
# MAGIC true
# MAGIC ```
# MAGIC **Observe o gate em ação** (abra a URL do run): se a taxa de erro do DQX ficar
# MAGIC **abaixo** do limite → `verificar_gate = true` → `publicar_gold` executa. Se ficar
# MAGIC **acima**, a `publicar_gold` é **pulada** (a Gold não é promovida).
# MAGIC
# MAGIC > 🧪 **Teste o gate FALHANDO:** edite a task `gate_qualidade_dqx` no
# MAGIC > `resources/orchestration_job.yml`, adicionando `threshold: "0.01"` em
# MAGIC > `base_parameters`, faça `deploy -t dev` e rode de novo. Veja a `publicar_gold`
# MAGIC > ser **pulada** — o gate barrou a promoção.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gate 6 — Promoção para produção
# MAGIC
# MAGIC Só depois de dev verde. (Crie antes os schemas `*_prod` se for executar a pipeline.)
# MAGIC ```bash
# MAGIC databricks bundle validate -t prod
# MAGIC databricks bundle plan     -t prod
# MAGIC databricks bundle deploy   -t prod
# MAGIC databricks bundle run orquestracao_medallion -t prod
# MAGIC ```
# MAGIC Em `prod`: nomes **sem** prefixo `[dev]`, schemas `*_prod`, schedules ativos — tudo a
# MAGIC partir do **mesmo código**, só trocando o `-t`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔧 Troubleshooting (erros comuns)
# MAGIC
# MAGIC | Sintoma | Causa provável | Solução |
# MAGIC |---|---|---|
# MAGIC | `Error: cannot find databricks.yml` | terminal na pasta errada | `cd` para `03-dabs/bundle/` |
# MAGIC | `default auth: cannot get access token ... reauthenticate` | profile expirado | `databricks auth login ... --profile <seu>` |
# MAGIC | `... and ... match <host> in ~/.databrickscfg. Use --profile` | **vários profiles** apontam para o mesmo host | garanta `profile:` no `databricks.yml`; ou tenha só 1 profile p/ aquele host |
# MAGIC | `is not a notebook` / arquivo não encontrado na pipeline | caminho errado nos `libraries` | confira os paths em `resources/*.pipeline.yml` |
# MAGIC | `Table ... is already managed by pipeline ...` | tabela tem outro dono (pipeline manual) | faça a **Migração** acima (delete a pipeline + drop tabelas) |
# MAGIC | `must set 'workspace.root_path'` no target prod | `mode: production` exige root_path | já vem configurado com `${workspace.current_user.userName}` |
# MAGIC | pytest: `ModuleNotFoundError: transforms` | PYTHONPATH | rode `pytest` **de dentro de** `bundle/` (o `pytest.ini` cuida do resto) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Limpeza (ao final do workshop)
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle destroy -t dev
# MAGIC databricks bundle destroy -t prod
# MAGIC ```
# MAGIC Remove os recursos (pipeline e job) criados pelo bundle. As tabelas materializadas
# MAGIC pela pipeline também são removidas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎓 Exercícios
# MAGIC 1. Adicione uma **variável** `threshold_qualidade` no `databricks.yml` e passe-a à
# MAGIC    task de gate via `base_parameters` (em vez do default fixo).
# MAGIC 2. Faça o gate **falhar** em dev (threshold baixo) e confirme que `publicar_gold` é pulada.
# MAGIC 3. Adicione uma **tag** `time: engenharia-dados` ao job via `presets.tags` no target.
# MAGIC 4. Quebre um teste de propósito (mude o esperado em `tests/`) e veja o Gate 2 barrar
# MAGIC    a promoção **antes** de qualquer deploy.
# MAGIC
# MAGIC ---
# MAGIC **➡️ Próximo módulo:** `04-observabilidade/` — System Tables, lineage e governança
# MAGIC pós-deploy.
