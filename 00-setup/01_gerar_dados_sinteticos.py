# Databricks notebook source
# MAGIC %md
# MAGIC # 🏭 Geração de Dados Sintéticos — DB Seguros
# MAGIC
# MAGIC Este notebook gera os **dados crus** da seguradora fictícia **DB Seguros** e os grava
# MAGIC como arquivos (CSV/JSON) no Volume de *landing*, organizados por data de carga (`dt=`).
# MAGIC Esses arquivos são a **fonte** lida pela pipeline (Auto Loader) no Módulo 1.
# MAGIC
# MAGIC > ⚠️ **Importante:** os dados contêm **erros propositais** (CPFs inválidos, FKs órfãs,
# MAGIC > prêmios negativos, datas impossíveis, etc.). Isso é **intencional** — são esses
# MAGIC > problemas que os módulos de qualidade (Expectations e DQX) vão detectar e tratar.
# MAGIC
# MAGIC ## Modelo de dados (8 entidades)
# MAGIC
# MAGIC ```
# MAGIC  produtos ──┐                 corretores
# MAGIC             │                      │
# MAGIC             ▼                      ▼
# MAGIC  clientes ───────►  apolices  ◄────┘
# MAGIC                       │  │
# MAGIC          ┌────────────┘  └─────────────┐
# MAGIC          ▼               ▼              ▼
# MAGIC     coberturas       parcelas       sinistros
# MAGIC
# MAGIC  produtos_cdc  ──►  (feed CDC p/ dimensão SCD Type 2 no Módulo 1)
# MAGIC ```
# MAGIC
# MAGIC | Entidade | Descrição | Formato | Chaves estrangeiras |
# MAGIC |---|---|---|---|
# MAGIC | `produtos` | Catálogo de produtos por ramo | CSV | — |
# MAGIC | `corretores` | Corretores/agentes | CSV | — |
# MAGIC | `clientes` | Segurados PF e PJ | CSV | — |
# MAGIC | `apolices` | Apólices emitidas | CSV | cliente_id, produto_id, corretor_id |
# MAGIC | `coberturas` | Coberturas por apólice | CSV | apolice_id |
# MAGIC | `parcelas` | Parcelas de pagamento | CSV | apolice_id |
# MAGIC | `sinistros` | Sinistros (claims) | **JSON** | apolice_id |
# MAGIC | `produtos_cdc` | Feed de mudanças de produto (preço) | CSV | produto_id |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Catálogo de erros propositais
# MAGIC
# MAGIC | # | Entidade | Erro injetado | % aprox. | Check-alvo (Expectations/DQX) |
# MAGIC |---|---|---|---|---|
# MAGIC | 1 | clientes | CPF com dígito verificador inválido | 5% PF | validação de checksum CPF |
# MAGIC | 2 | clientes | CNPJ malformado (dígitos a menos) | 4% PJ | regex/checksum CNPJ |
# MAGIC | 3 | clientes | UF inválida (`XX`) | 3% | `uf in (27 UFs)` |
# MAGIC | 4 | clientes | e-mail malformado (sem `@`) | 6% | regex de e-mail |
# MAGIC | 5 | clientes | CEP malformado | 4% | regex `\d{5}-?\d{3}` |
# MAGIC | 6 | clientes | nulo em campo obrigatório (`nome_razao_social`) | 2% | `is_not_null` |
# MAGIC | 7 | clientes | duplicata de `cliente_id` | 3% | `is_unique` |
# MAGIC | 8 | apolices | prêmio negativo ou zero | 4% | `premio_total > 0` |
# MAGIC | 9 | apolices | valor_segurado nulo/negativo | 3% | `valor_segurado >= 0` |
# MAGIC | 10 | apolices | data de emissão impossível (2099) e vigência invertida | 3% | regra temporal |
# MAGIC | 11 | apolices | status fora do domínio (`PENDENTE`) | 5% | `status in (enum)` |
# MAGIC | 12 | sinistros | FK órfã (apolice_id inexistente) | 4% | integridade referencial |
# MAGIC | 13 | sinistros | data fora da vigência / aviso < ocorrência | 4% | regra temporal de negócio |
# MAGIC | 14 | parcelas | soma das parcelas ≠ prêmio e valor negativo | 4% | reconciliação financeira |
# MAGIC | (bônus) | apolices | espaços/case em `ramo`/`forma_pagamento` | 5% | normalização (`trim`/`upper`) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Instalação de dependências
# MAGIC
# MAGIC - **Faker** (`pt_BR`) — único pacote que gera CPF/CNPJ com dígito verificador **válido**,
# MAGIC   além de CEP, UF, nomes e empresas brasileiras.
# MAGIC - **Polars** — geração vetorizada e escrita rápida de CSV/JSON.

# COMMAND ----------

# MAGIC %pip install --quiet polars==1.* faker==30.*
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Parâmetros

# COMMAND ----------

dbutils.widgets.text("catalog", "db_seguros_workshop", "01 - Catálogo")
dbutils.widgets.text("bronze_schema", "bronze", "02 - Schema Bronze")
dbutils.widgets.text("landing_volume", "landing", "03 - Volume de landing")
dbutils.widgets.text("seed", "42", "04 - Seed (reprodutibilidade)")
dbutils.widgets.dropdown("reset_landing", "true", ["true", "false"], "05 - Limpar landing antes?")

catalog = dbutils.widgets.get("catalog").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
SEED = int(dbutils.widgets.get("seed"))
RESET = dbutils.widgets.get("reset_landing") == "true"

LANDING = f"/Volumes/{catalog}/{bronze_schema}/{landing_volume}"
print(f"Landing zone: {LANDING}")
print(f"Seed        : {SEED}")
print(f"Reset       : {RESET}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Imports, constantes e helpers

# COMMAND ----------

import os
import shutil
import numpy as np
import polars as pl
from faker import Faker

rng = np.random.default_rng(SEED)
fake = Faker("pt_BR")
Faker.seed(SEED)

# 27 UFs válidas (domínio de referência)
UFS = ["AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS",
       "MG", "PA", "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC",
       "SP", "SE", "TO"]
RAMOS = ["RURAL", "RESIDENCIAL", "EMPRESARIAL", "AUTO", "VIDA"]
RAMO_P = [0.12, 0.25, 0.13, 0.35, 0.15]
STATUS_APOLICE = ["ATIVA", "CANCELADA", "SUSPENSA", "VENCIDA", "EM_ANALISE"]
FORMA_PGTO = ["BOLETO", "CARTAO", "DEBITO_AUTOMATICO", "PIX"]
STATUS_SINISTRO = ["ABERTO", "EM_REGULACAO", "APROVADO", "NEGADO", "PAGO"]
STATUS_PARCELA = ["PAGO", "EM_ABERTO", "ATRASADO", "CANCELADO"]
COBERTURAS_POR_RAMO = {
    "AUTO": ["COLISAO", "ROUBO_FURTO", "TERCEIROS", "VIDRO"],
    "RESIDENCIAL": ["INCENDIO", "ROUBO", "VENDAVAL", "DANOS_ELETRICOS"],
    "EMPRESARIAL": ["INCENDIO", "RESPONSABILIDADE_CIVIL", "LUCROS_CESSANTES"],
    "RURAL": ["GRANIZO", "SECA", "INCENDIO_LAVOURA", "MORTE_ANIMAL"],
    "VIDA": ["MORTE", "INVALIDEZ", "DOENCAS_GRAVES"],
}

# Contador global de sequenceNum para o feed CDC
_seq_counter = {"n": 0}
def next_seq(k):
    _seq_counter["n"] += k
    return np.arange(_seq_counter["n"] - k + 1, _seq_counter["n"] + 1)

def mask(n, rate):
    """Máscara booleana de ~rate% sobre n linhas."""
    return rng.random(n) < rate

def write_csv(df: pl.DataFrame, entidade: str, dt: str):
    path = f"{LANDING}/{entidade}/dt={dt}"
    os.makedirs(path, exist_ok=True)
    df.write_csv(f"{path}/{entidade}_{dt}.csv")
    print(f"  ✍️  {entidade:14} dt={dt}  → {df.height:>6} linhas")

def write_json(df: pl.DataFrame, entidade: str, dt: str):
    path = f"{LANDING}/{entidade}/dt={dt}"
    os.makedirs(path, exist_ok=True)
    df.write_ndjson(f"{path}/{entidade}_{dt}.json")
    print(f"  ✍️  {entidade:14} dt={dt}  → {df.height:>6} linhas (JSON)")

# Pools de PII (Faker é mais lento por linha; geramos um pool e amostramos)
POOL = 2500
print("Gerando pools de PII com Faker pt_BR...")
cpf_pool = np.array([fake.cpf() for _ in range(POOL)])
cnpj_pool = np.array([fake.cnpj() for _ in range(POOL)])
nome_pool = np.array([fake.name() for _ in range(POOL)])
razao_pool = np.array([fake.company() for _ in range(POOL)])
email_pool = np.array([fake.email() for _ in range(POOL)])
cep_pool = np.array([fake.postcode() for _ in range(POOL)])
muni_pool = np.array([fake.city() for _ in range(POOL)])
tel_pool = np.array([fake.msisdn()[-11:] for _ in range(POOL)])
print("Pools prontos.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reset opcional da landing zone

# COMMAND ----------

if RESET and os.path.isdir(LANDING):
    for entry in os.listdir(LANDING):
        p = os.path.join(LANDING, entry)
        shutil.rmtree(p, ignore_errors=True)
    print(f"🧹 Landing zone limpa: {LANDING}")
else:
    print("Sem reset (ou landing vazia).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Dimensões de referência: `produtos` e `corretores`
# MAGIC
# MAGIC Pequenas, sem erros (são tabelas de referência). Geradas apenas no primeiro lote.

# COMMAND ----------

def gen_produtos():
    rows = []
    pid = 1
    for ramo in RAMOS:
        for _ in range(5):  # 5 produtos por ramo = 25
            rows.append({
                "produto_id": f"PRD-{pid:03d}",
                "ramo": ramo,
                "nome_produto": f"{ramo.capitalize()} {fake.word().capitalize()}",
                "premio_base": round(float(rng.uniform(300, 5000)), 2),
                "franquia_padrao": round(float(rng.uniform(200, 3000)), 2),
            })
            pid += 1
    return pl.DataFrame(rows)

def gen_corretores(n=150):
    return pl.DataFrame({
        "corretor_id": [f"COR-{i:04d}" for i in range(1, n + 1)],
        "nome": nome_pool[rng.integers(0, POOL, n)],
        "cpf_cnpj": np.where(rng.random(n) < 0.6,
                             cpf_pool[rng.integers(0, POOL, n)],
                             cnpj_pool[rng.integers(0, POOL, n)]),
        "susep": [f"{rng.integers(10**11, 10**12)}" for _ in range(n)],
        "uf_atuacao": rng.choice(UFS, n),
        "comissao_pct": np.round(rng.uniform(0, 25, n), 2),
        "ativo": rng.random(n) < 0.85,
    })

produtos = gen_produtos()
corretores = gen_corretores()
display(produtos)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Gerador de `clientes` (com erros 1–7)
# MAGIC
# MAGIC Estratégia: gerar **limpo** e depois aplicar uma camada de **injeção de erros** por
# MAGIC máscaras percentuais. Isso mantém os erros controlados e reprodutíveis.

# COMMAND ----------

def gen_clientes(n, id_start):
    is_pf = rng.random(n) < 0.70
    idx = rng.integers(0, POOL, n)
    df = pl.DataFrame({
        "cliente_id": [f"CLI-{i:06d}" for i in range(id_start, id_start + n)],
        "tipo_pessoa": np.where(is_pf, "PF", "PJ"),
        "nome_razao_social": np.where(is_pf, nome_pool[idx], razao_pool[idx]),
        "cpf": np.where(is_pf, cpf_pool[idx], None).tolist(),
        "cnpj": np.where(~is_pf, cnpj_pool[idx], None).tolist(),
        # data de nascimento em formato BR (dd/MM/yyyy) de propósito — silver fará o parse
        "data_nascimento": np.where(
            is_pf,
            np.array([fake.date_of_birth(minimum_age=18, maximum_age=80).strftime("%d/%m/%Y")
                      for _ in range(n)]),
            None).tolist(),
        "email": email_pool[idx],
        "telefone": tel_pool[idx],
        "cep": cep_pool[idx],
        "municipio": muni_pool[idx],
        "uf": rng.choice(UFS, n),
        "renda_faturamento": np.round(rng.lognormal(8.5, 0.9, n), 2),
        "data_cadastro": [fake.date_time_between(start_date="-3y").strftime("%Y-%m-%d %H:%M:%S")
                          for _ in range(n)],
    })

    # --- Injeção de erros ---
    # #1 CPF com dígito verificador inválido (corrompe último dígito)
    bad = mask(n, 0.05) & is_pf
    cpf = df["cpf"].to_list()
    for i in np.where(bad)[0]:
        if cpf[i]:
            cpf[i] = cpf[i][:-1] + str((int(cpf[i][-1]) + 1) % 10)
    df = df.with_columns(pl.Series("cpf", cpf))

    # #2 CNPJ malformado (remove os 2 últimos caracteres)
    bad = mask(n, 0.04) & (~is_pf)
    cnpj = df["cnpj"].to_list()
    for i in np.where(bad)[0]:
        if cnpj[i]:
            cnpj[i] = cnpj[i][:-2]
    df = df.with_columns(pl.Series("cnpj", cnpj))

    df = df.with_columns(
        # #3 UF inválida
        pl.when(pl.Series(mask(n, 0.03))).then(pl.lit("XX")).otherwise(pl.col("uf")).alias("uf"),
        # #4 e-mail malformado
        pl.when(pl.Series(mask(n, 0.06))).then(pl.col("email").str.replace("@", "_at_"))
          .otherwise(pl.col("email")).alias("email"),
        # #5 CEP malformado
        pl.when(pl.Series(mask(n, 0.04))).then(pl.lit("00ABC")).otherwise(pl.col("cep")).alias("cep"),
        # #6 nulo em campo obrigatório
        pl.when(pl.Series(mask(n, 0.02))).then(None).otherwise(pl.col("nome_razao_social"))
          .alias("nome_razao_social"),
    )

    # #7 duplicatas de cliente_id (~3%)
    dups = df.sample(fraction=0.03, seed=SEED)
    df = pl.concat([df, dups])
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Gerador de `apolices` (com erros 8–11 + bônus)

# COMMAND ----------

def gen_apolices(n, id_start, cliente_ids, produtos_df, corretor_ids):
    prod = produtos_df.sample(n, with_replacement=True, seed=SEED)
    ramo = prod["ramo"].to_numpy()
    inicio = (np.datetime64("2025-01-01") +
              rng.integers(0, 365, n).astype("timedelta64[D]"))
    premio = np.round(rng.lognormal(7.2, 0.8, n), 2)
    valor_seg = np.round(rng.lognormal(11.5, 1.0, n), 2)

    # #8 prêmio negativo/zero
    premio = np.where(mask(n, 0.04), -np.abs(premio), premio)
    # #9 valor_segurado negativo/nulo
    vs_bad = mask(n, 0.03)
    valor_seg = np.where(vs_bad, -np.abs(valor_seg), valor_seg)

    df = pl.DataFrame({
        "apolice_id": [f"APO-{i:07d}" for i in range(id_start, id_start + n)],
        "numero_apolice": [fake.bothify("??-########").upper() for _ in range(n)],
        "cliente_id": rng.choice(cliente_ids, n),
        "produto_id": prod["produto_id"].to_numpy(),
        "corretor_id": rng.choice(corretor_ids, n),
        "ramo": ramo,
        "status": rng.choice(STATUS_APOLICE, n),
        "data_emissao": [str(d) for d in inicio],
        "data_inicio_vigencia": [str(d) for d in inicio],
        "data_fim_vigencia": [str(d) for d in (inicio + np.timedelta64(365, "D"))],
        "valor_segurado": valor_seg,
        "premio_total": premio,
        "forma_pagamento": rng.choice(FORMA_PGTO, n),
        "qtd_parcelas": rng.choice([1, 3, 6, 12], n),
    })

    df = df.with_columns(
        # #10 data de emissão impossível (futuro) + vigência invertida
        pl.when(pl.Series(mask(n, 0.03))).then(pl.lit("2099-12-31"))
          .otherwise(pl.col("data_emissao")).alias("data_emissao"),
        # #11 status fora do domínio
        pl.when(pl.Series(mask(n, 0.05))).then(pl.lit("PENDENTE"))
          .otherwise(pl.col("status")).alias("status"),
        # bônus: espaços/case em ramo e forma_pagamento
        pl.when(pl.Series(mask(n, 0.05))).then(pl.lit(" Auto "))
          .otherwise(pl.col("ramo")).alias("ramo"),
        pl.when(pl.Series(mask(n, 0.05))).then(pl.col("forma_pagamento").str.to_lowercase())
          .otherwise(pl.col("forma_pagamento")).alias("forma_pagamento"),
    )
    # #9 (parte nula): zera alguns valor_segurado
    df = df.with_columns(
        pl.when(pl.Series(mask(n, 0.01))).then(None).otherwise(pl.col("valor_segurado"))
          .alias("valor_segurado"))
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Geradores de `coberturas`, `parcelas` (erro 14) e `sinistros` (erros 12–13)

# COMMAND ----------

def gen_coberturas(apolices_df, id_start):
    rows = []
    cid = id_start
    for ap in apolices_df.iter_rows(named=True):
        ramo = ap["ramo"].strip().upper()
        tipos = COBERTURAS_POR_RAMO.get(ramo, ["GERAL"])
        k = int(rng.integers(1, len(tipos) + 1))
        for tipo in rng.choice(tipos, size=k, replace=False):
            rows.append({
                "cobertura_id": f"Cob-{cid:08d}",
                "apolice_id": ap["apolice_id"],
                "tipo_cobertura": tipo,
                "limite_indenizacao": round(float(rng.uniform(10_000, 500_000)), 2),
                "franquia": round(float(rng.uniform(500, 10_000)), 2),
            })
            cid += 1
    return pl.DataFrame(rows), cid

def gen_parcelas(apolices_df, id_start):
    rows = []
    pid = id_start
    for ap in apolices_df.iter_rows(named=True):
        q = int(ap["qtd_parcelas"])
        premio = abs(ap["premio_total"] or 0.0)
        base = round(premio / q, 2) if q else 0.0
        venc0 = np.datetime64(ap["data_inicio_vigencia"][:10]) \
            if ap["data_inicio_vigencia"][:4] != "2099" else np.datetime64("2025-06-01")
        # #14: ~4% das apólices têm parcelas que não reconciliam + valor negativo
        quebra = rng.random() < 0.04
        for k in range(q):
            valor = base
            if quebra and k == 0:
                valor = -abs(base)  # valor negativo
            elif quebra:
                valor = round(base * 1.5, 2)  # soma != premio
            status = str(rng.choice(STATUS_PARCELA))
            rows.append({
                "parcela_id": f"PAR-{pid:09d}",
                "apolice_id": ap["apolice_id"],
                "numero_parcela": k + 1,
                "valor_parcela": valor,
                "data_vencimento": str(venc0 + np.timedelta64(30 * k, "D")),
                "data_pagamento": (str(venc0 + np.timedelta64(30 * k + int(rng.integers(0, 10)), "D"))
                                   if status == "PAGO" else None),
                "status": status,
                "forma_pagamento": ap["forma_pagamento"],
            })
            pid += 1
    return pl.DataFrame(rows), pid

def gen_sinistros(n, id_start, apolices_df, dt, schema_v2=False):
    ap_ids = apolices_df["apolice_id"].to_numpy()
    ap_sample = rng.choice(ap_ids, n)
    # #12 FK órfã: ~4% apontam para apólice inexistente
    orphan = mask(n, 0.04)
    ap_final = np.where(orphan, np.array([f"APO-9{i:06d}" for i in range(n)]), ap_sample)

    ocorr = (np.datetime64("2025-03-01") + rng.integers(0, 300, n).astype("timedelta64[D]"))
    aviso = ocorr + rng.integers(0, 15, n).astype("timedelta64[D]")
    # #13 aviso antes da ocorrência em ~4%
    bad_temporal = mask(n, 0.04)
    aviso = np.where(bad_temporal, ocorr - np.timedelta64(5, "D"), aviso)

    status = rng.choice(STATUS_SINISTRO, n)
    valor_est = np.round(rng.lognormal(9.5, 1.0, n), 2)
    # valor indenizado só quando PAGO (None caso contrário) — construído como lista p/ tipagem nullable
    valor_ind = [round(float(ve) * float(rng.uniform(0.5, 1.0)), 2) if s == "PAGO" else None
                 for ve, s in zip(valor_est, status)]

    data = {
        "sinistro_id": [f"SIN-{i:07d}" for i in range(id_start, id_start + n)],
        "apolice_id": ap_final,
        "tipo_cobertura": rng.choice(sum(COBERTURAS_POR_RAMO.values(), []), n),
        "data_ocorrencia": [str(d) for d in ocorr],
        "data_aviso": [str(d) for d in aviso],
        "status": status,
        "valor_estimado": valor_est,
        "valor_indenizado": valor_ind,
        "descricao": [fake.sentence(nb_words=8) for _ in range(n)],
        # campo aninhado (struct) para demonstrar JSON aninhado na bronze
        "local_ocorrencia": [{"municipio": str(m), "uf": str(u)}
                             for m, u in zip(muni_pool[rng.integers(0, POOL, n)],
                                             rng.choice(UFS, n))],
    }
    # schema evolution: lote 2 adiciona um novo campo
    if schema_v2:
        data["canal_aviso"] = rng.choice(["APP", "CALL_CENTER", "CORRETOR", "WHATSAPP"], n)
    return pl.DataFrame(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Feed CDC de `produtos` (para a dimensão SCD Type 2 no Módulo 1)
# MAGIC
# MAGIC O feed simula o que viria de um banco operacional via CDC: cada linha tem
# MAGIC `operation` (INSERT/UPDATE/DELETE) e `sequenceNum` (ordem das mudanças).
# MAGIC No Módulo 1, o `AUTO CDC ... STORED AS SCD TYPE 2` reconstrói o histórico de preços.

# COMMAND ----------

def gen_produtos_cdc_insert(produtos_df):
    n = produtos_df.height
    return produtos_df.with_columns(
        pl.lit("INSERT").alias("operation"),
        pl.Series("sequenceNum", next_seq(n)),
    )

def gen_produtos_cdc_update(produtos_df, n_updates=8, n_deletes=2):
    factor = pl.Series("f", 1 + rng.uniform(0.1, 0.3, n_updates))
    upd = produtos_df.sample(n_updates, seed=SEED + 1).with_columns(
        # reajuste de preço (10% a 30%)
        (pl.col("premio_base") * factor).round(2).alias("premio_base"),
        pl.lit("UPDATE").alias("operation"),
    )
    dele = produtos_df.sample(n_deletes, seed=SEED + 2).with_columns(
        pl.lit("DELETE").alias("operation"),
    )
    out = pl.concat([upd, dele])
    return out.with_columns(pl.Series("sequenceNum", next_seq(out.height)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Execução — LOTE 1 (`dt=2026-05-30`) — carga inicial

# COMMAND ----------

DT1 = "2026-05-30"
print(f"=== LOTE 1 ({DT1}) ===")

# Referência (só no lote 1)
write_csv(produtos, "produtos", DT1)
write_csv(corretores, "corretores", DT1)
write_csv(gen_produtos_cdc_insert(produtos), "produtos_cdc", DT1)

corretor_ids = corretores["corretor_id"].to_numpy()

# Clientes e apólices
clientes1 = gen_clientes(5000, id_start=1)
write_csv(clientes1, "clientes", DT1)
cliente_ids1 = clientes1["cliente_id"].unique().to_numpy()

apolices1 = gen_apolices(8000, 1, cliente_ids1, produtos, corretor_ids)
write_csv(apolices1, "apolices", DT1)

cob1, cob_next = gen_coberturas(apolices1, 1)
write_csv(cob1, "coberturas", DT1)

par1, par_next = gen_parcelas(apolices1, 1)
write_csv(par1, "parcelas", DT1)

sin1 = gen_sinistros(2500, 1, apolices1, DT1)
write_json(sin1, "sinistros", DT1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Execução — LOTE 2 (`dt=2026-05-31`) — carga incremental
# MAGIC
# MAGIC Demonstra o Auto Loader processando **apenas os arquivos novos**, e traz:
# MAGIC - novos clientes/apólices/coberturas/parcelas/sinistros;
# MAGIC - **schema evolution** em `sinistros` (novo campo `canal_aviso`);
# MAGIC - **2ª onda de CDC** em `produtos_cdc` (reajustes de preço → histórico SCD2).

# COMMAND ----------

DT2 = "2026-05-31"
print(f"=== LOTE 2 ({DT2}) ===")

clientes2 = gen_clientes(800, id_start=5001)
write_csv(clientes2, "clientes", DT2)
cliente_ids_all = np.concatenate([cliente_ids1, clientes2["cliente_id"].unique().to_numpy()])

apolices2 = gen_apolices(1200, 8001, cliente_ids_all, produtos, corretor_ids)
write_csv(apolices2, "apolices", DT2)

cob2, _ = gen_coberturas(apolices2, cob_next)
write_csv(cob2, "coberturas", DT2)

par2, _ = gen_parcelas(apolices2, par_next)
write_csv(par2, "parcelas", DT2)

sin2 = gen_sinistros(400, 2501, apolices2, DT2, schema_v2=True)
write_json(sin2, "sinistros", DT2)

# 2ª onda de CDC (reajuste de preços)
write_csv(gen_produtos_cdc_update(produtos), "produtos_cdc", DT2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Verificação — estrutura de arquivos e contagens

# COMMAND ----------

print("Estrutura da landing zone:\n")
for entidade in sorted(os.listdir(LANDING)):
    ent_path = os.path.join(LANDING, entidade)
    if not os.path.isdir(ent_path):
        continue
    print(f"📂 {entidade}")
    for dt_dir in sorted(os.listdir(ent_path)):
        files = os.listdir(os.path.join(ent_path, dt_dir))
        print(f"    └─ {dt_dir}  ({', '.join(files)})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gabarito de erros (para o instrutor)
# MAGIC
# MAGIC Confere a presença dos erros propositais — útil para validar contra o que o
# MAGIC DQX/Expectations vão detectar nos próximos módulos.

# COMMAND ----------

cli = pl.concat([clientes1, clientes2], how="diagonal")
apo = pl.concat([apolices1, apolices2], how="diagonal")
par = pl.concat([par1, par2], how="diagonal")

n_cli = cli.height
print("GABARITO — erros injetados (contagens aproximadas):\n")
print(f"  clientes (linhas, c/ duplicatas) ........ {n_cli}")
print(f"  #3 UF inválida (XX) ..................... {cli.filter(pl.col('uf') == 'XX').height}")
print(f"  #4 e-mail sem @ ......................... {cli.filter(~pl.col('email').str.contains('@')).height}")
print(f"  #5 CEP malformado ....................... {cli.filter(pl.col('cep') == '00ABC').height}")
print(f"  #6 nome nulo ............................ {cli.filter(pl.col('nome_razao_social').is_null()).height}")
print(f"  #7 cliente_id duplicado ................. {n_cli - cli['cliente_id'].n_unique()}")
print(f"  #8 prêmio <= 0 .......................... {apo.filter(pl.col('premio_total') <= 0).height}")
print(f"  #9 valor_segurado nulo/negativo ......... {apo.filter((pl.col('valor_segurado').is_null()) | (pl.col('valor_segurado') < 0)).height}")
print(f"  #10 emissão em 2099 ..................... {apo.filter(pl.col('data_emissao') == '2099-12-31').height}")
print(f"  #11 status fora do domínio (PENDENTE) ... {apo.filter(pl.col('status') == 'PENDENTE').height}")
print(f"  bônus ramo com espaço/case (' Auto ') ... {apo.filter(pl.col('ramo') == ' Auto ').height}")
print(f"  #14 parcela com valor negativo .......... {par.filter(pl.col('valor_parcela') < 0).height}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Pronto!
# MAGIC
# MAGIC A landing zone está populada com os dados de DB Seguros (2 lotes, com erros propositais).
# MAGIC
# MAGIC **Próximo passo:** Módulo 1 — `01-declarative-pipelines/` — onde construiremos a pipeline
# MAGIC Medallion que ingere esses arquivos (Auto Loader), aplica *expectations* + **quarentena**
# MAGIC na Silver e materializa dimensões (SCD2) e métricas na Gold.
