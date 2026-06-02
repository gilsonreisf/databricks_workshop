# Workshop Avançado de Engenharia de Dados no Databricks
### Engenharia de Dados com Qualidade e Governança: Da Pipeline ao Produto

> **Empresa-cenário:** **DB Seguros** — seguradora brasileira fictícia, multi-ramo
> (rural, residencial, empresarial, auto e vida).
> **Público-alvo:** engenheiros de dados (perfil técnico).
> **Duração:** meio período (~4 horas).
> **Pré-requisito:** workshop anterior de fundamentos (Medallion + Declarative Pipelines básico).

---

## 🎯 Objetivo

Elevar a maturidade das pipelines de dados: não apenas **construir**, mas **garantir
qualidade, testar, versionar e fazer deploy de forma controlada** — o salto de
"pipeline que roda" para "pipeline como produto de dados confiável em produção".

```
Workshop Anterior          Este Workshop
─────────────────          ──────────────────
DLT Básico           →     Declarative Pipelines Avançado (CDC, expectations, quarentena, params)
Deploy manual        →     DABs (multi-ambiente, testes pré-deploy, quality gate)
Sem validação extra  →     DQX (qualidade profunda como código, perfis, alertas)
Sem governança       →     System Tables + Unity Catalog Lineage + Data Contracts
```

---

## 📅 Agenda (4 horas)

| Horário | Bloco | Notebook |
|---|---|---|
| 00:00–00:15 | **Abertura e contexto** — recap da arquitetura, o desafio de ir para produção | `README.md` |
| 00:15–00:25 | **Setup do ambiente** — provisionar catálogo, schemas, volumes | `00-setup/00_setup_ambiente` |
| — | **Geração dos dados** (executado no setup, explicado em sala) | `00-setup/01_gerar_dados_sinteticos` |
| 00:25–01:15 | **Módulo 1 — Declarative Pipelines: Padrões Avançados** | `01-declarative-pipelines/` |
| 01:15–01:55 | **Módulo 2 — DQX: Qualidade de Dados como Código** | `02-dqx/` |
| 01:55–02:10 | *Intervalo* | |
| 02:10–03:20 | **Módulo 3 — Databricks Asset Bundles (DABs): CI/CD para Pipelines** | `03-dabs/` |
| 03:20–03:50 | **Módulo 4 — Observabilidade e Governança em Produção** | `04-observabilidade/` |
| 03:50–04:00 | **Fechamento e Q&A** — mapa de maturidade, próximos passos | — |

> A divisão de tempo é um guia; cada módulo tem teoria (markdown) seguida de hands-on.

---

## 🗂️ Estrutura dos assets

```
workshop-db-seguros/
├── README.md                              ← este guia
│
├── 00-setup/
│   ├── 00_setup_ambiente.py               ← cria catálogo, schemas e volumes (PARAMETRIZADO)
│   └── 01_gerar_dados_sinteticos.py       ← gera 8 entidades de seguros + erros propositais
│
├── 01-declarative-pipelines/              ← Módulo 1
│   ├── 00_TEORIA_declarative_pipelines.py
│   ├── 01_HANDS_ON_pipeline.py            ← passo a passo para criar e rodar a pipeline
│   └── src/                               ← arquivos-fonte da pipeline (.sql / .py)
│       ├── 01_bronze.sql                  ← Auto Loader (clientes, apolices, sinistros, produtos_cdc)
│       ├── 02_silver_clientes.sql         ← quarentena + expectations + dedup
│       ├── 03_silver_apolices.py          ← Python: expect_or_drop + normalização
│       ├── 04_silver_sinistros.sql        ← integridade referencial (FK) + quarentena
│       └── 05_gold.sql                    ← AUTO CDC (SCD2) + Materialized Views
│
├── 02-dqx/                                ← Módulo 2
│   ├── 00_TEORIA_dqx.py
│   └── 01_HANDS_ON_dqx.py
│
├── 03-dabs/                               ← Módulo 3
│   ├── 00_TEORIA_dabs.py
│   ├── 01_INSTRUCOES_DABS.py              ← comandos CLI + esteira de testes manual
│   ├── bundle/                            ← projeto DABs completo, pronto para `databricks bundle`
│   │   ├── databricks.yml
│   │   ├── resources/
│   │   └── src/
│   └── tests/                             ← pytest das transformações puras
│
└── 04-observabilidade/                    ← Módulo 4
    ├── 00_TEORIA_governanca.py
    └── 01_HANDS_ON_system_tables_lineage.py
```

---

## 🏛️ Arquitetura de referência (Medallion)

```
                  Volume UC (landing)              Lakeflow Declarative Pipeline
   Arquivos  ─────────────────────────►  BRONZE  ──────────►  SILVER  ──────────►  GOLD
  CSV/JSON      (dados crus de seguros)   (Auto       (limpeza +        (dimensões SCD2 via
  por dt=                                  Loader,     expectations +     AUTO CDC + métricas
                                           rescued     QUARENTENA)        em Materialized Views)
                                           data)
                                                          │
                                                          ▼
                                              DQX (qualidade como código)
                                              + quarentena + dashboard + alerta
```

- **Bronze:** ingestão crua via Auto Loader (`cloudFiles`), com `_rescued_data` e metadados de arquivo.
- **Silver:** tipagem, limpeza e validação com *expectations* + **quarentena** (registros inválidos isolados, não descartados).
- **Gold:** dimensões com histórico (**AUTO CDC / SCD Type 2**) e métricas de negócio em *Materialized Views*.
- **DQX:** validação profunda como código aplicada às camadas Silver/Gold, com relatório e alertas.
- **DABs:** empacota e versiona tudo, com deploy parametrizado por ambiente (`dev`/`prod`) e *quality gate*.

---

## ✅ Pré-requisitos do workspace

| Requisito | Detalhe |
|---|---|
| **Unity Catalog** | Habilitado (obrigatório para Declarative Pipelines serverless). |
| **Serverless compute** | Habilitado para Pipelines e Notebooks/Jobs. |
| **Permissão** | `CREATE CATALOG` no metastore (ou usar um catálogo existente — ver parametrização). |
| **SQL Warehouse** | Um warehouse serverless para consultas e dashboards. |
| **Databricks CLI** | `>= 0.240` para o Módulo 3 (DABs). |
| **Bibliotecas** | `databricks-labs-dqx==0.13.0` (instalada via `%pip` nos notebooks que a usam). |

---

## 🚀 Como começar

1. **Importe a pasta `workshop-db-seguros/`** para o seu workspace (Workspace → Import, ou via Git folder / `databricks workspace import-dir`).
2. Abra **`00-setup/00_setup_ambiente`** e ajuste os *widgets* no topo (nome do catálogo etc.). Execute todas as células.
3. Execute **`00-setup/01_gerar_dados_sinteticos`** para popular o Volume de *landing* com os dados de DB Seguros.
4. Siga os módulos **na ordem** (`01` → `04`). Cada um abre com teoria e segue com hands-on documentado passo a passo.

---

## ⚙️ Convenção de parametrização

Todos os notebooks leem os mesmos parâmetros via **widgets** (`dbutils.widgets`), com
valores-padrão sensatos. Isso torna o material **reutilizável em qualquer workspace** —
basta trocar o nome do catálogo.

| Widget | Padrão | Uso |
|---|---|---|
| `catalog` | `db_seguros_workshop` | Catálogo Unity Catalog de destino. |
| `bronze_schema` | `bronze` | Schema da camada bronze + volumes. |
| `silver_schema` | `silver` | Schema da camada silver. |
| `gold_schema` | `gold` | Schema da camada gold. |
| `ops_schema` | `ops` | Artefatos de qualidade/governança (quarentena DQX, regras, resultados). |

---

## 🧭 Mapa de maturidade (fechamento)

| Dimensão | Antes | Depois deste workshop |
|---|---|---|
| Qualidade | Ad-hoc, manual | Expectations + DQX como código, com quarentena e alertas |
| Deploy | Manual, clica-clica | DABs versionado, parametrizado por ambiente |
| Testes | Inexistentes | pytest + validação de bundle + quality gate pré-promoção |
| Governança | Limitada | System Tables + Lineage + tags/owners + intro a Data Contracts |

---

*Material de workshop — empresa e dados são fictícios e gerados sinteticamente para fins didáticos.*
