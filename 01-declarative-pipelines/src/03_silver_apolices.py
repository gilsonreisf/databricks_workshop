# ============================================================================
# 🥈 SILVER — apolices: EXPECTATIONS (Python API) + NORMALIZAÇÃO  (Streaming)
# ============================================================================
# Este arquivo demonstra a API Python das Declarative Pipelines, contrastando
# com o estilo SQL usado nos demais arquivos.
#
# Técnicas demonstradas:
#   • Streaming Table (spark.readStream) — processamento incremental
#   • Expectations Python com POLÍTICAS diferentes:
#       - @dp.expect_or_drop  → DESCARTA registros inválidos (prêmio <= 0)
#       - @dp.expect          → WARN (mantém, mas registra métrica no event log)
#   • Normalização de dados sujos: trim + upper em `ramo`/`forma_pagamento`
#     (corrige o erro proposital " Auto " → "AUTO")
#   • Parametrização via spark.conf.get(...) — lido da configuration da pipeline
#
# 💡 Contraste pedagógico: aqui usamos a política DROP (descarta e perde o
#    registro). No arquivo de clientes usamos QUARENTENA (separa e preserva).
#    Ambas as abordagens são válidas — a escolha depende do requisito de negócio.
# ============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Parâmetros vindos da configuration da pipeline (parametrizável por ambiente)
catalog = spark.conf.get("catalog")
bronze = spark.conf.get("bronze_schema")
silver = spark.conf.get("silver_schema")

STATUS_VALIDOS = "('ATIVA','CANCELADA','SUSPENSA','VENCIDA','EM_ANALISE')"


@dp.table(
    name=f"{catalog}.{silver}.apolices",
    comment="Silver: apólices limpas e normalizadas (prêmio inválido descartado)",
)
@dp.expect_or_drop("premio_positivo", "premio_total > 0")           # DROP: descarta prêmio <= 0
@dp.expect("status_no_dominio", f"status IN {STATUS_VALIDOS}")       # WARN: status fora do domínio
@dp.expect("emissao_nao_futura", "data_emissao <= current_date()")  # WARN: data de emissão impossível
@dp.expect("vigencia_coerente", "data_fim_vigencia >= data_inicio_vigencia")  # WARN
def silver_apolices():
    return (
        spark.readStream.table(f"{catalog}.{bronze}.apolices")
        # normalização de campos sujos (corrige espaços/caixa)
        .withColumn("ramo", F.upper(F.trim(F.col("ramo"))))
        .withColumn("forma_pagamento", F.upper(F.trim(F.col("forma_pagamento"))))
        # tipagem explícita
        .withColumn("data_emissao", F.to_date("data_emissao"))
        .withColumn("data_inicio_vigencia", F.to_date("data_inicio_vigencia"))
        .withColumn("data_fim_vigencia", F.to_date("data_fim_vigencia"))
        .withColumn("valor_segurado", F.col("valor_segurado").cast("double"))
        .withColumn("premio_total", F.col("premio_total").cast("double"))
        .withColumn("qtd_parcelas", F.col("qtd_parcelas").cast("int"))
    )
