# ============================================================================
# transforms.py — Lógica de transformação PURA (testável com pytest)
# ============================================================================
# Funções puras (DataFrame -> DataFrame), sem efeitos colaterais e sem depender
# do contexto de pipeline. Isso permite TESTÁ-LAS com pytest (ver tests/), e ao
# mesmo tempo reutilizá-las dentro da pipeline (03_silver_apolices.py as importa).
# É o padrão recomendado para tornar transformações Spark testáveis.
# ============================================================================
from pyspark.sql import DataFrame, functions as F

STATUS_APOLICE_VALIDOS = ["ATIVA", "CANCELADA", "SUSPENSA", "VENCIDA", "EM_ANALISE"]


def normalizar_apolices(df: DataFrame) -> DataFrame:
    """Normaliza e tipa as colunas de apólices.

    - `ramo` e `forma_pagamento`: trim + upper (corrige sujeira tipo ' Auto ').
    - datas: cast para DATE.
    - valores: cast para DOUBLE; qtd_parcelas para INT.
    """
    return (
        df
        .withColumn("ramo", F.upper(F.trim(F.col("ramo"))))
        .withColumn("forma_pagamento", F.upper(F.trim(F.col("forma_pagamento"))))
        .withColumn("data_emissao", F.to_date("data_emissao"))
        .withColumn("data_inicio_vigencia", F.to_date("data_inicio_vigencia"))
        .withColumn("data_fim_vigencia", F.to_date("data_fim_vigencia"))
        .withColumn("valor_segurado", F.col("valor_segurado").cast("double"))
        .withColumn("premio_total", F.col("premio_total").cast("double"))
        .withColumn("qtd_parcelas", F.col("qtd_parcelas").cast("int"))
    )
