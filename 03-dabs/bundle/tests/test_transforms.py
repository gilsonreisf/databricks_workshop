# ============================================================================
# Testes unitários das transformações (pytest) — gate da "esteira manual"
# ============================================================================
# Testa a função pura `normalizar_apolices` SEM tocar o workspace, usando uma
# SparkSession local. Execute com:  pytest tests/ -v
#
# Requisitos locais: pip install pyspark pytest  (ou use databricks-connect).
# A pasta src/pipeline é adicionada ao sys.path via pytest.ini (pythonpath).
# ============================================================================
import pytest
from pyspark.sql import SparkSession
from transforms import normalizar_apolices


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_transforms")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def _df_apolice(spark, ramo, forma, premio):
    cols = ["ramo", "forma_pagamento", "data_emissao", "data_inicio_vigencia",
            "data_fim_vigencia", "valor_segurado", "premio_total", "qtd_parcelas"]
    return spark.createDataFrame(
        [(ramo, forma, "2025-01-01", "2025-01-01", "2026-01-01", "150000.00", premio, "6")],
        cols,
    )


def test_normaliza_ramo_com_espaco_e_caixa(spark):
    """' Auto ' deve virar 'AUTO' (trim + upper)."""
    out = normalizar_apolices(_df_apolice(spark, " Auto ", "pix", "1200.00")).collect()[0]
    assert out["ramo"] == "AUTO"
    assert out["forma_pagamento"] == "PIX"


def test_tipagem_de_datas_e_valores(spark):
    """Datas viram DATE e valores viram DOUBLE/INT."""
    out = normalizar_apolices(_df_apolice(spark, "VIDA", "BOLETO", "999.90"))
    schema = dict(out.dtypes)
    assert schema["data_emissao"] == "date"
    assert schema["premio_total"] == "double"
    assert schema["qtd_parcelas"] == "int"


def test_nao_altera_quantidade_de_linhas(spark):
    """A normalização não deve adicionar/remover linhas."""
    df = _df_apolice(spark, "RURAL", "PIX", "500.00")
    assert normalizar_apolices(df).count() == df.count()
