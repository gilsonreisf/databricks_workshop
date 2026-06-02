# ============================================================================
# 🥈 SILVER — apolices (versão DABs: importa transformação pura testável)
# ============================================================================
# Diferença vs Módulo 1: a lógica de normalização foi extraída para `transforms.py`
# (função pura), que é importada aqui E testada por pytest (tests/test_transforms.py).
# O `root_path` da pipeline (definido no bundle) coloca esta pasta no sys.path,
# permitindo o `import transforms`.
# ============================================================================
from pyspark import pipelines as dp

from transforms import normalizar_apolices, STATUS_APOLICE_VALIDOS

catalog = spark.conf.get("catalog")
bronze = spark.conf.get("bronze_schema")
silver = spark.conf.get("silver_schema")

_status_sql = "(" + ",".join(f"'{s}'" for s in STATUS_APOLICE_VALIDOS) + ")"


@dp.table(
    name=f"{catalog}.{silver}.apolices",
    comment="Silver: apólices limpas e normalizadas (prêmio inválido descartado)",
)
@dp.expect_or_drop("premio_positivo", "premio_total > 0")
@dp.expect("status_no_dominio", f"status IN {_status_sql}")
@dp.expect("emissao_nao_futura", "data_emissao <= current_date()")
@dp.expect("vigencia_coerente", "data_fim_vigencia >= data_inicio_vigencia")
def silver_apolices():
    df = spark.readStream.table(f"{catalog}.{bronze}.apolices")
    return normalizar_apolices(df)   # ← lógica pura reutilizada (e testada)
