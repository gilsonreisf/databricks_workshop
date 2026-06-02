-- ============================================================================
-- 🥈 SILVER — sinistros: INTEGRIDADE REFERENCIAL + REGRA TEMPORAL + QUARENTENA
-- ============================================================================
-- Demonstra validações que dependem de OUTRA tabela (FK) e de REGRAS DE NEGÓCIO
-- temporais — algo que vai além de checagens de coluna isoladas.
--
-- Técnicas demonstradas:
--   • Integridade referencial: sinistro deve apontar para uma apólice existente
--     (LEFT JOIN + flag) — captura as FK órfãs propositais
--   • Regra temporal de negócio: data_aviso >= data_ocorrencia
--   • Quarentena (válidos x quarentena)
--   • Preservação de coluna ANINHADA do JSON (local_ocorrencia struct)
-- ============================================================================

CREATE OR REFRESH TEMPORARY MATERIALIZED VIEW v_sinistros_prep AS
SELECT
  s.sinistro_id,
  s.apolice_id,
  s.tipo_cobertura,
  to_date(s.data_ocorrencia)              AS data_ocorrencia,
  to_date(s.data_aviso)                   AS data_aviso,
  s.status,
  try_cast(s.valor_estimado AS DOUBLE)    AS valor_estimado,
  try_cast(s.valor_indenizado AS DOUBLE)  AS valor_indenizado,
  s.descricao,
  s.local_ocorrencia,                     -- struct aninhado vindo do JSON
  s.canal_aviso,                          -- coluna que só existe no lote 2 (schema evolution)
  s._arquivo_origem,
  s._ingerido_em,
  -- integridade referencial: a apólice existe?
  (a.apolice_id IS NOT NULL)              AS _apolice_existe,
  -- regra temporal: aviso não pode ser anterior à ocorrência
  (to_date(s.data_aviso) >= to_date(s.data_ocorrencia)) AS _temporal_ok
FROM ${catalog}.${bronze_schema}.sinistros s
LEFT JOIN ${catalog}.${bronze_schema}.apolices a
  ON s.apolice_id = a.apolice_id;

-- VÁLIDOS
-- 💡 Aqui a separação é feita por QUARENTENA (filtro), e não por EXPECTATIONS:
--    as checagens dependem de um flag derivado do JOIN (_apolice_existe), que não
--    é uma coluna de saída. Esse é justamente o caso em que o padrão de quarentena
--    é mais adequado do que CONSTRAINT ... EXPECT (que valida coluna a coluna).
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${silver_schema}.sinistros
COMMENT 'Silver: sinistros válidos (FK íntegra + regra temporal)'
AS
SELECT * EXCEPT (_apolice_existe, _temporal_ok)
FROM v_sinistros_prep
WHERE _apolice_existe = true AND _temporal_ok = true;

-- QUARENTENA (FK órfã OU violação temporal)
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${silver_schema}.sinistros_quarentena
COMMENT 'Silver: sinistros em QUARENTENA — FK órfã ou data de aviso anterior à ocorrência'
AS
SELECT
  * EXCEPT (_apolice_existe, _temporal_ok),
  CASE WHEN NOT _apolice_existe THEN 'FK_ORFA'
       WHEN NOT _temporal_ok    THEN 'TEMPORAL_INVALIDO'
  END AS _motivo_quarentena
FROM v_sinistros_prep
WHERE NOT (_apolice_existe AND _temporal_ok);
