-- ============================================================================
-- 🥇 GOLD — Dimensão SCD Type 2 (AUTO CDC) + Métricas (Materialized Views)
-- ============================================================================
-- Demonstra os dois padrões mais avançados da camada de consumo:
--   1) AUTO CDC + SCD TYPE 2  → histórico de mudanças (ex.: reajustes de preço)
--   2) Materialized Views     → métricas de negócio pré-computadas para BI
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1) dim_produto — SCD Type 2 a partir do feed CDC (produtos_cdc)
-- ---------------------------------------------------------------------------
-- O AUTO CDC aplica as operações (INSERT/UPDATE/DELETE) na ordem de sequenceNum
-- e, com STORED AS SCD TYPE 2, mantém o HISTÓRICO: cada versão de um produto
-- ganha colunas __START_AT / __END_AT. Registros atuais têm __END_AT = NULL.
--
-- Caso de negócio: rastrear o histórico de PREÇO (premio_base) de cada produto.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ${catalog}.${gold_schema}.dim_produto
COMMENT 'Gold: dimensão de produto com histórico (SCD Type 2) via AUTO CDC';

CREATE FLOW dim_produto_cdc AS AUTO CDC INTO ${catalog}.${gold_schema}.dim_produto
FROM STREAM(${catalog}.${bronze_schema}.produtos_cdc)
KEYS (produto_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY sequenceNum
COLUMNS * EXCEPT (operation, sequenceNum, _arquivo_origem, _ingerido_em, _rescued_data)
STORED AS SCD TYPE 2;

-- ---------------------------------------------------------------------------
-- 2) metricas_por_ramo — Materialized View de métricas de negócio
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.metricas_por_ramo
COMMENT 'Gold: métricas de apólices por ramo e status (a partir da Silver válida)'
AS
SELECT
  ramo,
  status,
  count(*)                              AS qtd_apolices,
  round(sum(premio_total), 2)           AS premio_total,
  round(avg(valor_segurado), 2)         AS valor_segurado_medio
FROM ${catalog}.${silver_schema}.apolices
GROUP BY ramo, status;

-- ---------------------------------------------------------------------------
-- 3) sinistros_por_uf — Materialized View usando a coluna ANINHADA do JSON
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.sinistros_por_uf
COMMENT 'Gold: contagem e valor de sinistros válidos por UF de ocorrência'
AS
SELECT
  local_ocorrencia.uf                   AS uf_ocorrencia,
  count(*)                              AS qtd_sinistros,
  round(sum(valor_estimado), 2)         AS valor_estimado_total
FROM ${catalog}.${silver_schema}.sinistros
GROUP BY local_ocorrencia.uf
ORDER BY qtd_sinistros DESC;
