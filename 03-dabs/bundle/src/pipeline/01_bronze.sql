-- ============================================================================
-- 🥉 CAMADA BRONZE — Ingestão crua via Auto Loader (cloudFiles)
-- ============================================================================
-- Lê os arquivos da landing zone como STREAMING TABLES. O Auto Loader processa
-- apenas arquivos NOVOS a cada execução (ingestão incremental) e gerencia
-- automaticamente schema location / checkpoints dentro da pipeline.
--
-- Técnicas demonstradas:
--   • read_files com STREAM (Auto Loader declarativo)
--   • schemaEvolutionMode = addNewColumns  (evolução de schema — ver sinistros)
--   • rescuedDataColumn = _rescued_data    (captura de dados malformados)
--   • metadados de ingestão (_arquivo_origem, _ingerido_em)
--
-- Parametrização: ${landing_path}, ${catalog}, ${bronze_schema} vêm da
-- configuration da pipeline (parametrizável por ambiente no Módulo 3 - DABs).
-- ============================================================================

-- ---------------------------------------------------------------------------
-- clientes (CSV) — fonte com erros de CPF/CNPJ/UF/email/CEP/nulos/duplicatas
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.clientes
COMMENT 'Bronze: clientes (PF/PJ) crus da landing, via Auto Loader'
AS
SELECT
  *,
  _metadata.file_path              AS _arquivo_origem,
  current_timestamp()              AS _ingerido_em
FROM STREAM read_files(
  '${landing_path}/clientes',
  format              => 'csv',
  header              => true,
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);

-- ---------------------------------------------------------------------------
-- apolices (CSV) — fonte com prêmios negativos, datas impossíveis, status inválido
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.apolices
COMMENT 'Bronze: apólices cruas da landing, via Auto Loader'
AS
SELECT
  *,
  _metadata.file_path              AS _arquivo_origem,
  current_timestamp()              AS _ingerido_em
FROM STREAM read_files(
  '${landing_path}/apolices',
  format              => 'csv',
  header              => true,
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);

-- ---------------------------------------------------------------------------
-- sinistros (JSON aninhado) — fonte com FK órfãs e schema evolution (canal_aviso no lote 2)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.sinistros
COMMENT 'Bronze: sinistros crus (JSON aninhado) da landing, via Auto Loader'
AS
SELECT
  *,
  _metadata.file_path              AS _arquivo_origem,
  current_timestamp()              AS _ingerido_em
FROM STREAM read_files(
  '${landing_path}/sinistros',
  format              => 'json',
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);

-- ---------------------------------------------------------------------------
-- produtos_cdc (CSV) — feed de mudanças (INSERT/UPDATE/DELETE) p/ SCD2 na Gold
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.produtos_cdc
COMMENT 'Bronze: feed CDC de produtos (operation + sequenceNum) p/ dimensão SCD Type 2'
AS
SELECT
  *,
  _metadata.file_path              AS _arquivo_origem,
  current_timestamp()              AS _ingerido_em
FROM STREAM read_files(
  '${landing_path}/produtos_cdc',
  format              => 'csv',
  header              => true,
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);
