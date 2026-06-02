-- ============================================================================
-- 🥈 SILVER — clientes: LIMPEZA + EXPECTATIONS + QUARENTENA + DEDUP
-- ============================================================================
-- Demonstra o PADRÃO DE QUARENTENA: em vez de descartar registros inválidos,
-- nós os separamos em uma tabela própria, preservando-os para análise/correção.
--
-- Técnicas demonstradas:
--   • Materialized View (leitura batch da Streaming Table bronze)
--   • Limpeza/tipagem: trim, parse de data BR (dd/MM/yyyy), cast de tipos
--   • Deduplicação por chave de negócio (QUALIFY row_number)
--   • EXPECTATIONS (CONSTRAINT ... EXPECT) → geram MÉTRICAS no event log (warn)
--   • QUARENTENA → separação física: silver.clientes (válidos) x silver.clientes_quarentena
--
-- 💡 Observação didática: a validação aqui é ESTRUTURAL (nulos, domínio, formato).
--    A validação PROFUNDA de CPF/CNPJ (dígito verificador) é feita no Módulo 2 (DQX),
--    reforçando "Expectations = inline/estrutural; DQX = profundo/perfilado".
-- ============================================================================

-- View intermediária: limpa, tipa, deduplica e marca validade (não materializa)
CREATE OR REFRESH TEMPORARY MATERIALIZED VIEW v_clientes_prep AS
SELECT
  cliente_id,
  tipo_pessoa,
  trim(nome_razao_social)                              AS nome_razao_social,
  cpf,
  cnpj,
  to_date(data_nascimento, 'dd/MM/yyyy')               AS data_nascimento,  -- formato BR → DATE
  lower(trim(email))                                   AS email,
  telefone,
  cep,
  municipio,
  upper(trim(uf))                                      AS uf,
  try_cast(renda_faturamento AS DOUBLE)                AS renda_faturamento,
  try_cast(data_cadastro AS TIMESTAMP)                 AS data_cadastro,
  _arquivo_origem,
  _ingerido_em,
  -- regra de validade ESTRUTURAL composta
  (
    nome_razao_social IS NOT NULL
    AND upper(trim(uf)) IN ('AC','AL','AP','AM','BA','CE','DF','ES','GO','MA','MT','MS',
                            'MG','PA','PB','PR','PE','PI','RJ','RN','RS','RO','RR','SC',
                            'SP','SE','TO')
    AND email RLIKE '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'
    AND cep  RLIKE '^[0-9]{5}-?[0-9]{3}$'
  )                                                    AS _valido,
  -- deduplicação: mantém o cadastro mais recente por cliente_id
  row_number() OVER (PARTITION BY cliente_id ORDER BY data_cadastro DESC) AS _rn
FROM ${catalog}.${bronze_schema}.clientes;

-- Tabela de VÁLIDOS (com expectations p/ métricas de qualidade no event log)
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${silver_schema}.clientes
(
  CONSTRAINT nome_preenchido   EXPECT (nome_razao_social IS NOT NULL),
  CONSTRAINT uf_valida         EXPECT (uf <> 'XX'),
  CONSTRAINT email_valido      EXPECT (email LIKE '%@%')
)
COMMENT 'Silver: clientes válidos, limpos e deduplicados'
AS
SELECT * EXCEPT (_valido, _rn)
FROM v_clientes_prep
WHERE _valido = true AND _rn = 1;

-- Tabela de QUARENTENA (registros que falharam na validação estrutural)
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${silver_schema}.clientes_quarentena
COMMENT 'Silver: clientes em QUARENTENA — falharam na validação estrutural'
AS
SELECT * EXCEPT (_valido, _rn)
FROM v_clientes_prep
WHERE _valido = false AND _rn = 1;
