-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03_gold · da Silver para as respostas
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Parâmetros** | `catalogo` |
-- MAGIC | **Entra** | `<catalogo>.silver.emendas` (todos os anos) |
-- MAGIC | **Sai** | `<catalogo>.gold.execucao_por_funcao` · `<catalogo>.gold.execucao_por_tipo_emenda` |
-- MAGIC | **Chave** | `(ano, funcao)` · `(ano, tipo_emenda)` |
-- MAGIC | **Regra** | `CREATE OR REPLACE` (contrato com `COMMENT` em cada coluna) + `INSERT INTO ... BY NAME`: a Gold é recalculada inteira a cada execução |
-- MAGIC
-- MAGIC **Pergunta de negócio:** quanto do empenhado em emendas foi pago, por área (função) e ano?
-- MAGIC
-- MAGIC Por que recalcular inteira, se na Bronze e na Silver evitamos reprocessar? Porque a Gold é **pequena** (dezenas de
-- MAGIC linhas) e **derivada**: tudo o que ela tem pode ser refeito a partir da Silver. Não há histórico a perder.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Parâmetros e estrutura (DDL idempotente)
-- MAGIC `:catalogo` lê o widget, e `IDENTIFIER(...)` avisa que aquele texto é um **nome de objeto**, não um valor.
-- MAGIC Depois do `USE CATALOG`, basta escrever `silver.emendas` ou `gold.<tabela>`: o catálogo não fica fixo no código.

-- COMMAND ----------

CREATE WIDGET TEXT catalogo DEFAULT 'emendas_dev';

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS IDENTIFIER(:catalogo);

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalogo);

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Execução por área e ano
-- MAGIC Responde à pergunta de negócio: uma linha por **ano e função**.
-- MAGIC
-- MAGIC - **`pct_pago_total` é a resposta principal:** tudo o que já foi pago, no ano da emenda ou depois (restos a pagar).
-- MAGIC - **`pct_pago_no_ano` é o apoio:** mostra a rapidez. A diferença é grande: em 2024, 70% no ano contra 90% no total.
-- MAGIC - **Percentual sobre os totais**, e não média dos percentuais de cada emenda: senão uma emenda de R$ 10 mil
-- MAGIC   pesaria o mesmo que uma de R$ 10 milhões.
-- MAGIC - **Cuidado ao comparar anos:** 2024 teve mais tempo para pagar os restos do que 2025, e 2026 ainda está em
-- MAGIC   andamento (restos = 0). Entre anos, um `pct_pago_total` menor pode ser só falta de tempo.
-- MAGIC
-- MAGIC **Contrato com `COMMENT` em cada coluna:** o significado de cada número fica gravado no catálogo (aparece no
-- MAGIC `DESCRIBE`, no Catalog Explorer e no Power BI), e não só neste notebook. Como o Databricks não aceita lista de
-- MAGIC colunas junto com `AS SELECT`, a tabela é feita em dois passos:
-- MAGIC 1. `CREATE OR REPLACE TABLE` com tipo e `COMMENT` de cada coluna (a tabela nasce vazia, já com o contrato);
-- MAGIC 2. `INSERT INTO ... BY NAME SELECT`: preenche casando cada coluna **pelo nome** (`AS ...`), e não pela posição.
-- MAGIC
-- MAGIC Tipos: somas em `DECIMAL(28,2)`, que é o tipo que o Spark dá para a soma de `DECIMAL(18,2)` (mais 10 dígitos,
-- MAGIC para não estourar); percentuais em `DECIMAL(5,1)`; contagens em `BIGINT`.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.execucao_por_funcao (
    ano                      INT            NOT NULL COMMENT 'Ano da emenda. Parte da chave.',
    funcao                   STRING                  COMMENT 'Área de governo (função orçamentária): Saúde, Educação... Parte da chave.',
    registros                BIGINT                  COMMENT 'Quantidade de linhas da Silver (emenda x local) no grupo.',
    valor_empenhado          DECIMAL(28,2)           COMMENT 'R$ reservado (1ª etapa do gasto). Base dos percentuais.',
    valor_pago_no_ano        DECIMAL(28,2)           COMMENT 'R$ pago no próprio ano da emenda (valor_pago da Silver).',
    valor_resto_pago         DECIMAL(28,2)           COMMENT 'R$ de restos a pagar pagos nos anos seguintes.',
    valor_pago_total         DECIMAL(28,2)           COMMENT 'R$ pago no total: valor_pago_no_ano + valor_resto_pago.',
    pct_pago_no_ano          DECIMAL(5,1)            COMMENT '% pago no próprio ano: valor_pago_no_ano / valor_empenhado (mostra a rapidez).',
    pct_pago_total           DECIMAL(5,1)            COMMENT 'Resposta principal: % pago no total: valor_pago_total / valor_empenhado. Em 2026 (parcial) ainda não há restos.',
    pct_do_empenhado_no_ano  DECIMAL(5,1)            COMMENT '% do empenhado do ano que coube a esta área (as áreas de um ano somam 100).',
    registros_com_alerta     BIGINT                  COMMENT 'Linhas com alerta_execucao (regra 3: pago > liquidado ou liquidado > empenhado).'
)
COMMENT 'Execução das emendas por ano e área (função): quanto do empenhado foi pago. Uma linha por (ano, funcao). 2026 é parcial. Origem: silver.emendas';

-- COMMAND ----------

INSERT INTO gold.execucao_por_funcao BY NAME
SELECT ano,
       funcao,
       count(*)                                                                AS registros,
       sum(valor_empenhado)                                                    AS valor_empenhado,
       sum(valor_pago)                                                         AS valor_pago_no_ano,
       sum(valor_resto_pago)                                                   AS valor_resto_pago,
       sum(valor_pago + valor_resto_pago)                                      AS valor_pago_total,
       round(100 * try_divide(sum(valor_pago), sum(valor_empenhado)), 1)       AS pct_pago_no_ano,
       round(100 * try_divide(sum(valor_pago + valor_resto_pago), sum(valor_empenhado)), 1)
                                                                               AS pct_pago_total,
       round(100 * try_divide(sum(valor_empenhado), sum(sum(valor_empenhado)) OVER (PARTITION BY ano)), 1)
                                                                               AS pct_do_empenhado_no_ano,
       count_if(alerta_execucao)                                               AS registros_com_alerta
FROM silver.emendas
GROUP BY ALL;

-- COMMAND ----------

SELECT * FROM gold.execucao_por_funcao ORDER BY ano, valor_empenhado DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Execução por tipo de emenda e ano
-- MAGIC Mesmos números, outro corte: uma linha por **ano e tipo** (individual, bancada, comissão).
-- MAGIC Mostra se a **forma** da emenda influencia o pagamento. A transferência especial vai direto para o estado ou
-- MAGIC município, sem convênio, e quase tudo é pago no próprio ano.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.execucao_por_tipo_emenda (
    ano                      INT            NOT NULL COMMENT 'Ano da emenda. Parte da chave.',
    tipo_emenda              STRING                  COMMENT 'Individual (finalidade definida ou transferência especial), bancada ou comissão. Parte da chave.',
    registros                BIGINT                  COMMENT 'Quantidade de linhas da Silver (emenda x local) no grupo.',
    valor_empenhado          DECIMAL(28,2)           COMMENT 'R$ reservado (1ª etapa do gasto). Base dos percentuais.',
    valor_pago_no_ano        DECIMAL(28,2)           COMMENT 'R$ pago no próprio ano da emenda (valor_pago da Silver).',
    valor_resto_pago         DECIMAL(28,2)           COMMENT 'R$ de restos a pagar pagos nos anos seguintes.',
    valor_pago_total         DECIMAL(28,2)           COMMENT 'R$ pago no total: valor_pago_no_ano + valor_resto_pago.',
    pct_pago_no_ano          DECIMAL(5,1)            COMMENT '% pago no próprio ano: valor_pago_no_ano / valor_empenhado (mostra a rapidez).',
    pct_pago_total           DECIMAL(5,1)            COMMENT '% pago no total: valor_pago_total / valor_empenhado. Em 2026 (parcial) ainda não há restos.',
    pct_do_empenhado_no_ano  DECIMAL(5,1)            COMMENT '% do empenhado do ano que coube a este tipo (os tipos de um ano somam 100).',
    registros_com_alerta     BIGINT                  COMMENT 'Linhas com alerta_execucao (regra 3: pago > liquidado ou liquidado > empenhado).'
)
COMMENT 'Execução das emendas por ano e tipo de emenda: se a forma da emenda influencia o pagamento. Uma linha por (ano, tipo_emenda). 2026 é parcial. Origem: silver.emendas';

-- COMMAND ----------

INSERT INTO gold.execucao_por_tipo_emenda BY NAME
SELECT ano,
       tipo_emenda,
       count(*)                                                                AS registros,
       sum(valor_empenhado)                                                    AS valor_empenhado,
       sum(valor_pago)                                                         AS valor_pago_no_ano,
       sum(valor_resto_pago)                                                   AS valor_resto_pago,
       sum(valor_pago + valor_resto_pago)                                      AS valor_pago_total,
       round(100 * try_divide(sum(valor_pago), sum(valor_empenhado)), 1)       AS pct_pago_no_ano,
       round(100 * try_divide(sum(valor_pago + valor_resto_pago), sum(valor_empenhado)), 1)
                                                                               AS pct_pago_total,
       round(100 * try_divide(sum(valor_empenhado), sum(sum(valor_empenhado)) OVER (PARTITION BY ano)), 1)
                                                                               AS pct_do_empenhado_no_ano,
       count_if(alerta_execucao)                                               AS registros_com_alerta
FROM silver.emendas
GROUP BY ALL;

-- COMMAND ----------

SELECT * FROM gold.execucao_por_tipo_emenda ORDER BY ano, valor_empenhado DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Conferências: Gold × Silver
-- MAGIC As duas tabelas são cortes diferentes do **mesmo dinheiro**: para cada ano, a soma de cada uma tem que ser igual à
-- MAGIC da Silver. A primeira célula mostra a comparação; a segunda **falha a task** se algum ano não bater.
-- MAGIC `<=>` é um "igual" que também funciona com nulo: um ano faltando na Gold aparece como `false`, e não some.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW conferencia AS
WITH na_silver AS (
  SELECT ano, count(*) AS registros, sum(valor_empenhado) AS empenhado, sum(valor_pago + valor_resto_pago) AS pago_total
  FROM silver.emendas
  GROUP BY ano
),
por_funcao AS (
  SELECT ano, sum(registros) AS registros, sum(valor_empenhado) AS empenhado, sum(valor_pago_total) AS pago_total
  FROM gold.execucao_por_funcao
  GROUP BY ano
),
por_tipo AS (
  SELECT ano, sum(registros) AS registros, sum(valor_empenhado) AS empenhado, sum(valor_pago_total) AS pago_total
  FROM gold.execucao_por_tipo_emenda
  GROUP BY ano
)
SELECT s.ano,
       s.registros,
       s.empenhado,
       s.pago_total,
       (f.registros <=> s.registros AND f.empenhado <=> s.empenhado AND f.pago_total <=> s.pago_total) AS funcao_bate,
       (t.registros <=> s.registros AND t.empenhado <=> s.empenhado AND t.pago_total <=> s.pago_total) AS tipo_bate
FROM na_silver AS s
LEFT JOIN por_funcao AS f ON f.ano = s.ano
LEFT JOIN por_tipo   AS t ON t.ano = s.ano;

-- COMMAND ----------

SELECT * FROM conferencia ORDER BY ano;

-- COMMAND ----------

SELECT assert_true(count(*) > 0,                  'Gold: a Silver está vazia')                              AS silver_tem_dado,
       assert_true(count_if(NOT funcao_bate) = 0, 'Gold: execucao_por_funcao não bate com a Silver')        AS confere_funcao,
       assert_true(count_if(NOT tipo_bate) = 0,   'Gold: execucao_por_tipo_emenda não bate com a Silver')   AS confere_tipo
FROM conferencia;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Contrato gravado no catálogo: a coluna `comment` deve vir preenchida em todas as linhas.

-- COMMAND ----------

DESCRIBE TABLE gold.execucao_por_funcao;

-- COMMAND ----------

DESCRIBE TABLE gold.execucao_por_tipo_emenda;

-- COMMAND ----------

DESCRIBE HISTORY gold.execucao_por_funcao;
