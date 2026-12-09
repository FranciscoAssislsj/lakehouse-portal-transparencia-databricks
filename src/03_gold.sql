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
-- MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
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

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.execucao_por_funcao
COMMENT 'Execução das emendas por ano e área (função). pct_pago_total = (pago no ano + restos a pagar pagos depois) / empenhado; pct_pago_no_ano = só o pago no próprio ano. 2026 é parcial. Origem: silver.emendas'
AS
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

CREATE OR REPLACE TABLE gold.execucao_por_tipo_emenda
COMMENT 'Execução das emendas por ano e tipo de emenda. pct_pago_total = (pago no ano + restos a pagar pagos depois) / empenhado; pct_pago_no_ano = só o pago no próprio ano. 2026 é parcial. Origem: silver.emendas'
AS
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

DESCRIBE HISTORY gold.execucao_por_funcao;
