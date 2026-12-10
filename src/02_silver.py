# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver · emendas da Bronze para a Silver (contrato + qualidade + MERGE)
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` · `ano` |
# MAGIC | **Entra** | `<catalogo>.bronze.emendas_raw`, só a **última foto** do ano (`extracao` mais recente) |
# MAGIC | **Sai** | `<catalogo>.silver.emendas` |
# MAGIC | **Chave** | `(codigo_emenda, localidade_gasto)`: grão = **uma emenda em um local de gasto** |
# MAGIC | **Regra** | SCD Tipo 1: a Silver do ano fica igual à última foto (atualiza, insere e apaga o que sumiu) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "emendas_dev")
dbutils.widgets.text("ano", "2024")

CATALOGO = dbutils.widgets.get("catalogo")
ANO      = int(dbutils.widgets.get("ano"))

BRONZE = f"{CATALOGO}.bronze.emendas_raw"
SILVER = f"{CATALOGO}.silver.emendas"
CHAVE  = ["codigo_emenda", "localidade_gasto"]

LIMITE_SUMICO = 5.0   # regra 4: % máximo de linhas do ano que um MERGE pode apagar

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.1 · Estrutura (DDL idempotente)
# MAGIC Por segurança, todo notebook garante a estrutura que usa, sem depender de outro ter rodado antes.
# MAGIC A Silver só grava tabela, então não precisa de volume.

# COMMAND ----------

for ddl in [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.silver",
]:
    spark.sql(ddl)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Contrato da Silver (DDL)
# MAGIC A tabela é criada **antes** e com schema explícito: quem manda nas colunas é o contrato, não o dado que chegou.
# MAGIC - `NOT NULL` + `PRIMARY KEY` na chave (a PK é **informativa**: documenta, mas o Databricks não impede duplicata;
# MAGIC   quem impede é a regra 1).
# MAGIC - Valores em `DECIMAL(18,2)`: dinheiro com centavos exatos (`double` arredonda).
# MAGIC - `delta.enableChangeDataFeed`: guarda o que mudou a cada MERGE (útil para auditoria e para o extra de CDF).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
    codigo_emenda          STRING        NOT NULL COMMENT 'Código da emenda (12 dígitos, começa pelo ano). Parte da chave.',
    localidade_gasto       STRING        NOT NULL COMMENT 'Local de aplicação do recurso (município, UF, Nacional ou MÚLTIPLO). Parte da chave.',
    ano                    INT                    COMMENT 'Ano da emenda (a fatia da extração).',
    numero_emenda          STRING                 COMMENT 'Número da emenda dentro do autor.',
    tipo_emenda            STRING                 COMMENT 'Individual (finalidade definida ou transferência especial), bancada ou comissão.',
    autor                  STRING                 COMMENT 'Parlamentar, bancada ou comissão autora (igual a nomeAutor da API em 100% das linhas).',
    funcao                 STRING                 COMMENT 'Área de governo (função orçamentária): Saúde, Educação...',
    subfuncao              STRING                 COMMENT 'Subárea dentro da função.',
    valor_empenhado        DECIMAL(18,2)          COMMENT 'R$ reservado (1ª etapa do gasto).',
    valor_liquidado        DECIMAL(18,2)          COMMENT 'R$ com entrega conferida (2ª etapa).',
    valor_pago             DECIMAL(18,2)          COMMENT 'R$ efetivamente pago (3ª etapa).',
    valor_resto_inscrito   DECIMAL(18,2)          COMMENT 'R$ inscrito em restos a pagar.',
    valor_resto_cancelado  DECIMAL(18,2)          COMMENT 'R$ de restos a pagar cancelados.',
    valor_resto_pago       DECIMAL(18,2)          COMMENT 'R$ de restos a pagar pagos.',
    alerta_execucao        BOOLEAN                COMMENT 'Regra 3: true quando NÃO vale pago <= liquidado <= empenhado.',
    extracao               DATE                   COMMENT 'Dia da foto (extração) em que a linha entrou ou mudou pela última vez.',
    _ingested_at           TIMESTAMP              COMMENT 'Quando a linha entrou na Bronze (UTC). Versão usada no MERGE.',
    CONSTRAINT emendas_pk PRIMARY KEY (codigo_emenda, localidade_gasto)
)
COMMENT 'Emendas parlamentares (Portal da Transparência), uma linha por emenda x local de gasto. SCD Tipo 1.'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

COLUNAS = spark.table(SILVER).columns     # o contrato, lido da própria tabela
print(COLUNAS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Ler a última foto do ano (opção B)
# MAGIC Cada foto é **completa**: a mais recente já tem o retrato atual de todas as emendas do ano.

# COMMAND ----------

bronze_ano = spark.table(BRONZE).where(F.col("ano") == ANO)

ultima_extracao = bronze_ano.agg(F.max("extracao")).first()[0]
assert ultima_extracao is not None, f"a Bronze não tem nenhuma foto do ano {ANO}"

foto = bronze_ano.where(F.col("extracao") == ultima_extracao)
linhas_foto = foto.count()

print(f"ano {ANO} · última foto: {ultima_extracao} · {linhas_foto} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Converter para o contrato
# MAGIC Os valores chegam como texto no padrão brasileiro: `"14.588.000,00"`.
# MAGIC Para virar número: tira o ponto de milhar (`14588000,00`), troca a vírgula por ponto (`14588000.00`) e converte.
# MAGIC `try_cast` devolve **nulo** (em vez de quebrar) quando o texto não converte: é assim que a regra 2 conta falhas.

# COMMAND ----------

def texto_para_decimal(coluna):
    """'14.588.000,00' -> 14588000.00 (nulo se não converter)."""
    sem_milhar = f"replace({coluna}, '.', '')"              # '14588000,00'
    com_ponto  = f"replace({sem_milhar}, ',', '.')"          # '14588000.00'
    return F.expr(f"try_cast({com_ponto} AS DECIMAL(18,2))")  # 14588000.00


convertida = foto.select(
    F.col("codigoEmenda").alias("codigo_emenda"),
    F.col("localidadeDoGasto").alias("localidade_gasto"),
    F.col("ano").cast("int").alias("ano"),
    F.col("numeroEmenda").alias("numero_emenda"),
    F.col("tipoEmenda").alias("tipo_emenda"),
    F.col("autor"),
    F.col("funcao"),
    F.col("subfuncao"),
    texto_para_decimal("valorEmpenhado").alias("valor_empenhado"),
    texto_para_decimal("valorLiquidado").alias("valor_liquidado"),
    texto_para_decimal("valorPago").alias("valor_pago"),
    texto_para_decimal("valorRestoInscrito").alias("valor_resto_inscrito"),
    texto_para_decimal("valorRestoCancelado").alias("valor_resto_cancelado"),
    texto_para_decimal("valorRestoPago").alias("valor_resto_pago"),
    F.to_date(F.col("extracao")).alias("extracao"),
    F.col("_ingested_at"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Regras de qualidade
# MAGIC | # | Regra | Destino | Por quê |
# MAGIC |---|---|---|---|
# MAGIC | 1 | chave `(codigo_emenda, localidade_gasto)` única na foto | **falhar** | chave repetida = MERGE quebra ou soma em dobro |
# MAGIC | 2 | todo valor converte para número | **falhar** | formato mudou na API = todas as somas erradas |
# MAGIC | 3 | pago <= liquidado <= empenhado | **marcar** (`alerta_execucao`) | dado oficial; tirar esconderia dinheiro real |
# MAGIC | 4 | o MERGE não pode apagar mais de 5% das linhas do ano | **falhar** | sumiço em massa = falha na fonte, não cancelamento |
# MAGIC
# MAGIC Regras 1–3 vêm do perfil da Bronze (1ª foto, 08/12): regra 1 = 0 violações · regra 2 = 0 · regra 3 = 5 em 2024 e 0 em 2025.
# MAGIC A regra 4 é uma trava preventiva (ainda sem exclusões observadas).

# COMMAND ----------

# Regra 1: chave única na foto
chaves_distintas = convertida.select(*CHAVE).distinct().count()
repetidas = linhas_foto - chaves_distintas
print(f"regra 1 · chaves repetidas na foto: {repetidas}")
assert repetidas == 0, f"regra 1: {repetidas} chaves repetidas na foto de {ultima_extracao}"

# Regra 2: valores que não converteram (o texto existia, mas virou nulo)
colunas_valor = [
    "valor_empenhado", "valor_liquidado", "valor_pago",
    "valor_resto_inscrito", "valor_resto_cancelado", "valor_resto_pago",
]
falhas_conversao = 0
for coluna in colunas_valor:
    falhas = convertida.where(F.col(coluna).isNull()).count()
    falhas_conversao = falhas_conversao + falhas
print(f"regra 2 · valores que não converteram: {falhas_conversao}")
assert falhas_conversao == 0, f"regra 2: {falhas_conversao} valores não converteram para número"

# Regra 3: marcar quem quebra a ordem pago <= liquidado <= empenhado
ordem_ok = (F.col("valor_pago") <= F.col("valor_liquidado")) & (F.col("valor_liquidado") <= F.col("valor_empenhado"))
marcada = convertida.withColumn("alerta_execucao", ~ordem_ok)

alertas = marcada.where(F.col("alerta_execucao")).count()
print(f"regra 3 · linhas marcadas com alerta_execucao: {alertas} (ficam na Silver)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Deduplicar (proteção)
# MAGIC A regra 1 já garante 1 linha por chave. O `row_number` fica como **cinto de segurança**: se um dia a regra for
# MAGIC relaxada, ele mantém só a versão mais nova (`_ingested_at` maior) de cada chave.

# COMMAND ----------

janela = Window.partitionBy(*CHAVE).orderBy(F.col("_ingested_at").desc())

novos = (
    marcada
    .withColumn("rn", F.row_number().over(janela))
    .where(F.col("rn") == 1)
    .drop("rn")
    .select(*COLUNAS)                         # garante a ordem e as colunas do contrato
)
novos.createOrReplaceTempView("novos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Regra 4 e MERGE
# MAGIC Antes do MERGE, contamos quantas linhas do ano **sairiam** da Silver (estão nela, mas não na foto).
# MAGIC Se passar de 5%, falha **antes** de apagar.
# MAGIC
# MAGIC O MERGE compara pela chave:
# MAGIC - **chave nos dois, foto mais nova e algum campo diferente** → `UPDATE` (versão nova)
# MAGIC - **chave só na foto** → `INSERT`
# MAGIC - **chave só na Silver, do mesmo ano** → `DELETE` (sumiu da foto). O `t.ano = ANO` protege os outros anos.
# MAGIC
# MAGIC **Por que comparar os campos?** A API não informa quando a emenda mudou, e `_ingested_at` é sempre mais nova numa
# MAGIC foto nova. Só com ela, o MERGE regravaria o ano inteiro sem nada ter mudado (foi o que houve em 09/12: 13.300 linhas).
# MAGIC Consequência: `extracao` na Silver é a foto da **última mudança** da linha, não a última foto conferida.

# COMMAND ----------

silver_ano = spark.table(SILVER).where(F.col("ano") == ANO)
linhas_silver_ano = silver_ano.count()
sairiam = silver_ano.join(novos, on=CHAVE, how="left_anti").count()    # na Silver e não na foto

if linhas_silver_ano > 0:
    pct_sumico = sairiam / linhas_silver_ano * 100
else:
    pct_sumico = 0.0
print(f"regra 4 · sairiam da Silver: {sairiam} de {linhas_silver_ano} ({pct_sumico:.2f}%)")
assert pct_sumico <= LIMITE_SUMICO, f"regra 4: o MERGE apagaria {pct_sumico:.2f}% do ano {ANO} (limite {LIMITE_SUMICO}%)"

# COMMAND ----------

# Monta a condição "algum campo mudou", comparando coluna por coluna
COLUNAS_CONTROLE = ["extracao", "_ingested_at"]      # mudam em toda foto: não contam como mudança da emenda

comparacoes = []
for coluna in COLUNAS:
    if coluna not in CHAVE and coluna not in COLUNAS_CONTROLE:
        comparacoes.append(f"s.{coluna} IS DISTINCT FROM t.{coluna}")     # como <>, mas funciona com nulo

ALGUM_CAMPO_MUDOU = " OR ".join(comparacoes)
print(ALGUM_CAMPO_MUDOU)

# COMMAND ----------

def fazer_merge():
    """Roda o MERGE e devolve as contagens (afetadas, atualizadas, apagadas, inseridas)."""
    resultado = spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING novos AS s
          ON  t.codigo_emenda    = s.codigo_emenda
          AND t.localidade_gasto = s.localidade_gasto
        WHEN MATCHED AND s._ingested_at > t._ingested_at AND ({ALGUM_CAMPO_MUDOU}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.ano = {ANO} THEN DELETE
    """)
    return resultado.first().asDict()


# versão da Silver antes do MERGE: a seção 9 usa para mostrar só o que mudou nesta execução
versao_antes = spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 1").first()["version"]

primeiro = fazer_merge()
print(f"1º MERGE: {primeiro}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Idempotência:** o mesmo MERGE de novo, com a mesma foto, não tem nada a fazer: nenhuma versão é mais nova,
# MAGIC nenhuma chave é nova e nada sumiu. Tem que afetar **0 linhas**.

# COMMAND ----------

segundo = fazer_merge()
print(f"2º MERGE: {segundo}")
assert segundo["num_affected_rows"] == 0, f"o 2º MERGE deveria afetar 0 linhas, afetou {segundo['num_affected_rows']}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Conferências
# MAGIC **Silver × Bronze:** para o ano rodado, a Silver tem que ter as mesmas linhas e a mesma soma de `valor_pago` da
# MAGIC última foto da Bronze.

# COMMAND ----------

silver_ano = spark.table(SILVER).where(F.col("ano") == ANO)

linhas_silver = silver_ano.count()
pago_silver   = silver_ano.agg(F.sum("valor_pago")).first()[0]
pago_foto     = novos.agg(F.sum("valor_pago")).first()[0]

print(f"ano {ANO} · linhas: foto {linhas_foto} x silver {linhas_silver} · valor_pago: foto {pago_foto} x silver {pago_silver}")
assert linhas_silver == linhas_foto, f"Silver ({linhas_silver}) não bate com a foto da Bronze ({linhas_foto})"
assert pago_silver == pago_foto,     f"soma de valor_pago: Silver {pago_silver} x Bronze {pago_foto}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · O que mudou nesta execução
# MAGIC O Change Data Feed guarda cada linha que o MERGE inseriu, atualizou ou apagou. Aqui aparecem só as mudanças feitas
# MAGIC **depois** da versão que a Silver tinha antes do MERGE. Uma emenda atualizada ocupa duas linhas:
# MAGIC - `update_preimage`: como ela **era**
# MAGIC - `update_postimage`: como ela **ficou**
# MAGIC
# MAGIC Se nada mudou no Portal, as duas tabelas abaixo saem vazias. Na primeira carga só há inserções, então a segunda também
# MAGIC sai vazia.

# COMMAND ----------

mudancas = (
    spark.sql(f"SELECT * FROM table_changes('{SILVER}', {versao_antes})")
    .where(F.col("_commit_version") > versao_antes)
)

# quantas linhas de cada tipo de mudança
display(mudancas.groupBy("_change_type").count())

# COMMAND ----------

# detalhe do que foi atualizado ou apagado: primeiro o valor antigo, depois o novo
display(
    mudancas
    .where(F.col("_change_type") != "insert")
    .select("codigo_emenda", "localidade_gasto", "_change_type", "valor_empenhado", "valor_pago", "valor_resto_pago")
    .orderBy("codigo_emenda", "localidade_gasto", F.col("_change_type").desc())
)

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {SILVER}")
    .select("version", "timestamp", "operation", "operationMetrics")
)
