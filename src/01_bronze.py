# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze · emendas parlamentares, da API até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` · `ano` (a fatia) · `extrair` (`sim` ou `nao`, plano B) |
# MAGIC | **Entra** | API do Portal da Transparência: `/api-de-dados/emendas?ano=AAAA&pagina=N` |
# MAGIC | **Sai** | `landing/emendas/ano=AAAA/extracao=AAAA-MM-DD/pagina_NNNN.json` e `<catalogo>.bronze.emendas_raw` |
# MAGIC | **Memória** | `checkpoints/emendas/ano=AAAA`: um checkpoint por ano, uma tabela para todos |
# MAGIC | **Chave** | lida do secret `<catalogo>.credenciais.chave_api`, nunca escrita no código |
# MAGIC | **Regra** | um notebook só; o ano é widget. Outro ano = outro parâmetro, nunca um notebook copiado |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros
# MAGIC O catálogo vem de fora (widget ou job): no target `dev` será `emendas_dev`, no `prod` será `emendas`.
# MAGIC Por isso nenhum nome de catálogo aparece fixo no resto do código.

# COMMAND ----------

dbutils.widgets.text("catalogo", "emendas_dev")

CATALOGO = dbutils.widgets.get("catalogo")
LANDING  = f"/Volumes/{CATALOGO}/bronze/landing"
CKPT     = f"/Volumes/{CATALOGO}/bronze/checkpoints"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Estrutura (DDL idempotente)
# MAGIC `IF NOT EXISTS` deixa rodar quantas vezes quiser: na 1ª cria, nas outras não faz nada.
# MAGIC Os schemas das três camadas nascem juntos; os volumes `landing` (arquivos crus) e `checkpoints`
# MAGIC (memória do Auto Loader) ficam na Bronze.

# COMMAND ----------

for ddl in [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.silver",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.gold",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints",
]:
    spark.sql(ddl)

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Chamar a API
# MAGIC - A chave vai no **header** `chave-api-dados`, lida do secret do Unity Catalog. Só o **nome** do secret vem de
# MAGIC   parâmetro; o valor nunca aparece no código.
# MAGIC - `chamar()` tenta de novo só quando vale a pena: **429** (passou do limite) e **5xx** (servidor instável),
# MAGIC   esperando 1, 2, 4, 8 s (`2**i`). Outro 4xx (chave errada, URL errada) falha na hora: repetir não resolve.
# MAGIC - O Portal permite ~90 chamadas/min durante o dia: uma pausa de 0,7 s entre chamadas nos mantém abaixo disso.

# COMMAND ----------

import time

import requests

dbutils.widgets.text("segredo_schema", "credenciais")
dbutils.widgets.text("segredo_chave", "chave_api")

API     = "https://api.portaldatransparencia.gov.br/api-de-dados"
HEADERS = {
    "chave-api-dados": dbutils.secrets.get(
        catalog=CATALOGO,
        schema=dbutils.widgets.get("segredo_schema"),
        key=dbutils.widgets.get("segredo_chave"),
    ),
    "Accept": "application/json",
}
PAUSA = 0.7   # segundos entre chamadas (limite do Portal: ~90/min)


def chamar(endpoint, params, tentativas=5):
    """GET na API com retry só em 429/5xx. Devolve o JSON já convertido para Python."""
    for i in range(tentativas):
        time.sleep(PAUSA)
        r = requests.get(f"{API}/{endpoint}", params=params, headers=HEADERS, timeout=30)
        if r.status_code == 200:
            return r.json()
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** i)
            continue
        r.raise_for_status()          # outros 4xx: erro de verdade, falha já
    raise RuntimeError(f"{endpoint} {params}: desisti após {tentativas} tentativas (último status {r.status_code})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Extrair um ano para a landing
# MAGIC - A API **não informa o total**: pedimos a página 1, 2, 3... até vir uma página **vazia**.
# MAGIC - Tudo fica em memória primeiro e **só é gravado depois de conferido**. Na landing nunca entra um ano pela metade.
# MAGIC - Caminho (opção B): `landing/emendas/ano=AAAA/extracao=AAAA-MM-DD/pagina_NNNN.json`. Cada dia de extração gera
# MAGIC   caminhos novos, que o Auto Loader lê como arquivos novos; rodar 2× no mesmo dia regrava os mesmos caminhos.
# MAGIC - `extrair = nao` pula esta seção (plano B: só recarrega o que já está na landing).

# COMMAND ----------

import json
import os
from datetime import datetime, timezone

dbutils.widgets.text("ano", "2024")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

ANO      = int(dbutils.widgets.get("ano"))
EXTRAIR  = dbutils.widgets.get("extrair") == "sim"
TOPICO   = "emendas"
EXTRACAO = datetime.now(timezone.utc).strftime("%Y-%m-%d")      # data da extração, em UTC
PASTA    = f"{LANDING}/{TOPICO}/ano={ANO}/extracao={EXTRACAO}"

POR_PAGINA     = 15      # tamanho fixo da página nesta API (visto no teste)
LIMITE_PAGINAS = 5000    # trava de segurança contra loop infinito


def extrair_ano(ano):
    """Pede página por página até vir uma vazia. Devolve a lista de páginas (cada página = lista de registros)."""
    paginas = []

    for numero in range(1, LIMITE_PAGINAS + 1):                         # página 1, 2, 3 ... até o limite
        emendas = chamar("emendas", {"ano": ano, "pagina": numero})

        if len(emendas) == 0:                                           # página vazia: acabou
            return paginas

        paginas.append(emendas)

        if numero % 50 == 0:                                            # a cada 50 páginas, mostra o andamento
            print(f"  ... {numero} páginas")

    raise RuntimeError(f"ano {ano}: passou de {LIMITE_PAGINAS} páginas sem chegar ao fim")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 · Conferir antes de gravar
# MAGIC | Conferência | Por quê |
# MAGIC |---|---|
# MAGIC | veio pelo menos 1 registro | ano sem dado = ano errado ou API fora do ar |
# MAGIC | toda página, menos a última, veio com 15 | página "curta" no meio = a paginação falhou e perdemos registros |
# MAGIC | todo registro é do ano pedido | o filtro `ano` foi respeitado |
# MAGIC
# MAGIC Se alguma falhar, o `assert` **para a task** e nada é gravado.

# COMMAND ----------

if EXTRAIR:
    paginas = extrair_ano(ANO)

    total  = 0     # quantas emendas vieram
    curtas = []    # números das páginas do meio que vieram com menos de 15
    fora   = 0     # quantas emendas são de outro ano

    for numero, pagina in enumerate(paginas, start=1):
        total = total + len(pagina)

        e_a_ultima = numero == len(paginas)
        if not e_a_ultima and len(pagina) != POR_PAGINA:
            curtas.append(numero)

        for emenda in pagina:
            if str(emenda["ano"]) != str(ANO):
                fora = fora + 1

    print(f"ano {ANO}: {len(paginas)} páginas · {total} registros · páginas curtas no meio: {curtas} · de outro ano: {fora}")
    assert total > 0,  f"ano {ANO}: a API não devolveu nenhum registro"
    assert not curtas, f"ano {ANO}: páginas incompletas no meio da paginação: {curtas}"
    assert fora == 0,  f"ano {ANO}: {fora} registros de outro ano"
else:
    print("extrair = nao: pulando a API, vou usar o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 · Gravar na landing e conferir landing × API
# MAGIC Limpamos a pasta do dia antes de gravar (rodar 2× no mesmo dia não deixa página velha sobrando).
# MAGIC Depois relemos os arquivos com o Spark: a contagem tem que bater com o que a API entregou.

# COMMAND ----------

if EXTRAIR:
    dbutils.fs.rm(PASTA, recurse=True)          # apaga a pasta de hoje, se já existir
    os.makedirs(PASTA, exist_ok=True)           # cria a pasta (vazia)

    for numero, pagina in enumerate(paginas, start=1):
        arquivo = f"{PASTA}/pagina_{numero:04d}.json"      # 0001, 0002 ... (4 dígitos, ordena certinho)
        with open(arquivo, "w", encoding="utf-8") as f:
            json.dump(pagina, f, ensure_ascii=False)        # grava a página como veio da API

    # relê tudo o que foi gravado e conta as linhas
    na_landing = spark.read.option("multiLine", True).json(PASTA).count()
    print(f"API: {total} · landing: {na_landing}")
    assert na_landing == total, f"landing ({na_landing}) não bate com a API ({total})"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Da landing para a Bronze (Auto Loader)
# MAGIC - **Uma tabela** para todos os anos (`emendas_raw`) e **um checkpoint por ano** (opção A): anos podem rodar em
# MAGIC   paralelo e um ano pode ser reprocessado sozinho.
# MAGIC - O Auto Loader lê só a pasta do ano (`landing/emendas/ano=AAAA/`) e anota no checkpoint cada arquivo já lido.
# MAGIC   Na 2ª execução, sem arquivo novo, entram **0 linhas**.
# MAGIC - `availableNow`: lê o que há de novo **e para** (não fica ligado esperando).
# MAGIC - A pasta `extracao=AAAA-MM-DD` vira a coluna `extracao`. O `ano` já vem dentro do JSON, por isso não é lido do caminho.
# MAGIC - Duas colunas de controle: `_ingested_at` (quando entrou; é a **versão** usada no MERGE da Silver) e
# MAGIC   `_source_file` (de qual arquivo veio).

# COMMAND ----------

from pyspark.sql import functions as F

TABELA   = f"{CATALOGO}.bronze.{TOPICO}_raw"         # emendas_dev.bronze.emendas_raw
ORIGEM   = f"{LANDING}/{TOPICO}/ano={ANO}"           # só as pastas deste ano
CKPT_ANO = f"{CKPT}/{TOPICO}/ano={ANO}"              # um checkpoint por ano

# quantas linhas a tabela tinha antes (0 se ainda não existe)
if spark.catalog.tableExists(TABELA):
    linhas_antes = spark.table(TABELA).count()
else:
    linhas_antes = 0

leitura = (
    spark.readStream.format("cloudFiles")                                  # cloudFiles = Auto Loader
    .option("cloudFiles.format", "json")                                   # os arquivos são JSON
    .option("multiLine", "true")                                           # cada arquivo é uma lista inteira
    .option("cloudFiles.inferColumnTypes", "true")                         # descobre os tipos (número, texto...)
    .option("cloudFiles.schemaLocation", f"{CKPT_ANO}/_schema")            # onde guarda o schema descoberto
    .option("cloudFiles.partitionColumns", "extracao")                     # extracao=... do caminho vira coluna
    .load(ORIGEM)
    .withColumn("_ingested_at", F.current_timestamp())                     # quando a linha entrou
    .withColumn("_source_file", F.col("_metadata.file_path"))              # de qual arquivo veio
)

escrita = (
    leitura.writeStream
    .option("checkpointLocation", CKPT_ANO)                                # memória: arquivos já lidos
    .trigger(availableNow=True)                                            # lê o que é novo e para
    .toTable(TABELA)
)
escrita.awaitTermination()                                                 # espera terminar antes de seguir

linhas_depois = spark.table(TABELA).count()
print(f"{TABELA}: {linhas_antes} -> {linhas_depois} linhas · novas nesta execução: {linhas_depois - linhas_antes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências
# MAGIC **Bronze × landing:** para o ano rodado, a Bronze tem que ter exatamente as linhas de todos os arquivos da landing
# MAGIC desse ano (todas as extrações). Se um arquivo entrou 2× ou não entrou, a conta não fecha e a task falha.

# COMMAND ----------

na_landing_ano = spark.read.option("multiLine", True).json(ORIGEM).count()
na_bronze_ano  = spark.table(TABELA).where(F.col("ano") == ANO).count()

print(f"ano {ANO} · landing (todas as extrações): {na_landing_ano} · bronze: {na_bronze_ano}")
assert na_bronze_ano == na_landing_ano, f"bronze ({na_bronze_ano}) não bate com a landing ({na_landing_ano})"

# COMMAND ----------

# histórico da tabela: cada carga do Auto Loader aparece como uma versão (STREAMING UPDATE)
display(
    spark.sql(f"DESCRIBE HISTORY {TABELA}")
    .select("version", "timestamp", "operation", "operationMetrics")
)
