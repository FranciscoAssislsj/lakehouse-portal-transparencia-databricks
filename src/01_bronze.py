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
# MAGIC | **Parâmetros** | `catalogo` · `ano` (a fatia) · `extrair` (`auto`, `sim` ou `nao`) |
# MAGIC | **Entra** | API do Portal da Transparência: `/api-de-dados/emendas?ano=AAAA&pagina=N` |
# MAGIC | **Sai** | `landing/emendas/ano=AAAA/extracao=AAAA-MM-DD/pagina_NNNN.json` e `<catalogo>.bronze.emendas_raw` |
# MAGIC | **Chave** | secret `<catalogo>.credenciais.chave_api`, nunca no código |
# MAGIC | **Regra** | um checkpoint por ano; só a última foto de cada ano fica na landing e na Bronze |
# MAGIC | **Funções** | extração `extrair_ano` · conferência `conferir_extracao`, `conferir_bronze_landing` · carga `gravar_landing`, `carregar_bronze` · retenção `manter_ultima_foto` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros
# MAGIC O catálogo vem do job (`emendas_dev` em dev, `emendas` em prod): nenhum nome fixo no código.

# COMMAND ----------

dbutils.widgets.text("catalogo", "emendas_dev")

CATALOGO = dbutils.widgets.get("catalogo")
LANDING  = f"/Volumes/{CATALOGO}/bronze/landing"
CKPT     = f"/Volumes/{CATALOGO}/bronze/checkpoints"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Estrutura (DDL idempotente)
# MAGIC `IF NOT EXISTS`: na 1ª execução cria, nas outras não faz nada.

# COMMAND ----------

def garantir_estrutura(catalogo):
    """Cria catálogo, schemas e volumes se ainda não existirem (rodar de novo não muda nada)."""
    comandos = [
        f"CREATE CATALOG IF NOT EXISTS {catalogo}",
        f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.bronze",
        f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.silver",
        f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.gold",
        f"CREATE VOLUME  IF NOT EXISTS {catalogo}.bronze.landing",
        f"CREATE VOLUME  IF NOT EXISTS {catalogo}.bronze.checkpoints",
    ]
    for comando in comandos:
        spark.sql(comando)


garantir_estrutura(CATALOGO)
display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Chamar a API
# MAGIC Chave no header `chave-api-dados`, lida do secret. Repete só em **429** e **5xx** (espera `2**i` s); outro 4xx
# MAGIC falha na hora, porque repetir não resolve. Pausa de 0,7 s entre chamadas (limite de ~90/min).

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
# MAGIC A API não informa o total: pedimos página por página até vir uma **vazia**. Tudo fica em memória e só é gravado
# MAGIC depois de conferido. `extrair`: `auto` (só se o Portal publicou), `sim` (sempre) ou `nao` (só recarrega a landing).

# COMMAND ----------

import json
import os
from datetime import datetime, timezone

dbutils.widgets.text("ano", "2024")
dbutils.widgets.dropdown("extrair", "auto", ["auto", "sim", "nao"])

ANO      = int(dbutils.widgets.get("ano"))
MODO     = dbutils.widgets.get("extrair")                       # auto, sim ou nao
TOPICO   = "emendas"
TABELA   = f"{CATALOGO}.bronze.{TOPICO}_raw"                    # emendas_dev.bronze.emendas_raw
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
# MAGIC ### 4.1 · Vale a pena extrair?
# MAGIC A API não diz o que mudou. Um `HEAD` no arquivo de emendas do Portal lê só a data de publicação (`Last-Modified`),
# MAGIC sem baixar nada. No modo `auto`, extrai na 1ª carga do ano, se o arquivo for mais novo que a última carga, se a
# MAGIC última carga tiver 7 dias ou mais (arquivo e API podem não andar juntos) ou se não der para ler a data.

# COMMAND ----------

from email.utils import parsedate_to_datetime

ARQUIVO_PORTAL = (
    "https://dadosabertos-download.cgu.gov.br/PortalDaTransparencia"
    "/saida/emendas-parlamentares/EmendasParlamentares.zip"
)
DIAS_MAXIMO = 7      # extrai de qualquer forma se a última carga for mais velha que isso


def data_do_portal():
    """Quando o Portal atualizou o arquivo de emendas (data e hora em UTC), ou None se não der para saber."""
    try:
        r = requests.head(ARQUIVO_PORTAL, timeout=30)
        r.raise_for_status()
        return parsedate_to_datetime(r.headers["Last-Modified"])
    except Exception as erro:
        print(f"não consegui ler a data do arquivo do Portal: {erro}")
        return None


def data_da_ultima_carga(ano):
    """Quando este ano entrou na Bronze pela última vez (data e hora em UTC), ou None se nunca entrou."""
    if not spark.catalog.tableExists(TABELA):
        return None
    segundos = spark.sql(f"SELECT unix_timestamp(max(_ingested_at)) FROM {TABELA} WHERE ano = {ano}").first()[0]
    if segundos is None:
        return None
    return datetime.fromtimestamp(segundos, tz=timezone.utc)


def decidir(portal, carga, agora):
    """Devolve (extrair?, motivo) para o modo auto."""
    if carga is None:
        return True, "primeira carga deste ano"
    if portal is None:
        return True, "sem a data do Portal: na dúvida, extrai"
    if portal > carga:
        return True, "o Portal publicou dado novo"
    if (agora - carga).days >= DIAS_MAXIMO:
        return True, f"a última carga tem {DIAS_MAXIMO} dias ou mais"
    return False, "nada novo no Portal desde a última carga"


def vale_extrair(modo, ano):
    """Aplica o parâmetro extrair: sim/nao decidem direto; auto compara a data do Portal com a última carga."""
    if modo != "auto":
        return modo == "sim", f"extrair = {modo}"

    portal = data_do_portal()
    carga  = data_da_ultima_carga(ano)
    print(f"Portal atualizado em: {portal} · última carga de {ano}: {carga}")
    return decidir(portal, carga, datetime.now(timezone.utc))


EXTRAIR, motivo = vale_extrair(MODO, ANO)
print(f"ano {ANO} · extrair da API? {EXTRAIR} ({motivo})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 · Conferir antes de gravar
# MAGIC Pelo menos 1 registro; toda página, menos a última, com 15 (página curta no meio = registro perdido); todo
# MAGIC registro do ano pedido. Se algo falhar, o `assert` para a task e nada é gravado.

# COMMAND ----------

def conferir_extracao(paginas, ano):
    """Confere as páginas antes de gravar; falha a task se algo estiver errado. Devolve o total de registros."""
    total  = 0     # quantas emendas vieram
    curtas = []    # números das páginas do meio que vieram com menos de 15
    fora   = 0     # quantas emendas são de outro ano

    for numero, pagina in enumerate(paginas, start=1):
        total = total + len(pagina)

        e_a_ultima = numero == len(paginas)
        if not e_a_ultima and len(pagina) != POR_PAGINA:
            curtas.append(numero)

        for emenda in pagina:
            if str(emenda["ano"]) != str(ano):
                fora = fora + 1

    print(f"ano {ano}: {len(paginas)} páginas · {total} registros · páginas curtas no meio: {curtas} · de outro ano: {fora}")
    assert total > 0,  f"ano {ano}: a API não devolveu nenhum registro"
    assert not curtas, f"ano {ano}: páginas incompletas no meio da paginação: {curtas}"
    assert fora == 0,  f"ano {ano}: {fora} registros de outro ano"
    return total


if EXTRAIR:
    paginas = extrair_ano(ANO)
    total   = conferir_extracao(paginas, ANO)
else:
    print(f"pulando a API ({motivo}): vou usar o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3 · Gravar na landing e conferir landing × API
# MAGIC A pasta do dia é limpa antes (rodar 2× no mesmo dia não deixa página velha); depois a contagem relida tem que
# MAGIC bater com a API.

# COMMAND ----------

def contar_na_landing(pasta):
    """Relê com o Spark os arquivos JSON de uma pasta da landing e conta os registros."""
    return spark.read.option("multiLine", True).json(pasta).count()


def gravar_landing(paginas, pasta):
    """Grava uma página por arquivo, numa pasta limpa (rodar 2× no mesmo dia não deixa página velha sobrando)."""
    dbutils.fs.rm(pasta, recurse=True)          # apaga a pasta de hoje, se já existir
    os.makedirs(pasta, exist_ok=True)           # cria a pasta (vazia)

    for numero, pagina in enumerate(paginas, start=1):
        arquivo = f"{pasta}/pagina_{numero:04d}.json"      # 0001, 0002 ... (4 dígitos, ordena certinho)
        with open(arquivo, "w", encoding="utf-8") as f:
            json.dump(pagina, f, ensure_ascii=False)        # grava a página como veio da API


if EXTRAIR:
    gravar_landing(paginas, PASTA)
    na_landing = contar_na_landing(PASTA)
    print(f"API: {total} · landing: {na_landing}")
    assert na_landing == total, f"landing ({na_landing}) não bate com a API ({total})"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Da landing para a Bronze (Auto Loader)
# MAGIC Uma tabela para todos os anos e **um checkpoint por ano**: um ano pode ser reprocessado sozinho. O checkpoint
# MAGIC lembra os arquivos lidos, então a 2ª execução ingere **0 linhas**; `availableNow` lê o que é novo e para.
# MAGIC A pasta `extracao=` vira coluna; `_ingested_at` é a versão usada no MERGE da Silver.

# COMMAND ----------

from pyspark.sql import functions as F

ORIGEM   = f"{LANDING}/{TOPICO}/ano={ANO}"           # só as pastas deste ano
CKPT_ANO = f"{CKPT}/{TOPICO}/ano={ANO}"              # um checkpoint por ano

def contar_linhas(tabela):
    """Linhas da tabela, ou 0 se ela ainda não existe."""
    if spark.catalog.tableExists(tabela):
        return spark.table(tabela).count()
    return 0


def carregar_bronze(origem, checkpoint, tabela):
    """Auto Loader: lê da landing só os arquivos que o checkpoint ainda não viu, grava na tabela e para."""
    leitura = (
        spark.readStream.format("cloudFiles")                              # cloudFiles = Auto Loader
        .option("cloudFiles.format", "json")                               # os arquivos são JSON
        .option("multiLine", "true")                                       # cada arquivo é uma lista inteira
        .option("cloudFiles.inferColumnTypes", "true")                     # descobre os tipos (número, texto...)
        .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")      # onde guarda o schema descoberto
        .option("cloudFiles.partitionColumns", "extracao")                 # extracao=... do caminho vira coluna
        .load(origem)
        .withColumn("_ingested_at", F.current_timestamp())                 # quando a linha entrou
        .withColumn("_source_file", F.col("_metadata.file_path"))          # de qual arquivo veio
    )

    escrita = (
        leitura.writeStream
        .option("checkpointLocation", checkpoint)                          # memória: arquivos já lidos
        .trigger(availableNow=True)                                        # lê o que é novo e para
        .toTable(tabela)
    )
    escrita.awaitTermination()                                             # espera terminar antes de seguir


linhas_antes = contar_linhas(TABELA)
carregar_bronze(ORIGEM, CKPT_ANO, TABELA)
linhas_depois = contar_linhas(TABELA)
print(f"{TABELA}: {linhas_antes} -> {linhas_depois} linhas · novas nesta execução: {linhas_depois - linhas_antes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências
# MAGIC Bronze × landing do ano: se um arquivo entrou 2× ou não entrou, a conta não fecha e a task falha.

# COMMAND ----------

def conferir_bronze_landing(ano):
    """Falha a task se as linhas do ano na Bronze não forem iguais às da landing (todas as extrações do ano)."""
    na_landing_ano = contar_na_landing(ORIGEM)
    na_bronze_ano  = spark.table(TABELA).where(F.col("ano") == ano).count()

    print(f"ano {ano} · landing (todas as extrações): {na_landing_ano} · bronze: {na_bronze_ano}")
    assert na_bronze_ano == na_landing_ano, f"bronze ({na_bronze_ano}) não bate com a landing ({na_landing_ano})"


conferir_bronze_landing(ANO)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Limpeza: manter só a última foto do ano
# MAGIC O pipeline entrega o dado atual; guardar toda extração seria backup. Roda só depois das conferências, só no ano
# MAGIC rodado e nos dois lados (Bronze e landing), senão a conferência da próxima execução falharia.

# COMMAND ----------

def manter_ultima_foto(ano):
    """Apaga da Bronze e da landing as fotos anteriores do ano e confere que sobrou só a última."""
    bronze_ano    = spark.table(TABELA).where(F.col("ano") == ano)
    ultima_foto   = str(bronze_ano.agg(F.max("extracao")).first()[0])      # ex.: 2026-12-10
    linhas_ultima = bronze_ano.where(F.col("extracao") == ultima_foto).count()
    assert linhas_ultima > 0, f"ano {ano}: a última foto ({ultima_foto}) está vazia, nada será apagado"

    # 1. Bronze: apaga as linhas das fotos anteriores deste ano
    spark.sql(f"DELETE FROM {TABELA} WHERE ano = {ano} AND extracao < '{ultima_foto}'")

    # 2. landing: apaga as pastas das fotos anteriores deste ano
    for pasta in dbutils.fs.ls(ORIGEM):
        data_da_pasta = pasta.name.replace("extracao=", "").strip("/")     # 'extracao=2026-12-08/' -> '2026-12-08'
        if data_da_pasta < ultima_foto:
            dbutils.fs.rm(pasta.path, recurse=True)
            print(f"landing: apagada a foto de {data_da_pasta}")

    # 3. confere de novo: os dois lados têm que ter só a última foto
    na_bronze_final  = spark.table(TABELA).where(F.col("ano") == ano).count()
    na_landing_final = contar_na_landing(ORIGEM)
    print(f"ano {ano} · só a foto de {ultima_foto} · bronze: {na_bronze_final} · landing: {na_landing_final}")
    assert na_bronze_final == linhas_ultima,  f"bronze ({na_bronze_final}) deveria ter só a última foto ({linhas_ultima})"
    assert na_landing_final == linhas_ultima, f"landing ({na_landing_final}) deveria ter só a última foto ({linhas_ultima})"


manter_ultima_foto(ANO)

# COMMAND ----------

# histórico da tabela: cada carga aparece como STREAMING UPDATE e cada limpeza como DELETE
display(
    spark.sql(f"DESCRIBE HISTORY {TABELA}")
    .select("version", "timestamp", "operation", "operationMetrics")
)
