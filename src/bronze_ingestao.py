# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_ingestao · emendas parlamentares, da API até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` · `ano` (a fatia) · `extrair` (`sim` ou `nao`, plano B) |
# MAGIC | **Entra** | API do Portal da Transparência: `/api-de-dados/emendas?ano=AAAA&pagina=N` |
# MAGIC | **Sai** | `landing/emendas/ano=AAAA/pagina=NNNN.json` e `<catalogo>.bronze.emendas_raw` |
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


# teste: 1ª página de 2024
teste = chamar("emendas", {"ano": 2024, "pagina": 1})
print(len(teste), "registros na página 1")
print(sorted(teste[0].keys()))
