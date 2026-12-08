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
