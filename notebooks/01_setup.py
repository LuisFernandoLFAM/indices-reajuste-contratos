# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup do catálogo
# MAGIC
# MAGIC Cria a estrutura do Unity Catalog usada pelo pipeline. O notebook é **idempotente**: todos os comandos usam `IF NOT EXISTS`,
# MAGIC então rodar de novo não apaga nem duplica nada.
# MAGIC
# MAGIC ### Estrutura
# MAGIC
# MAGIC | Objeto | Nome | Para que serve |
# MAGIC | --- | --- | --- |
# MAGIC | Catálogo | `reajuste` | Agrupa tudo do projeto, isolado de outros projetos do workspace |
# MAGIC | Schema | `reajuste.bronze` | Cópia fiel do que as APIs entregaram |
# MAGIC | Schema | `reajuste.silver` | Dados com contrato: tipos convertidos, grão definido, regras de qualidade |
# MAGIC | Schema | `reajuste.gold` | Tabelas prontas para análise e para o painel |
# MAGIC | Volume | `reajuste.bronze.landing` | Arquivos JSON exatamente como chegaram das APIs |
# MAGIC | Volume | `reajuste.bronze.checkpoints` | Estado do Auto Loader (quais arquivos já foram lidos) |
# MAGIC | Volume | `reajuste.gold.exportacoes` | Recorte da Gold em JSON para a calculadora pública |
# MAGIC
# MAGIC ### Parâmetro
# MAGIC
# MAGIC O nome do catálogo é um widget (`catalogo`, padrão `reajuste`). Assim, um ambiente de teste pode usar outro catálogo sem mudar o código.

# COMMAND ----------

dbutils.widgets.text("catalogo", "reajuste")
CATALOGO = dbutils.widgets.get("catalogo").strip()

assert CATALOGO.replace("_", "").isalnum(), f"Nome de catálogo inválido: {CATALOGO!r}"
print(f"Catálogo: {CATALOGO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Catálogo e schemas
# MAGIC
# MAGIC Cada schema recebe um `COMMENT` com a sua responsabilidade. Quem abrir o Catalog Explorer entende a arquitetura sem ler o código.

# COMMAND ----------

SCHEMAS = {
    "bronze": "Cópia fiel das respostas das APIs do Banco Central (SGS) e do Ipeadata, sem transformação.",
    "silver": "Valores de índices com contrato: tipos convertidos, grão índice x data, MERGE idempotente e regras de qualidade.",
    "gold":   "Tabelas analíticas de reajuste: catálogo de índices, número-índice mensal, variação em 12 meses e comparativos.",
}

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO} "
          f"COMMENT 'Base de índices de reajuste de contratos (IPCA, IGP-M, INCC, ICTI, câmbio e outros).'")

for schema, comentario in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema} COMMENT '{comentario}'")

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Volumes
# MAGIC
# MAGIC | Volume | Para que serve |
# MAGIC | --- | --- |
# MAGIC | `bronze.landing` | Entrada do pipeline: as respostas das APIs, byte a byte |
# MAGIC | `bronze.checkpoints` | Estado do Auto Loader (quais arquivos já foram lidos) |
# MAGIC | `gold.exportacoes` | Saída para fora do Databricks: o recorte da Gold em JSON que alimenta a calculadora pública |
# MAGIC
# MAGIC **Organização da landing** (detalhada no notebook da Bronze):
# MAGIC
# MAGIC ```
# MAGIC /Volumes/reajuste/bronze/landing/
# MAGIC     bcb/<indice>/ano=<ano>/extracao=<AAAA-MM-DD_HHMMSS>.json
# MAGIC     ipea/<indice>/extracao=<AAAA-MM-DD_HHMMSS>.json
# MAGIC ```

# COMMAND ----------

VOLUMES = {
    ("bronze", "landing"):     "Arquivos JSON exatamente como chegaram das APIs, organizados por fonte, índice e ano.",
    ("bronze", "checkpoints"): "Estado do Auto Loader: um checkpoint por tabela da Bronze.",
    ("gold",   "exportacoes"): "Recorte da Gold em JSON para uso fora do Databricks (calculadora de reajuste).",
}

for (schema, volume), comentario in VOLUMES.items():
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{schema}.{volume} COMMENT '{comentario}'")

display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze").union(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.gold")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferência
# MAGIC
# MAGIC Confirma que os 3 schemas e os 3 volumes existem. Se faltar algum, a célula falha com a lista do que falta.

# COMMAND ----------

schemas_ok = {r[0] for r in spark.sql(f"SHOW SCHEMAS IN {CATALOGO}").collect()}             # coluna databaseName
volumes_ok = {(schema, r[-1]) for schema in ("bronze", "gold")                                # coluna volume_name
              for r in spark.sql(f"SHOW VOLUMES IN {CATALOGO}.{schema}").collect()}

faltando = [f"schema {s}" for s in SCHEMAS if s not in schemas_ok] + \
           [f"volume {s}.{v}" for (s, v) in VOLUMES if (s, v) not in volumes_ok]

assert not faltando, f"Estrutura incompleta: {faltando}"
print(f"Estrutura completa em {CATALOGO}: schemas {sorted(SCHEMAS)} e volumes {sorted(f'{s}.{v}' for s, v in VOLUMES)}.")
