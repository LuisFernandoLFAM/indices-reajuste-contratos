# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Exportação para a calculadora de reajuste
# MAGIC
# MAGIC Grava um recorte da Gold em um único arquivo JSON (`painel.json`), no volume `gold.exportacoes`.
# MAGIC Esse arquivo alimenta a **calculadora de reajuste** publicada no GitHub Pages (`docs/index.html` do repositório).
# MAGIC
# MAGIC **Por que um arquivo estático:** no Databricks Free Edition, painéis não podem ser publicados para quem não tem
# MAGIC acesso ao workspace. Exportar um recorte pequeno da Gold e publicar uma página estática deixa a análise aberta
# MAGIC a qualquer pessoa, sem expor o workspace.
# MAGIC
# MAGIC | Bloco do JSON | Origem | Uso na página |
# MAGIC | --- | --- | --- |
# MAGIC | `indices` | `gold.dim_indices` | Lista de índices, com quem calcula e uso típico |
# MAGIC | `mensal` | `gold.indice_mensal` | Número-índice de cada mês: a calculadora divide dois meses |
# MAGIC | `anual` | `gold.comparativo_anual` | Tabela de variação anual (só anos completos) |
# MAGIC
# MAGIC **Mês-base nas séries mensais:** o número-índice começa em 100 no mês anterior ao primeiro valor (dez/2015).
# MAGIC Esse ponto é incluído no arquivo, para a calculadora permitir dez/2015 como mês-base e cobrir jan/2016.

# COMMAND ----------

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "reajuste")
CATALOGO = dbutils.widgets.get("catalogo").strip()

DIM     = f"{CATALOGO}.gold.dim_indices"
MENSAL  = f"{CATALOGO}.gold.indice_mensal"
ANUAL   = f"{CATALOGO}.gold.comparativo_anual"
DESTINO = f"/Volumes/{CATALOGO}/gold/exportacoes/painel.json"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Montagem do JSON
# MAGIC
# MAGIC As séries vão em **arrays paralelos** (`meses`, `numero_indice`, `variacao_pct`): o arquivo fica pequeno e a página
# MAGIC lê cada série em uma passada. Os valores são arredondados (6 casas no número-índice, 4 na variação), o suficiente
# MAGIC para um reajuste com centavos em contratos de milhões.

# COMMAND ----------

indices = [r.asDict() for r in spark.table(DIM)
           .select("indice", "nome", "instituto", "categoria", "periodicidade", "unidade", "uso_tipico")
           .orderBy("categoria", "nome").collect()]
periodicidade = {i["indice"]: i["periodicidade"] for i in indices}

linhas_mensais = (spark.table(MENSAL)
                  .select("indice", F.date_format("mes", "yyyy-MM").alias("mes"),
                          F.col("numero_indice").cast("double").alias("ni"),
                          F.col("variacao_mensal_pct").cast("double").alias("var"))
                  .orderBy("indice", "mes").collect())

mensal = {}
for r in linhas_mensais:
    serie = mensal.setdefault(r["indice"], {"meses": [], "numero_indice": [], "variacao_pct": []})
    if not serie["meses"] and periodicidade[r["indice"]] == "mensal":
        ano, mes = map(int, r["mes"].split("-"))
        base = f"{ano - 1}-12" if mes == 1 else f"{ano}-{mes - 1:02d}"
        serie["meses"].append(base)            # mês-base: número-índice 100, sem variação
        serie["numero_indice"].append(100.0)
        serie["variacao_pct"].append(None)
    serie["meses"].append(r["mes"])
    serie["numero_indice"].append(round(r["ni"], 6))
    serie["variacao_pct"].append(None if r["var"] is None else round(r["var"], 4))

anual = [r.asDict() for r in spark.table(ANUAL).where("ano_completo")
         .select("indice", "ano",
                 F.col("variacao_ano_pct").cast("double").alias("variacao_ano_pct"),
                 "posicao_no_ano",
                 F.col("oscilacao_mensal_pp").cast("double").alias("oscilacao_mensal_pp"),
                 "meses_negativos")
         .orderBy("ano", "indice").collect()]

painel = {
    "gerado_em": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "fontes": ["Banco Central do Brasil (SGS)", "Ipeadata"],
    "indices": indices,
    "mensal": mensal,
    "anual": anual,
}
print(f"{len(indices)} índices, {len(linhas_mensais)} meses na Gold, {len(anual)} linhas anuais")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Conferência e gravação
# MAGIC
# MAGIC Antes de gravar, o arquivo precisa fechar com a Gold: cada mês de `gold.indice_mensal` está no JSON (mais um mês-base
# MAGIC por série mensal), e cada linha de ano completo de `gold.comparativo_anual` também.

# COMMAND ----------

pontos = sum(len(s["meses"]) for s in mensal.values())
bases = sum(1 for i in indices if i["periodicidade"] == "mensal")
esperado_mensal = spark.table(MENSAL).count() + bases
esperado_anual = spark.table(ANUAL).where("ano_completo").count()

assert pontos == esperado_mensal, f"JSON com {pontos} pontos mensais; a Gold tem {esperado_mensal} (com os meses-base)"
assert len(anual) == esperado_anual, f"JSON com {len(anual)} linhas anuais; a Gold tem {esperado_anual}"
assert set(mensal) == {i["indice"] for i in indices}, "Há índice no catálogo sem série mensal (ou o contrário)"

conteudo = json.dumps(painel, ensure_ascii=False, separators=(",", ":"))
with open(DESTINO, "w", encoding="utf-8") as f:
    f.write(conteudo)

print(f"Gravado {DESTINO}: {len(conteudo) / 1024:.0f} KB, {pontos} pontos mensais conferidos com a Gold.")
