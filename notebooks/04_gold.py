# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: tabelas de reajuste para análise
# MAGIC
# MAGIC Transforma os valores da Silver em tabelas que respondem às perguntas do analista de Compras e Contratos.
# MAGIC Todas as tabelas são recriadas a cada execução (`CREATE OR REPLACE`) a partir da Silver, e conferidas contra ela no fim.
# MAGIC
# MAGIC | Tabela | Grão | Pergunta que responde |
# MAGIC | --- | --- | --- |
# MAGIC | `gold.dim_indices` | Um índice | O que é cada índice, quem calcula e em que tipo de contrato costuma aparecer? |
# MAGIC | `gold.indice_mensal` | Índice × mês | Quanto um índice variou entre **dois meses quaisquer**? (número-índice) |
# MAGIC | `gold.variacao_12m` | Índice × mês | Qual seria o reajuste de um contrato com aniversário em determinado mês? |
# MAGIC | `gold.comparativo_anual` | Índice × ano | Quais índices mais encareceram os contratos em cada ano, e quais oscilam mais? |
# MAGIC
# MAGIC **Só meses fechados:** a Gold usa apenas linhas com `mes_fechado = true` (regra R1 da Silver). Um valor provisório,
# MAGIC como a Selic do mês corrente, não entra em nenhum cálculo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros e catálogo de índices
# MAGIC
# MAGIC O catálogo vem de `config/indices.json`, a mesma fonte da Bronze e da Silver. A coluna `categoria` separa
# MAGIC **índices de preço** (que reajustam contratos), **juros** (Selic) e **câmbio** (dólar e euro). Os rankings comparam
# MAGIC só índices de preço entre si.

# COMMAND ----------

import json
import os

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "reajuste")
CATALOGO = dbutils.widgets.get("catalogo").strip()

SILVER      = f"{CATALOGO}.silver.indices_valores"
DIM         = f"{CATALOGO}.gold.dim_indices"
MENSAL      = f"{CATALOGO}.gold.indice_mensal"
DOZE_MESES  = f"{CATALOGO}.gold.variacao_12m"
ANUAL       = f"{CATALOGO}.gold.comparativo_anual"


def raiz_do_projeto():
    """Pasta raiz do repositório, a partir do caminho deste notebook (…/notebooks/04_gold)."""
    caminho_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    raiz = os.path.dirname(os.path.dirname(caminho_nb))
    return raiz if raiz.startswith("/Workspace") else f"/Workspace{raiz}"


with open(f"{raiz_do_projeto()}/config/indices.json", encoding="utf-8") as f:
    CATALOGO_INDICES = json.load(f)


def comentar(tabela, descricao, colunas):
    """Comentário da tabela e de cada coluna (aparecem no Catalog Explorer)."""
    spark.sql(f"COMMENT ON TABLE {tabela} IS '{descricao}'")
    for coluna, texto in colunas.items():
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")

print(f"Gold em {CATALOGO}.gold  |  {len(CATALOGO_INDICES)} índices no catálogo")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · `dim_indices`: o catálogo de índices
# MAGIC
# MAGIC Uma linha por índice, com as informações que o analista consulta quando um edital cita um índice.
# MAGIC A tabela nasce do arquivo versionado no Git: mudar o catálogo é mudar o arquivo, e a próxima execução atualiza a tabela.

# COMMAND ----------

spark.createDataFrame(CATALOGO_INDICES).createOrReplaceTempView("catalogo_indices")

spark.sql(f"""
  CREATE OR REPLACE TABLE {DIM} USING DELTA AS
  SELECT chave AS indice, nome, instituto, categoria, periodicidade, unidade, uso_tipico, fonte, codigo AS codigo_na_fonte
  FROM catalogo_indices
""")
comentar(DIM, "Catálogo dos índices de reajuste: o que é cada índice, quem calcula e onde costuma ser usado.", {
    "indice": "Chave do índice (igual à da Silver)",
    "categoria": "preco (reajusta contratos), juros ou cambio",
    "periodicidade": "mensal ou diaria",
    "uso_tipico": "Tipo de contrato em que o índice costuma aparecer",
    "codigo_na_fonte": "Código da série na API de origem (SGS do Banco Central ou Ipeadata)",
})
display(spark.table(DIM).orderBy("categoria", "indice"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `indice_mensal`: o número-índice
# MAGIC
# MAGIC **O conceito:** o número-índice começa em 100 e acumula as variações mensais. Se um índice sobe 1% e depois 2%,
# MAGIC ele vai de 100 para 101 e depois para 103,02. A variação entre **dois meses quaisquer** passa a ser uma divisão:
# MAGIC
# MAGIC ```
# MAGIC variação entre o mês A e o mês B = número-índice de B / número-índice de A - 1
# MAGIC ```
# MAGIC
# MAGIC Por isso a tabela não precisa guardar todas as combinações de período: o analista (ou um painel) faz a conta para o período que quiser.
# MAGIC
# MAGIC | Categoria | Valor na Silver | Variação mensal | Número-índice |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Preço e juros (mensais) | Variação do mês, em % | O próprio valor | Acumulado das variações; base 100 = dez/2015 |
# MAGIC | Câmbio (diário) | Cotação do dia, em R$ | Média do mês ÷ média do mês anterior − 1 | Média do mês ÷ média de jan/2016 × 100; base 100 = jan/2016 |
# MAGIC
# MAGIC **Acumular por multiplicação:** a soma dos logaritmos (`exp(sum(ln(1 + v)))`) é a forma de calcular um produto acumulado
# MAGIC com uma função de janela, que só sabe somar.

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW mensal_base AS
  SELECT s.indice, c.categoria, c.periodicidade,
         date_trunc('MONTH', s.data)                                                AS mes,
         count(*)                                                                    AS observacoes,
         CASE WHEN c.periodicidade = 'diaria' THEN avg(s.valor) END                 AS cotacao_media,
         CASE WHEN c.periodicidade = 'mensal' THEN max(s.valor) END                 AS variacao_informada
  FROM {SILVER} s JOIN catalogo_indices c ON s.indice = c.chave
  WHERE s.mes_fechado
  GROUP BY s.indice, c.categoria, c.periodicidade, date_trunc('MONTH', s.data)
""")

spark.sql(f"""
  CREATE OR REPLACE TABLE {MENSAL} USING DELTA AS
  WITH variacoes AS (
    SELECT *,
           CASE WHEN periodicidade = 'mensal' THEN variacao_informada
                ELSE (cotacao_media / lag(cotacao_media) OVER (PARTITION BY indice ORDER BY mes) - 1) * 100
           END AS variacao_mensal_pct
    FROM mensal_base
  )
  SELECT indice, categoria, CAST(mes AS DATE) AS mes,
         CAST(variacao_mensal_pct AS DECIMAL(18,6)) AS variacao_mensal_pct,
         CAST(cotacao_media AS DECIMAL(18,6))       AS cotacao_media,
         CAST(CASE WHEN periodicidade = 'mensal'
                   THEN 100 * exp(sum(ln(1 + variacao_mensal_pct / 100))
                                  OVER (PARTITION BY indice ORDER BY mes ROWS UNBOUNDED PRECEDING))
                   ELSE 100 * cotacao_media / first_value(cotacao_media) OVER (PARTITION BY indice ORDER BY mes)
              END AS DECIMAL(20,8))                 AS numero_indice,
         observacoes
  FROM variacoes
""")
comentar(MENSAL, "Número-índice mensal por índice: a variação entre dois meses é a razão entre os números-índice.", {
    "mes": "Mês de referência (1º dia do mês); só meses fechados",
    "variacao_mensal_pct": "Variação no mês, em %. Câmbio: média do mês sobre a média do mês anterior",
    "cotacao_media": "Câmbio: média das cotações diárias do mês, em R$. Nulo para índices mensais",
    "numero_indice": "Acumulado das variações. Base 100 = dez/2015 (mensais) ou jan/2016 (câmbio)",
    "observacoes": "Valores da Silver usados no mês (1 para índices mensais; dias de cotação para câmbio)",
})
display(spark.table(MENSAL).where("mes >= '2026-06-01' AND indice IN ('ipca', 'igpm', 'dolar')").orderBy("indice", "mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · `variacao_12m`: o reajuste no aniversário do contrato
# MAGIC
# MAGIC Para cada índice e mês, a variação acumulada nos **12 meses terminados naquele mês**: o reajuste que um contrato
# MAGIC com aniversário naquele mês receberia por aquele índice.
# MAGIC
# MAGIC ```
# MAGIC variação em 12 meses no mês M = número-índice de M / número-índice de M-12 - 1
# MAGIC ```
# MAGIC
# MAGIC Os 12 primeiros meses de cada série não têm 12 meses anteriores e ficam de fora.

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TABLE {DOZE_MESES} USING DELTA AS
  SELECT indice, categoria, mes,
         CAST((numero_indice / numero_indice_12m_antes - 1) * 100 AS DECIMAL(18,4)) AS variacao_12m_pct
  FROM (
    SELECT indice, categoria, mes, numero_indice,
           lag(numero_indice, 12) OVER (PARTITION BY indice ORDER BY mes) AS numero_indice_12m_antes
    FROM {MENSAL}
  )
  WHERE numero_indice_12m_antes IS NOT NULL
""")
comentar(DOZE_MESES, "Variação acumulada em 12 meses por índice e mês: o reajuste de um contrato com aniversário no mês.", {
    "mes": "Último mês da janela de 12 meses",
    "variacao_12m_pct": "Variação acumulada nos 12 meses terminados em mes, em %",
})
display(spark.sql(f"""
  SELECT indice, mes, variacao_12m_pct FROM {DOZE_MESES}
  WHERE categoria = 'preco' AND mes IN (DATE'2021-05-01', DATE'2025-12-01') ORDER BY mes, variacao_12m_pct DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · `comparativo_anual`: quais índices mais encareceram
# MAGIC
# MAGIC Para cada índice e ano: variação acumulada no ano, oscilação (desvio padrão das variações mensais), meses negativos,
# MAGIC maior alta mensal e, entre os índices de preço, a posição no ranking do ano e a diferença em relação ao IPCA.
# MAGIC
# MAGIC **Anos completos e defasagem de publicação:** cada índice é publicado em uma data diferente (o IPCA vai até outubro
# MAGIC enquanto o IGP-M já tem novembro). O ranking só considera **anos completos**, com os 12 meses de todos os índices de preço;
# MAGIC um ano parcial fica na tabela com `ano_completo = false`, fora do ranking.

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TABLE {ANUAL} USING DELTA AS
  WITH por_ano AS (
    SELECT indice, categoria, year(mes) AS ano,
           count(variacao_mensal_pct)                                         AS meses_no_ano,
           (exp(sum(ln(1 + variacao_mensal_pct / 100))) - 1) * 100            AS variacao_ano_pct,
           stddev_samp(variacao_mensal_pct)                                   AS oscilacao_mensal_pp,
           count_if(variacao_mensal_pct < 0)                                  AS meses_negativos,
           max(variacao_mensal_pct)                                           AS maior_alta_mensal_pct
    FROM {MENSAL}
    WHERE variacao_mensal_pct IS NOT NULL
    GROUP BY indice, categoria, year(mes)
  ),
  completos AS (
    SELECT *, meses_no_ano = 12 AS ano_completo FROM por_ano
  )
  SELECT c.indice, c.categoria, c.ano, c.ano_completo, c.meses_no_ano,
         CAST(c.variacao_ano_pct AS DECIMAL(18,4))      AS variacao_ano_pct,
         CAST(c.oscilacao_mensal_pp AS DECIMAL(18,4))   AS oscilacao_mensal_pp,
         c.meses_negativos,
         CAST(c.maior_alta_mensal_pct AS DECIMAL(18,4)) AS maior_alta_mensal_pct,
         CASE WHEN c.categoria = 'preco' AND c.ano_completo
              THEN rank() OVER (PARTITION BY c.ano, c.categoria = 'preco' AND c.ano_completo
                                ORDER BY c.variacao_ano_pct DESC) END AS posicao_no_ano,
         CASE WHEN c.categoria = 'preco' AND c.ano_completo
              THEN CAST(c.variacao_ano_pct - i.variacao_ano_pct AS DECIMAL(18,4)) END AS diferenca_vs_ipca_pp
  FROM completos c
  LEFT JOIN completos i ON i.indice = 'ipca' AND i.ano = c.ano AND i.ano_completo
""")
comentar(ANUAL, "Comparativo anual dos índices: variação no ano, oscilação e ranking entre os índices de preço (anos completos).", {
    "ano_completo": "Verdadeiro quando o índice tem as 12 variações mensais do ano",
    "variacao_ano_pct": "Variação acumulada no ano (jan a dez), em %",
    "oscilacao_mensal_pp": "Desvio padrão das variações mensais do ano, em pontos percentuais",
    "meses_negativos": "Meses com variação negativa (deflação ou queda da cotação)",
    "posicao_no_ano": "Ranking entre os índices de preço no ano (1 = o que mais encareceu). Só anos completos",
    "diferenca_vs_ipca_pp": "Variação no ano menos a do IPCA, em pontos percentuais",
})
display(spark.sql(f"""
  SELECT ano, indice, variacao_ano_pct, posicao_no_ano, diferenca_vs_ipca_pp, oscilacao_mensal_pp, meses_negativos
  FROM {ANUAL} WHERE categoria = 'preco' AND ano IN (2020, 2021, 2025) ORDER BY ano, posicao_no_ano
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferência Gold × Silver
# MAGIC
# MAGIC Cada tabela precisa fechar com a Silver, por índice. Se alguma conta não bater, o `assert_true` falha o notebook (e o Job).
# MAGIC
# MAGIC | Conferência | Regra |
# MAGIC | --- | --- |
# MAGIC | `indice_mensal` × Silver | Soma de `observacoes` = linhas da Silver com `mes_fechado` |
# MAGIC | `variacao_12m` × `indice_mensal` | Linhas = meses do índice − 12 |
# MAGIC | `comparativo_anual` × `indice_mensal` | Soma de `meses_no_ano` = meses com variação calculada |
# MAGIC | `dim_indices` × Silver | Todo índice da Silver existe no catálogo |

# COMMAND ----------

conferencia = spark.sql(f"""
  WITH silver AS (SELECT indice, count(*) AS linhas FROM {SILVER} WHERE mes_fechado GROUP BY indice),
       mensal AS (SELECT indice, sum(observacoes) AS obs, count(*) AS meses,
                         count(variacao_mensal_pct) AS meses_com_variacao FROM {MENSAL} GROUP BY indice),
       doze   AS (SELECT indice, count(*) AS linhas FROM {DOZE_MESES} GROUP BY indice),
       anual  AS (SELECT indice, sum(meses_no_ano) AS meses FROM {ANUAL} GROUP BY indice)
  SELECT s.indice,
         s.linhas            AS silver_meses_fechados,
         m.obs               AS mensal_observacoes,
         m.meses             AS mensal_meses,
         d.linhas            AS doze_meses_linhas,
         a.meses             AS anual_meses,
         (m.obs = s.linhas)                           AS mensal_ok,
         (d.linhas = m.meses - 12)                    AS doze_meses_ok,
         (a.meses = m.meses_com_variacao)             AS anual_ok,
         EXISTS (SELECT 1 FROM {DIM} x WHERE x.indice = s.indice) AS dim_ok
  FROM silver s
  LEFT JOIN mensal m USING (indice)
  LEFT JOIN doze   d USING (indice)
  LEFT JOIN anual  a USING (indice)
  ORDER BY s.indice
""")
display(conferencia)
conferencia.createOrReplaceTempView("conferencia_gold")

# assert_true devolve nulo quando a condição é verdadeira e lança erro quando é falsa: o collect() força a avaliação
spark.sql("""
  SELECT indice,
         assert_true(coalesce(mensal_ok AND doze_meses_ok AND anual_ok AND dim_ok, false),
                     concat('A Gold não fecha com a Silver no índice ', indice)) AS conferencia
  FROM conferencia_gold
""").collect()
print(f"Conferência Gold × Silver: {conferencia.count()} índices conferidos, todos fecham.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · A resposta
# MAGIC
# MAGIC **Pergunta:** qual índice encarece mais um contrato?
# MAGIC
# MAGIC A primeira tabela mostra o reajuste em 12 meses de cada índice de preço no **último mês que todos já publicaram**
# MAGIC (a defasagem de publicação faz o último mês variar por índice). A segunda mostra o ranking acumulado dos últimos
# MAGIC cinco anos completos.

# COMMAND ----------

ultimo_comum = spark.sql(f"""
  SELECT min(ultimo) AS mes FROM (SELECT indice, max(mes) AS ultimo FROM {DOZE_MESES} WHERE categoria = 'preco' GROUP BY indice)
""").first()["mes"]
print(f"Último mês publicado por todos os índices de preço: {ultimo_comum}")

display(spark.sql(f"""
  SELECT d.nome AS indice, v.variacao_12m_pct, d.uso_tipico
  FROM {DOZE_MESES} v JOIN {DIM} d USING (indice)
  WHERE v.categoria = 'preco' AND v.mes = DATE'{ultimo_comum}'
  ORDER BY v.variacao_12m_pct DESC
"""))

display(spark.sql(f"""
  WITH ultimos AS (SELECT max(ano) AS fim FROM {ANUAL} WHERE categoria = 'preco' AND ano_completo)
  SELECT d.nome AS indice,
         CAST((exp(sum(ln(1 + a.variacao_ano_pct / 100))) - 1) * 100 AS DECIMAL(18,2)) AS acumulado_5_anos_pct,
         sum(CASE WHEN a.posicao_no_ano = 1 THEN 1 ELSE 0 END)                        AS anos_em_primeiro,
         CAST(avg(a.oscilacao_mensal_pp) AS DECIMAL(18,4))                            AS oscilacao_media_pp
  FROM {ANUAL} a JOIN {DIM} d USING (indice) CROSS JOIN ultimos u
  WHERE a.categoria = 'preco' AND a.ano_completo AND a.ano BETWEEN u.fim - 4 AND u.fim
  GROUP BY d.nome ORDER BY acumulado_5_anos_pct DESC
"""))
