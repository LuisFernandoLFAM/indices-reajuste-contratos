# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: valores de índices com contrato
# MAGIC
# MAGIC Junta as duas fontes da Bronze numa única tabela, com tipos convertidos, grão definido, regras de qualidade
# MAGIC e carga idempotente por `MERGE`.
# MAGIC
# MAGIC ### Contrato da tabela `silver.indices_valores`
# MAGIC
# MAGIC | Item | Definição |
# MAGIC | --- | --- |
# MAGIC | **Grão** | Uma linha por **índice × data**. Séries mensais usam o primeiro dia do mês de referência; séries diárias (dólar, euro), o dia da cotação |
# MAGIC | **Chave** | (`indice`, `data`) |
# MAGIC | **Versão** | `data_extracao`, a data do arquivo de origem na landing. A Bronze guarda todas as extrações; a Silver fica com a mais recente de cada chave |
# MAGIC | **Atualização** | Uma linha só muda quando chega uma extração mais nova **com valor diferente**, ou quando o mês de referência se encerra (`mes_fechado`) |
# MAGIC | **Escopo** | De jan/2016 em diante: 10 anos completos, a mesma janela para os 10 índices (ver contagens na seção 3) |
# MAGIC
# MAGIC ### Regras de qualidade
# MAGIC
# MAGIC | # | Regra | Tratamento |
# MAGIC | --- | --- | --- |
# MAGIC | R1 | Valor pertence a um **mês ainda não encerrado** (valor provisório, que ainda muda) | **Marca** a linha: `mes_fechado = false`. A linha fica na Silver; a Gold usa só meses fechados |
# MAGIC | R2 | Valor que **não converte para número** | **Retira** da Silver. As linhas vão para `silver.indices_rejeitados`, com o motivo |
# MAGIC | R3 | **Mês faltando** numa série mensal | **Falha o Job** antes de gravar. Um mês faltando quebraria o número-índice da Gold sem nenhum erro aparente |
# MAGIC
# MAGIC **Valores negativos não são regra:** um índice de preços negativo é deflação, um dado válido, e fica na Silver.
# MAGIC
# MAGIC O resultado das regras em cada execução fica registrado em `silver.qualidade_execucoes`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros e catálogo de índices
# MAGIC
# MAGIC | Widget | Padrão | Para que serve |
# MAGIC | --- | --- | --- |
# MAGIC | `catalogo` | `reajuste` | Permite outro catálogo em um ambiente de teste |
# MAGIC | `prova_idempotencia` | `nao` | `sim` executa o `MERGE` uma segunda vez e exige 0 linhas afetadas (seção 9) |
# MAGIC
# MAGIC A periodicidade de cada índice (mensal ou diária) vem de `config/indices.json`, a mesma fonte usada pela Bronze.

# COMMAND ----------

import json
import os

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "reajuste")
dbutils.widgets.dropdown("prova_idempotencia", "nao", ["sim", "nao"])

CATALOGO  = dbutils.widgets.get("catalogo").strip()
PROVA     = dbutils.widgets.get("prova_idempotencia") == "sim"
INICIO    = "2016-01-01"   # escopo: 10 anos completos (2016 a 2025) + o ano corrente

BRONZE_BCB  = f"{CATALOGO}.bronze.bcb_raw"
BRONZE_IPEA = f"{CATALOGO}.bronze.ipea_raw"
SILVER      = f"{CATALOGO}.silver.indices_valores"
REJEITADOS  = f"{CATALOGO}.silver.indices_rejeitados"
QUALIDADE   = f"{CATALOGO}.silver.qualidade_execucoes"


def raiz_do_projeto():
    """Pasta raiz do repositório, a partir do caminho deste notebook (…/notebooks/03_silver)."""
    caminho_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    raiz = os.path.dirname(os.path.dirname(caminho_nb))
    return raiz if raiz.startswith("/Workspace") else f"/Workspace{raiz}"


with open(f"{raiz_do_projeto()}/config/indices.json", encoding="utf-8") as f:
    CATALOGO_INDICES = json.load(f)

spark.createDataFrame([(c["chave"], c["periodicidade"]) for c in CATALOGO_INDICES],
                      "indice string, periodicidade string").createOrReplaceTempView("catalogo_indices")
print(f"Silver: {SILVER}  |  {len(CATALOGO_INDICES)} índices no catálogo  |  prova de idempotência: {PROVA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Leitura da Bronze em um formato único
# MAGIC
# MAGIC As duas fontes chegam em formatos diferentes. Esta etapa produz uma visão com as mesmas colunas para ambas:
# MAGIC
# MAGIC | Coluna | Banco Central (`bcb_raw`) | Ipeadata (`ipea_raw`) |
# MAGIC | --- | --- | --- |
# MAGIC | `indice` | Pasta do arquivo: `landing/bcb/<indice>/...` | Pasta do arquivo: `landing/ipea/<indice>/...` |
# MAGIC | `data` | `to_date(data, 'dd/MM/yyyy')` | 10 primeiros caracteres de `VALDATA` (descarta o fuso) |
# MAGIC | `valor_texto` | `valor` (já é texto) | `VALVALOR`, depois de abrir o array `value` |
# MAGIC | `data_extracao` | Nome do arquivo: `extracao=AAAA-MM-DD_HHMMSS.json` (só a data) | Idem |
# MAGIC | `versao_extracao` | Nome do arquivo: data e hora (`AAAA-MM-DD_HHMMSS`), para ordenar extrações do mesmo dia | Idem |
# MAGIC
# MAGIC **Ipeadata:** o campo `value` está gravado na Bronze como texto JSON. O `from_json` converte o texto em array,
# MAGIC e o `explode` gera uma linha por registro (de uma linha por arquivo para uma linha por mês).
# MAGIC
# MAGIC **Índice e data de extração vêm do caminho do arquivo (`_arquivo`).** O caminho pode chegar com o prefixo `dbfs:`
# MAGIC e com o `=` codificado como `%3D`; as expressões regulares aceitam as duas formas. Se alguma linha ficar sem índice,
# MAGIC data ou data de extração, a célula falha: sem essas colunas, a chave e a versão do `MERGE` deixam de existir.

# COMMAND ----------

RE_INDICE   = r"/landing/(?:bcb|ipea)/([^/]+)/"
RE_EXTRACAO = r"extracao(?:=|%3D)([0-9]{4}-[0-9]{2}-[0-9]{2})"   # [0-9] e não \d: a barra seria removida dentro do texto SQL
# Versão completa (data e hora). Arquivos antigos só têm a data; como texto, "2026-12-10" < "2026-12-10_174012",
# então a comparação continua correta entre os dois formatos.
RE_VERSAO   = r"extracao(?:=|%3D)([0-9]{4}-[0-9]{2}-[0-9]{2}(?:_[0-9]{6})?)"

ESQUEMA_IPEA = "array<struct<SERCODIGO:string, VALDATA:string, VALVALOR:string>>"

spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW bronze_unificada AS
  SELECT 'bcb'                                               AS fonte,
         regexp_extract(_arquivo, '{RE_INDICE}', 1)          AS indice,
         to_date(data, 'dd/MM/yyyy')                         AS data,
         valor                                               AS valor_texto,
         to_date(regexp_extract(_arquivo, '{RE_EXTRACAO}', 1)) AS data_extracao,
         regexp_extract(_arquivo, '{RE_VERSAO}', 1)          AS versao_extracao,
         _arquivo,
         _carregado_em
  FROM {BRONZE_BCB}
  UNION ALL
  SELECT 'ipea',
         regexp_extract(_arquivo, '{RE_INDICE}', 1),
         to_date(substring(registro.VALDATA, 1, 10)),
         registro.VALVALOR,
         to_date(regexp_extract(_arquivo, '{RE_EXTRACAO}', 1)),
         regexp_extract(_arquivo, '{RE_VERSAO}', 1),
         _arquivo,
         _carregado_em
  FROM {BRONZE_IPEA}
  LATERAL VIEW explode(from_json(value, '{ESQUEMA_IPEA}')) registros AS registro
""")

sem_linhagem = spark.sql("""
  SELECT count(*) AS linhas FROM bronze_unificada
  WHERE indice = '' OR indice IS NULL OR data IS NULL OR data_extracao IS NULL
""").first()["linhas"]
assert sem_linhagem == 0, f"{sem_linhagem} linha(s) da Bronze sem índice, data ou data de extração"

display(spark.sql("""
  SELECT fonte, indice, count(*) AS linhas_bronze, count(DISTINCT data_extracao) AS extracoes,
         min(data) AS primeira_data, max(data) AS ultima_data
  FROM bronze_unificada GROUP BY fonte, indice ORDER BY fonte, indice
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Decisão de escopo (com contagens)
# MAGIC
# MAGIC **Decisão:** a Silver guarda valores de **jan/2016 em diante**.
# MAGIC
# MAGIC **Motivo:** o IPCA tem histórico desde 1980, mas o ICTI começa em 2013. A partir de 2016, os 10 índices têm a mesma janela
# MAGIC de 10 anos completos, e qualquer comparação entre eles na Gold usa o mesmo período.
# MAGIC
# MAGIC A tabela abaixo mostra, por índice, quantas chaves (índice × data) existem na Bronze, quantas ficam fora do escopo e quantas entram.
# MAGIC Pela forma como a extração foi feita, só o ICTI tem dados anteriores a 2016 (a API do Ipeadata devolve sempre a série completa).

# COMMAND ----------

display(spark.sql(f"""
  SELECT indice,
         count(DISTINCT data)                                        AS chaves_bronze,
         count(DISTINCT CASE WHEN data <  DATE'{INICIO}' THEN data END) AS fora_do_escopo,
         count(DISTINCT CASE WHEN data >= DATE'{INICIO}' THEN data END) AS no_escopo
  FROM bronze_unificada GROUP BY indice ORDER BY indice
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Última extração de cada chave
# MAGIC
# MAGIC A Bronze guarda **todas** as extrações: o mesmo IPCA de março de 2026 aparece uma vez por dia em que o ano de 2026 foi extraído.
# MAGIC O `MERGE` exige uma única linha de origem por chave; por isso, para cada (índice, data), fica só a extração mais recente
# MAGIC (`row_number()` ordenado por `versao_extracao`, a data e hora do nome do arquivo, e, no empate, pela hora de carga).

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW ultima_extracao AS
  SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY indice, data
                                 ORDER BY versao_extracao DESC, _carregado_em DESC) AS ordem
    FROM bronze_unificada
    WHERE data >= DATE'{INICIO}'
  ) WHERE ordem = 1
""")

print(f"{spark.table('ultima_extracao').count():,} chaves (índice × data) no escopo".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Regras R1 e R2
# MAGIC
# MAGIC - **R2 (retira):** `try_cast` devolve nulo quando o texto não é um número válido, em vez de falhar. As linhas com valor nulo
# MAGIC   depois da conversão saem da Silver e vão para `silver.indices_rejeitados`, que é reescrita a cada execução com as rejeições atuais.
# MAGIC - **R1 (marca):** `mes_fechado` é verdadeiro quando o mês de referência já terminou. A Selic acumulada do mês corrente, por exemplo,
# MAGIC   chega parcial e muda até o fim do mês; o dólar do mês corrente ainda não fecha uma média mensal.

# COMMAND ----------

spark.sql("""
  CREATE OR REPLACE TEMP VIEW convertida AS
  SELECT fonte, indice, data, valor_texto,
         try_cast(valor_texto AS DECIMAL(18,8))               AS valor,
         date_trunc('MONTH', data) < date_trunc('MONTH', current_date()) AS mes_fechado,
         data_extracao, versao_extracao, _arquivo
  FROM ultima_extracao
""")

spark.sql(f"""
  CREATE OR REPLACE TABLE {REJEITADOS}
  USING DELTA
  COMMENT 'Linhas retiradas da Silver pela regra R2 (valor que não converte para número). Reescrita a cada execução.'
  AS SELECT indice, data, valor_texto, 'valor não converte para número' AS motivo, data_extracao, _arquivo,
            current_timestamp() AS registrado_em
     FROM convertida WHERE valor IS NULL
""")

spark.sql("CREATE OR REPLACE TEMP VIEW fonte_silver AS SELECT * FROM convertida WHERE valor IS NOT NULL")

r1 = spark.sql("SELECT count(*) AS n FROM fonte_silver WHERE NOT mes_fechado").first()["n"]
r2 = spark.table(REJEITADOS).count()
print(f"R1 · linhas de mês ainda não encerrado (marcadas): {r1}")
print(f"R2 · linhas com valor não numérico (retiradas):   {r2}")
display(spark.sql("SELECT indice, data, valor, data_extracao FROM fonte_silver WHERE NOT mes_fechado ORDER BY indice, data"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Regra R3 e registro da qualidade
# MAGIC
# MAGIC **R3 (falha o Job):** para cada série **mensal**, os meses presentes entre o primeiro e o último precisam ser contínuos.
# MAGIC A conta é: meses esperados = `months_between(último, primeiro) + 1`; meses faltando = esperados − presentes.
# MAGIC
# MAGIC Séries diárias ficam fora da R3: dias úteis variam (feriados), e uma lacuna não afeta a média mensal do câmbio.
# MAGIC
# MAGIC **Interação entre R2 e R3:** a R3 é verificada depois da R2. Se um valor ilegível for retirado de uma série **mensal**,
# MAGIC o mês fica vazio e a R3 falha o Job. Esse efeito é intencional: um mês sem valor quebra o número-índice da mesma forma
# MAGIC que um mês ausente. Numa série **diária**, a R2 apenas retira a linha e o pipeline segue.
# MAGIC
# MAGIC Antes da falha, o resultado das três regras é gravado em `silver.qualidade_execucoes`. Assim, mesmo uma execução que falha
# MAGIC deixa registrado o motivo.

# COMMAND ----------

lacunas = spark.sql("""
  SELECT f.indice,
         CAST(months_between(max(f.data), min(f.data)) + 1 AS INT) AS meses_esperados,
         count(DISTINCT f.data)                                    AS meses_presentes
  FROM fonte_silver f JOIN catalogo_indices c ON f.indice = c.indice
  WHERE c.periodicidade = 'mensal'
  GROUP BY f.indice
""").withColumn("meses_faltando", F.col("meses_esperados") - F.col("meses_presentes"))

display(lacunas.orderBy("indice"))
r3 = lacunas.agg(F.coalesce(F.sum("meses_faltando"), F.lit(0))).first()[0]
series_com_lacuna = [r["indice"] for r in lacunas.where("meses_faltando > 0").collect()]

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {QUALIDADE} (
    execucao_em     TIMESTAMP COMMENT 'Momento da execução da Silver',
    regra           STRING    COMMENT 'Identificador e descrição da regra',
    tratamento      STRING    COMMENT 'marca, retira ou falha o Job',
    linhas_violadas BIGINT    COMMENT 'Quantidade de linhas (ou meses, na R3) que violaram a regra',
    detalhe         STRING    COMMENT 'Informação complementar (ex.: séries afetadas)'
  ) USING DELTA
  COMMENT 'Histórico do resultado das regras de qualidade da Silver, uma linha por regra e execução.'
""")

spark.createDataFrame(
    [("R1 · mês ainda não encerrado",        "marca",         r1, None),
     ("R2 · valor não converte para número", "retira",        r2, None),
     ("R3 · mês faltando em série mensal",   "falha o Job",   r3, ", ".join(series_com_lacuna) or None)],
    "regra string, tratamento string, linhas_violadas long, detalhe string"
).withColumn("execucao_em", F.current_timestamp()) \
 .select("execucao_em", "regra", "tratamento", "linhas_violadas", "detalhe") \
 .write.format("delta").mode("append").saveAsTable(QUALIDADE)

assert r3 == 0, f"R3: {r3} mês(es) faltando nas séries {series_com_lacuna}. A Silver não foi gravada."
print("R3 · nenhuma lacuna nas séries mensais.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Tabela Silver (schema explícito)
# MAGIC
# MAGIC `CREATE TABLE IF NOT EXISTS` com tipos e comentários definidos aqui, não inferidos dos dados. Se a origem mudar de formato,
# MAGIC a conversão da seção 5 falha ou rejeita a linha, mas o contrato da tabela não muda.
# MAGIC
# MAGIC **`valor` como `DECIMAL(18,8)`:** índices são acumulados por multiplicação na Gold (número-índice). `DECIMAL` evita
# MAGIC os erros de arredondamento de ponto flutuante, e 8 casas cobrem o euro (7 casas na API) e o ICTI.

# COMMAND ----------

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {SILVER} (
    indice         STRING        NOT NULL COMMENT 'Chave do índice no catálogo (config/indices.json), ex.: ipca, igpm, icti',
    data           DATE          NOT NULL COMMENT 'Data de referência: 1º dia do mês (séries mensais) ou dia da cotação (diárias)',
    valor          DECIMAL(18,8) NOT NULL COMMENT 'Variação mensal em % (índices de preço e Selic) ou cotação em R$ (dólar, euro)',
    mes_fechado    BOOLEAN       NOT NULL COMMENT 'R1: falso quando o mês de referência ainda não terminou (valor provisório)',
    data_extracao  DATE          NOT NULL COMMENT 'Versão: data da extração de origem (nome do arquivo na landing)',
    fonte          STRING        NOT NULL COMMENT 'API de origem: bcb (Banco Central, SGS) ou ipea (Ipeadata)',
    _arquivo       STRING                 COMMENT 'Arquivo de origem na landing (linhagem)',
    _atualizado_em TIMESTAMP              COMMENT 'Momento em que a linha foi inserida ou atualizada pelo MERGE'
  )
  USING DELTA
  COMMENT 'Valores de índices de reajuste, um por índice e data, a partir de 2016. Grão: indice x data. Versão: data_extracao.'
""")
print(f"Tabela pronta: {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · MERGE (idempotente)
# MAGIC
# MAGIC | Situação | Ação |
# MAGIC | --- | --- |
# MAGIC | Chave nova | Insere |
# MAGIC | Chave existe, extração **mais nova** e **valor diferente** | Atualiza (ex.: a Selic parcial do mês corrente) |
# MAGIC | Chave existe e o mês acabou de se encerrar (`mes_fechado` mudou) | Atualiza a marca |
# MAGIC | Chave existe e nada mudou | **Não toca na linha** |
# MAGIC
# MAGIC A última linha da tabela é o que garante a idempotência: rodar de novo com os mesmos dados afeta 0 linhas.
# MAGIC
# MAGIC **Filtro antes do MERGE:** a visão `mudancas` deixa passar só as chaves novas ou alteradas. Sem ela, um MERGE sem
# MAGIC nenhuma mudança ainda reescreveria todos os arquivos da tabela (no teste: 6.531 linhas copiadas para afetar 0).
# MAGIC Com o filtro, a execução diária só escreve o que realmente mudou.

# COMMAND ----------

# Só entram no MERGE as chaves novas ou alteradas. Sem esse filtro, um MERGE sem mudanças
# ainda reescreveria os arquivos da tabela a cada execução (numTargetRowsCopied = todas as linhas).
spark.sql(f"""
  CREATE OR REPLACE TEMP VIEW mudancas AS
  SELECT s.* FROM fonte_silver s
  LEFT JOIN {SILVER} t ON t.indice = s.indice AND t.data = s.data
  WHERE t.indice IS NULL
     OR (s.versao_extracao > regexp_extract(t._arquivo, '{RE_VERSAO}', 1) AND s.valor <> t.valor)
     OR s.mes_fechado <> t.mes_fechado
""")
print(f"{spark.table('mudancas').count()} chave(s) nova(s) ou alterada(s) nesta execução")

SQL_MERGE = f"""
  MERGE INTO {SILVER} AS t
  USING mudancas AS s
    ON t.indice = s.indice AND t.data = s.data
  WHEN MATCHED AND ((s.versao_extracao > regexp_extract(t._arquivo, '{RE_VERSAO}', 1) AND s.valor <> t.valor)
                    OR s.mes_fechado <> t.mes_fechado) THEN
    UPDATE SET t.valor = s.valor, t.mes_fechado = s.mes_fechado, t.data_extracao = s.data_extracao,
               t._arquivo = s._arquivo, t._atualizado_em = current_timestamp()
  WHEN NOT MATCHED THEN
    INSERT (indice, data, valor, mes_fechado, data_extracao, fonte, _arquivo, _atualizado_em)
    VALUES (s.indice, s.data, s.valor, s.mes_fechado, s.data_extracao, s.fonte, s._arquivo, current_timestamp())
"""

resultado_merge = spark.sql(SQL_MERGE)
display(resultado_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Conferências e prova de idempotência
# MAGIC
# MAGIC **Silver × Bronze:** toda chave da Bronze precisa estar em um, e só um, destes destinos:
# MAGIC fora do escopo, rejeitada pela R2 ou na Silver. A soma dos três tem de bater com as chaves distintas da Bronze.
# MAGIC
# MAGIC **Idempotência:** com `prova_idempotencia = sim`, o `MERGE` roda uma segunda vez com a mesma origem, e a célula exige
# MAGIC **0 linhas afetadas**. O `DESCRIBE HISTORY` mostra as últimas operações da tabela.

# COMMAND ----------

balanco = spark.sql(f"""
  SELECT
    (SELECT count(*) FROM (SELECT DISTINCT indice, data FROM bronze_unificada))                     AS chaves_bronze,
    (SELECT count(*) FROM (SELECT DISTINCT indice, data FROM bronze_unificada WHERE data < DATE'{INICIO}')) AS fora_do_escopo,
    (SELECT count(*) FROM {REJEITADOS})                                                             AS rejeitadas_r2,
    (SELECT count(*) FROM {SILVER})                                                                 AS linhas_silver
""").withColumn("bate", F.col("chaves_bronze") == F.col("fora_do_escopo") + F.col("rejeitadas_r2") + F.col("linhas_silver"))

display(balanco)
assert balanco.first()["bate"], "Silver × Bronze não fecha: chaves da Bronze ≠ fora do escopo + rejeitadas + Silver"

if PROVA:
    segundo = spark.sql(SQL_MERGE).first()
    print(f"2º MERGE: {segundo['num_affected_rows']} linha(s) afetada(s) "
          f"(inseridas {segundo['num_inserted_rows']}, atualizadas {segundo['num_updated_rows']})")
    assert segundo["num_affected_rows"] == 0, "O 2º MERGE alterou linhas: a carga não é idempotente"

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation", "operationMetrics").limit(5))
