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
# MAGIC
# MAGIC ### Leitura incremental
# MAGIC
# MAGIC A Silver lê da Bronze **só as linhas carregadas depois da última carga concluída** (`_carregado_em` maior que a marca
# MAGIC guardada em `silver.controle_carga`). O filtro vem antes de unir as fontes e, no Ipeadata, antes de abrir o JSON; como a
# MAGIC Bronze é Delta, os arquivos antigos nem são lidos. Assim, o custo cresce com o que chegou de novo, não com o histórico
# MAGIC de extrações. Com `reprocessar = sim`, a Bronze inteira é lida (recuperação e conferência completa).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros e catálogo de índices
# MAGIC
# MAGIC | Widget | Padrão | Para que serve |
# MAGIC | --- | --- | --- |
# MAGIC | `catalogo` | `reajuste` | Permite outro catálogo em um ambiente de teste |
# MAGIC | `prova_idempotencia` | `nao` | `sim` executa o `MERGE` uma segunda vez e exige 0 linhas afetadas (seção 9) |
# MAGIC | `reprocessar` | `nao` | `sim` ignora a marca da última carga e lê a Bronze inteira |
# MAGIC
# MAGIC A periodicidade de cada índice (mensal ou diária) vem de `config/indices.json`, a mesma fonte usada pela Bronze.

# COMMAND ----------

import json
import os
import sys

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "reajuste")
dbutils.widgets.dropdown("prova_idempotencia", "nao", ["sim", "nao"])
dbutils.widgets.dropdown("reprocessar", "nao", ["sim", "nao"])

CATALOGO    = dbutils.widgets.get("catalogo").strip()
PROVA       = dbutils.widgets.get("prova_idempotencia") == "sim"
REPROCESSAR = dbutils.widgets.get("reprocessar") == "sim"
INICIO    = "2016-01-01"   # escopo: 10 anos completos (2016 a 2025) + o ano corrente

BRONZE_BCB  = f"{CATALOGO}.bronze.bcb_raw"
BRONZE_IPEA = f"{CATALOGO}.bronze.ipea_raw"
SILVER      = f"{CATALOGO}.silver.indices_valores"
REJEITADOS  = f"{CATALOGO}.silver.indices_rejeitados"
QUALIDADE   = f"{CATALOGO}.silver.qualidade_execucoes"
CONTROLE    = f"{CATALOGO}.silver.controle_carga"


def raiz_do_projeto():
    """Pasta raiz do repositório, a partir do caminho deste notebook (…/notebooks/03_silver)."""
    caminho_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    raiz = os.path.dirname(os.path.dirname(caminho_nb))
    return raiz if raiz.startswith("/Workspace") else f"/Workspace{raiz}"


with open(f"{raiz_do_projeto()}/config/indices.json", encoding="utf-8") as f:
    CATALOGO_INDICES = json.load(f)

spark.createDataFrame([(c["chave"], c["periodicidade"]) for c in CATALOGO_INDICES],
                      "indice string, periodicidade string").createOrReplaceTempView("catalogo_indices")
print(f"Silver: {SILVER}  |  {len(CATALOGO_INDICES)} índices no catálogo  |  prova de idempotência: {PROVA}"
      f"  |  reprocessar: {REPROCESSAR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Lote novo da Bronze, em um formato único
# MAGIC
# MAGIC **Primeiro, o lote:** para cada fonte, a marca é o maior `_carregado_em` já processado (tabela `silver.controle_carga`).
# MAGIC O lote são as linhas da Bronze com `_carregado_em` depois da marca. Sem marca (primeira carga) ou com `reprocessar = sim`,
# MAGIC o lote é a Bronze inteira. A marca só avança no fim da seção 9, depois de todas as conferências: se algo falhar,
# MAGIC a próxima execução lê o mesmo lote de novo.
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

# As expressões regulares ficam em src/reajuste_lib.py, testadas no CI: índice e data de extração (só a data)
# e versão (data e hora). Como texto, "2026-12-10" < "2026-12-10_174012": a ordem vale entre os dois formatos.
sys.path.insert(0, f"{raiz_do_projeto()}/src")
import reajuste_lib as lib
from reajuste_lib import RE_EXTRACAO, RE_INDICE, RE_VERSAO

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {CONTROLE} (
    execucao_em  TIMESTAMP COMMENT 'Momento da execução da Silver',
    fonte        STRING    COMMENT 'bcb ou ipea',
    modo         STRING    COMMENT 'incremental ou completo (reprocessar = sim, ou primeira carga)',
    lido_desde   TIMESTAMP COMMENT 'Marca anterior: só entraram linhas da Bronze com _carregado_em depois dela (nula = Bronze inteira)',
    lido_ate     TIMESTAMP COMMENT 'Maior _carregado_em lido; vira a marca da próxima execução',
    linhas_lidas BIGINT    COMMENT 'Linhas da Bronze lidas nesta execução'
  ) USING DELTA
  COMMENT 'Controle da leitura incremental da Silver: uma linha por fonte e execução concluída.'
""")


def marca_da_ultima_carga(fonte):
    """Maior _carregado_em já processado para a fonte, como texto no fuso da sessão (None se nunca houve carga)."""
    return spark.sql(f"""
      SELECT date_format(max(lido_ate), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS marca FROM {CONTROLE} WHERE fonte = '{fonte}'
    """).first()["marca"]


BRONZES = {"bcb": BRONZE_BCB, "ipea": BRONZE_IPEA}
MARCAS  = {f: None if REPROCESSAR else marca_da_ultima_carga(f) for f in BRONZES}
for fonte, tabela in BRONZES.items():
    spark.sql(f"CREATE OR REPLACE TEMP VIEW lote_{fonte} AS SELECT * FROM {tabela} WHERE {lib.filtro_incremental(MARCAS[fonte])}")

LIDAS = {f: spark.table(f"lote_{f}").count() for f in BRONZES}
TOTAL = {f: spark.table(t).count() for f, t in BRONZES.items()}   # count(*) em Delta usa só as estatísticas
# Completo só quando as duas fontes são lidas inteiras (o balanço da tabela inteira só vale nesse caso)
MODO  = "completo" if not any(MARCAS.values()) else "incremental"
for f in BRONZES:
    print(f"{f}: {LIDAS[f]:,} de {TOTAL[f]:,} linhas da Bronze lidas (marca anterior: {MARCAS[f] or 'nenhuma'})".replace(",", "."))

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
  FROM lote_bcb
  UNION ALL
  SELECT 'ipea',
         regexp_extract(_arquivo, '{RE_INDICE}', 1),
         to_date(substring(registro.VALDATA, 1, 10)),
         registro.VALVALOR,
         to_date(regexp_extract(_arquivo, '{RE_EXTRACAO}', 1)),
         regexp_extract(_arquivo, '{RE_VERSAO}', 1),
         _arquivo,
         _carregado_em
  FROM lote_ipea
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
# MAGIC A tabela abaixo mostra, por índice, quantas chaves (índice × data) existem no lote lido da Bronze, quantas ficam fora do escopo
# MAGIC e quantas entram. No modo completo, o lote é a Bronze inteira.
# MAGIC Pela forma como a extração foi feita, só o ICTI tem dados anteriores a 2016 (a API do Ipeadata devolve sempre a série completa).

# COMMAND ----------

display(spark.sql(f"""
  SELECT indice,
         count(DISTINCT data)                                        AS chaves_lote,
         count(DISTINCT CASE WHEN data <  DATE'{INICIO}' THEN data END) AS fora_do_escopo,
         count(DISTINCT CASE WHEN data >= DATE'{INICIO}' THEN data END) AS no_escopo
  FROM bronze_unificada GROUP BY indice ORDER BY indice
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Última extração de cada chave
# MAGIC
# MAGIC A Bronze guarda **todas** as extrações: o mesmo IPCA de março de 2026 aparece uma vez por dia em que o ano de 2026 foi extraído
# MAGIC (e o lote pode trazer mais de uma extração, se a Bronze rodou mais de uma vez desde a última carga da Silver).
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

print(f"{spark.table('ultima_extracao').count():,} chaves (índice × data) do lote no escopo".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Regras R1 e R2
# MAGIC
# MAGIC - **R2 (retira):** `try_cast` devolve nulo quando o texto não é um número válido, em vez de falhar. As linhas com valor nulo
# MAGIC   depois da conversão saem da Silver e vão para `silver.indices_rejeitados`, o histórico das rejeições (uma linha por rejeição e execução).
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
  CREATE TABLE IF NOT EXISTS {REJEITADOS} (
    indice        STRING,
    data          DATE,
    valor_texto   STRING,
    motivo        STRING,
    data_extracao DATE,
    _arquivo      STRING,
    registrado_em TIMESTAMP
  ) USING DELTA
""")
spark.sql(f"COMMENT ON TABLE {REJEITADOS} IS 'Histórico das linhas retiradas da Silver pela regra R2 (valor que não converte para número).'")
spark.sql(f"""
  INSERT INTO {REJEITADOS} (indice, data, valor_texto, motivo, data_extracao, _arquivo, registrado_em)
  SELECT indice, data, valor_texto, 'valor não converte para número', data_extracao, _arquivo, current_timestamp()
  FROM convertida WHERE valor IS NULL
""")

spark.sql("CREATE OR REPLACE TEMP VIEW fonte_silver AS SELECT * FROM convertida WHERE valor IS NOT NULL")

r1 = spark.sql("SELECT count(*) AS n FROM fonte_silver WHERE NOT mes_fechado").first()["n"]
r2 = spark.sql("SELECT count(*) AS n FROM convertida WHERE valor IS NULL").first()["n"]
print(f"R1 · linhas do lote de mês ainda não encerrado (marcadas): {r1}")
print(f"R2 · linhas do lote com valor não numérico (retiradas):   {r2}")
display(spark.sql("SELECT indice, data, valor, data_extracao FROM fonte_silver WHERE NOT mes_fechado ORDER BY indice, data"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Regra R3 e registro da qualidade
# MAGIC
# MAGIC **R3 (falha o Job):** para cada série **mensal**, os meses presentes entre o primeiro e o último precisam ser contínuos.
# MAGIC A conferência olha o **resultado da carga**: as chaves que já estão na Silver mais as chaves aceitas do lote.
# MAGIC A conta é: meses esperados = `months_between(último, primeiro) + 1`; meses faltando = esperados − presentes.
# MAGIC
# MAGIC Séries diárias ficam fora da R3: dias úteis variam (feriados), e uma lacuna não afeta a média mensal do câmbio.
# MAGIC
# MAGIC **Interação entre R2 e R3:** a R3 é verificada depois da R2. Se um valor ilegível for retirado de uma série **mensal**
# MAGIC e o mês ainda não estiver na Silver, o mês fica vazio e a R3 falha o Job (se já estiver, o valor anterior continua valendo). Esse efeito é intencional: um mês sem valor quebra o número-índice da mesma forma
# MAGIC que um mês ausente. Numa série **diária**, a R2 apenas retira a linha e o pipeline segue.
# MAGIC
# MAGIC Antes da falha, o resultado das três regras é gravado em `silver.qualidade_execucoes`. Assim, mesmo uma execução que falha
# MAGIC deixa registrado o motivo.

# COMMAND ----------

# Resultado da carga = chaves já na Silver + chaves aceitas do lote (na primeira carga, a Silver ainda não existe)
silver_atual = (f"SELECT indice, data FROM {SILVER}" if spark.catalog.tableExists(SILVER)
                else "SELECT indice, data FROM fonte_silver WHERE false")
lacunas = spark.sql(f"""
  WITH projecao AS ({silver_atual} UNION SELECT indice, data FROM fonte_silver)
  SELECT p.indice,
         CAST(months_between(max(p.data), min(p.data)) + 1 AS INT) AS meses_esperados,
         count(DISTINCT p.data)                                    AS meses_presentes
  FROM projecao p JOIN catalogo_indices c ON p.indice = c.indice
  WHERE c.periodicidade = 'mensal'
  GROUP BY p.indice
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
# MAGIC | Chave existe e o mês acabou de se encerrar (`mes_fechado` mudou) | Atualiza a marca (também para chaves fora do lote, com um `UPDATE` antes do `MERGE`) |
# MAGIC | Chave existe e nada mudou | **Não toca na linha** |
# MAGIC
# MAGIC A última linha da tabela é o que garante a idempotência: rodar de novo com os mesmos dados afeta 0 linhas.
# MAGIC
# MAGIC **Filtro antes do MERGE:** a visão `mudancas` deixa passar só as chaves novas ou alteradas. Sem ela, um MERGE sem
# MAGIC nenhuma mudança ainda reescreveria todos os arquivos da tabela (no teste: 6.531 linhas copiadas para afetar 0).
# MAGIC Com o filtro, a execução diária só escreve o que realmente mudou.

# COMMAND ----------

# Meses que se encerraram desde a última carga, inclusive de chaves que não vieram no lote
fechados = spark.sql(f"""
  UPDATE {SILVER} SET mes_fechado = true, _atualizado_em = current_timestamp()
  WHERE NOT mes_fechado AND date_trunc('MONTH', data) < date_trunc('MONTH', current_date())
""").first()["num_affected_rows"]
print(f"R1 · {fechados} linha(s) da Silver passaram a mês fechado")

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
# MAGIC **Silver × Bronze (lote):** toda chave do lote precisa estar em um, e só um, destes destinos: fora do escopo,
# MAGIC rejeitada pela R2 ou aceita. A soma dos três tem de bater com as chaves distintas do lote, e nenhuma chave aceita
# MAGIC pode faltar na Silver depois do `MERGE`. No modo completo, vale também o balanço da tabela inteira: as linhas da Silver
# MAGIC são exatamente as chaves aceitas da Bronze.
# MAGIC
# MAGIC **Marca da carga:** só depois de todas as conferências, uma linha por fonte vai para `silver.controle_carga`.
# MAGIC
# MAGIC **Idempotência:** com `prova_idempotencia = sim`, o `MERGE` roda uma segunda vez com a mesma origem, e a célula exige
# MAGIC **0 linhas afetadas**. O `DESCRIBE HISTORY` mostra as últimas operações da tabela.

# COMMAND ----------

balanco = spark.sql(f"""
  WITH lote    AS (SELECT DISTINCT indice, data FROM bronze_unificada),
       aceitas AS (SELECT DISTINCT indice, data FROM fonte_silver)
  SELECT
    (SELECT count(*) FROM lote)                                                     AS chaves_lote,
    (SELECT count(*) FROM lote WHERE data < DATE'{INICIO}')                         AS fora_do_escopo,
    (SELECT count(*) FROM (SELECT DISTINCT indice, data FROM convertida WHERE valor IS NULL)) AS rejeitadas_r2,
    (SELECT count(*) FROM aceitas)                                                  AS aceitas,
    (SELECT count(*) FROM aceitas a LEFT ANTI JOIN {SILVER} s
       ON s.indice = a.indice AND s.data = a.data)                                  AS aceitas_fora_da_silver,
    (SELECT count(*) FROM {SILVER})                                                 AS linhas_silver
""").first()

display(spark.createDataFrame([balanco]))
assert balanco["chaves_lote"] == balanco["fora_do_escopo"] + balanco["rejeitadas_r2"] + balanco["aceitas"], \
    "Silver × Bronze não fecha: chaves do lote ≠ fora do escopo + rejeitadas + aceitas"
assert balanco["aceitas_fora_da_silver"] == 0, \
    f"{balanco['aceitas_fora_da_silver']} chave(s) aceita(s) do lote não estão na Silver"
if MODO == "completo":
    assert balanco["linhas_silver"] == balanco["aceitas"], \
        "Silver × Bronze (completo) não fecha: linhas da Silver ≠ chaves aceitas da Bronze"

if PROVA:
    segundo = spark.sql(SQL_MERGE).first()
    print(f"2º MERGE: {segundo['num_affected_rows']} linha(s) afetada(s) "
          f"(inseridas {segundo['num_inserted_rows']}, atualizadas {segundo['num_updated_rows']})")
    assert segundo["num_affected_rows"] == 0, "O 2º MERGE alterou linhas: a carga não é idempotente"

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation", "operationMetrics").limit(5))


def literal_marca(marca):
    return "CAST(NULL AS TIMESTAMP)" if marca is None else f"TIMESTAMP'{marca}'"


# A marca avança só aqui, depois de todas as conferências. Lote vazio: a marca anterior continua valendo.
spark.sql(f"""
  INSERT INTO {CONTROLE} (execucao_em, fonte, modo, lido_desde, lido_ate, linhas_lidas)
  SELECT current_timestamp(), fonte, '{MODO}', desde, coalesce(ate, desde), linhas FROM (
    SELECT 'bcb'  AS fonte, {literal_marca(MARCAS['bcb'])}  AS desde,
           (SELECT max(_carregado_em) FROM lote_bcb)  AS ate, {LIDAS['bcb']}  AS linhas
    UNION ALL
    SELECT 'ipea' AS fonte, {literal_marca(MARCAS['ipea'])} AS desde,
           (SELECT max(_carregado_em) FROM lote_ipea) AS ate, {LIDAS['ipea']} AS linhas
  )
""")
display(spark.sql(f"SELECT * FROM {CONTROLE} ORDER BY execucao_em DESC, fonte LIMIT 6"))
