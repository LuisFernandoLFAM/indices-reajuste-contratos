# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: extração para a landing e carga incremental
# MAGIC
# MAGIC Um único notebook atende às duas fontes. A **fonte** e a **fatia** chegam por parâmetro; o caminho na landing,
# MAGIC a tabela e o checkpoint são derivados desses parâmetros, nunca escolhidos à mão.
# MAGIC
# MAGIC | Etapa | O que faz |
# MAGIC | --- | --- |
# MAGIC | 1 · Parâmetros | Lê os widgets e resolve a janela de anos |
# MAGIC | 2 · Catálogo de índices | Lê `config/indices.json`, a fonte única da lista de índices |
# MAGIC | 3 · Extração | Chama a API e grava a resposta **byte a byte** na landing |
# MAGIC | 4 · Conferência landing × API | Relê cada arquivo e compara com o que a API entregou |
# MAGIC | 5 · Carga na Bronze | Auto Loader (incremental): só arquivos novos entram na tabela |
# MAGIC | 6 · Conferência landing × Bronze | Cada arquivo da execução precisa estar inteiro na tabela |
# MAGIC
# MAGIC ### Tabelas e caminhos (derivados de `fonte`)
# MAGIC
# MAGIC | Fonte | Landing | Tabela | Checkpoint |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `bcb` | `landing/bcb/<indice>/ano=<ano>/extracao=<data>_<hora>.json` | `bronze.bcb_raw` | `checkpoints/bcb_raw` |
# MAGIC | `ipea` | `landing/ipea/<indice>/extracao=<data>_<hora>.json` | `bronze.ipea_raw` | `checkpoints/ipea_raw` |
# MAGIC
# MAGIC **Por que a data e a hora da extração no nome do arquivo:** o ano corrente muda todo dia (meses novos, valores revisados)
# MAGIC e pode mudar dentro do mesmo dia (o câmbio ganha a cotação do dia à tarde). O Auto Loader não relê um arquivo que já processou,
# MAGIC mesmo que ele seja sobrescrito. Com data e hora (UTC, `AAAA-MM-DD_HHMMSS`) no nome, cada execução gera um arquivo novo,
# MAGIC nenhum dado novo fica para trás e a Bronze guarda o histórico de cada extração.
# MAGIC A Silver decide qual valor vale para cada índice e data (o da extração mais recente, pela data e hora do nome do arquivo).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros
# MAGIC
# MAGIC | Widget | Valores | Padrão | Para que serve |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `catalogo` | nome do catálogo | `reajuste` | Permite outro catálogo em um ambiente de teste |
# MAGIC | `fonte` | `bcb` ou `ipea` | `bcb` | Define API, landing, tabela e checkpoint |
# MAGIC | `indice` | `todos` ou uma chave do catálogo (ex.: `ipca`) | `todos` | Permite reprocessar um único índice |
# MAGIC | `anos` | `recentes`, um ano (`2025`) ou um intervalo (`2016-2026`) | `recentes` | Janela de extração do Banco Central |
# MAGIC | `extrair` | `sim` ou `nao` | `sim` | `nao` pula as APIs e só carrega o que já está na landing |
# MAGIC
# MAGIC **`recentes` = ano corrente, mais o ano anterior em janeiro e fevereiro.** Índices mensais são publicados semanas depois
# MAGIC do mês de referência (o IPCA de dezembro sai em janeiro). Nos dois primeiros meses do ano, a extração diária também revisita
# MAGIC o ano anterior, para não perder esse fechamento; no resto do ano, só o corrente, para não recarregar à toa um ano já encerrado.
# MAGIC
# MAGIC **Na fonte `ipea`, o widget `anos` não se aplica:** a API devolve sempre a série completa.

# COMMAND ----------

import json
import os
import time
from datetime import date, datetime, timezone

import requests

dbutils.widgets.text("catalogo", "reajuste")
dbutils.widgets.dropdown("fonte", "bcb", ["bcb", "ipea"])
dbutils.widgets.text("indice", "todos")
dbutils.widgets.text("anos", "recentes")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

CATALOGO = dbutils.widgets.get("catalogo").strip()
FONTE    = dbutils.widgets.get("fonte")
INDICE   = dbutils.widgets.get("indice").strip().lower()
ANOS_TXT = dbutils.widgets.get("anos").strip().lower()
EXTRAIR  = dbutils.widgets.get("extrair") == "sim"

AGORA    = datetime.now(timezone.utc)                # o serverless roda em UTC; o nome do arquivo também
HOJE     = AGORA.date()
EXTRACAO = AGORA.strftime("%Y-%m-%d_%H%M%S")       # data e hora: cada execução grava um arquivo novo


def resolver_anos(texto):
    """'recentes' -> ano corrente (+ anterior em jan/fev); '2025' -> [2025]; '2016-2026' -> [2016, ..., 2026]."""
    if texto == "recentes":
        return [HOJE.year - 1, HOJE.year] if HOJE.month <= 2 else [HOJE.year]
    if "-" in texto:
        inicio, fim = (int(p) for p in texto.split("-"))
        return list(range(inicio, fim + 1))
    return [int(texto)]


ANOS = resolver_anos(ANOS_TXT)
assert all(2000 <= a <= HOJE.year for a in ANOS), f"Anos fora do intervalo aceito: {ANOS}"

LANDING    = f"/Volumes/{CATALOGO}/bronze/landing/{FONTE}"
TABELA     = f"{CATALOGO}.bronze.{FONTE}_raw"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/{FONTE}_raw"

print(f"fonte={FONTE}  indice={INDICE}  anos={ANOS if FONTE == 'bcb' else 'série completa'}  extrair={EXTRAIR}")
print(f"landing    {LANDING}\ntabela     {TABELA}\ncheckpoint {CHECKPOINT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Catálogo de índices
# MAGIC
# MAGIC A lista de índices fica em **`config/indices.json`**, versionada no Git. É a fonte única: a Bronze lê dali o que extrair,
# MAGIC e a Gold lê dali o catálogo de índices. Acrescentar um índice ao projeto é acrescentar uma linha nesse arquivo.
# MAGIC
# MAGIC O caminho é resolvido a partir da localização deste notebook, então funciona tanto no Git folder quanto na cópia publicada pelo bundle.

# COMMAND ----------

def raiz_do_projeto():
    """Pasta raiz do repositório, a partir do caminho deste notebook (…/notebooks/02_bronze)."""
    caminho_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    raiz = os.path.dirname(os.path.dirname(caminho_nb))
    return raiz if raiz.startswith("/Workspace") else f"/Workspace{raiz}"


with open(f"{raiz_do_projeto()}/config/indices.json", encoding="utf-8") as f:
    CATALOGO_INDICES = json.load(f)

selecionados = [c for c in CATALOGO_INDICES
                if c["fonte"] == FONTE and (INDICE == "todos" or c["chave"] == INDICE)]
assert selecionados, f"Nenhum índice da fonte '{FONTE}' com a chave '{INDICE}' em config/indices.json"

print(f"{len(selecionados)} índice(s): {', '.join(c['chave'] for c in selecionados)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Extração
# MAGIC
# MAGIC ### Regras de resposta
# MAGIC
# MAGIC | Resposta da API | Tratamento |
# MAGIC | --- | --- |
# MAGIC | `200` com registros | Grava a resposta **byte a byte** na landing |
# MAGIC | `304` sem corpo, `429` ou `5xx` | Nova tentativa com espera crescente (até 6 tentativas). O `304` sem corpo é uma instabilidade intermitente do servidor do Banco Central: a mesma consulta responde `200` minutos depois |
# MAGIC | `404` "Value(s) not found" no **ano corrente** | Ausência legítima (o ano ainda não tem dados publicados): registra e segue, sem arquivo |
# MAGIC | `404` em **ano passado** | Falha: um ano encerrado precisa ter dados |
# MAGIC | `304` persistente, `200` vazio ou qualquer outra resposta | **Falha.** Uma resposta vazia nunca é tratada como "zero registros" |
# MAGIC
# MAGIC **Janela de datas:** no ano corrente, `dataFinal` é a data de hoje, e não 31/12. A consulta pede só o período que já existe.
# MAGIC
# MAGIC **Por que gravar byte a byte:** a landing guarda exatamente o que a API entregou. Se uma regra da Silver mudar,
# MAGIC o reprocessamento parte do dado original, sem nova chamada à API.
# MAGIC
# MAGIC As falhas não interrompem a extração dos outros índices: cada fatia é tentada, e no fim a célula falha listando todas as que não deram certo.

# COMMAND ----------

URL_BCB  = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
URL_IPEA = "https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='{codigo}')"


class SemDadosAinda(Exception):
    """Janela sem dados publicados no ano corrente (ausência legítima)."""


def chamar(url, params=None, tentativas=6):
    """GET com novas tentativas para 304 (sem corpo, instabilidade do servidor), 429 e 5xx."""
    for i in range(tentativas):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code in (304, 429) or r.status_code >= 500:
            espera = min(2 ** i, 30)
            print(f"    {r.status_code}: nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        return r
    r.raise_for_status()
    return r


def gravar(destino, conteudo):
    """Grava bytes na landing (criando as pastas) e devolve o caminho."""
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(conteudo)
    return destino


def extrair_bcb(cfg, ano):
    """Uma consulta por índice e ano. Devolve (arquivo, registros)."""
    fim = min(date(ano, 12, 31), HOJE)   # no ano corrente, a janela termina hoje (sem datas futuras)
    params = {"formato": "json", "dataInicial": f"01/01/{ano}", "dataFinal": fim.strftime("%d/%m/%Y")}
    r = chamar(URL_BCB.format(codigo=cfg["codigo"]), params)

    if r.status_code == 404 and "Value(s) not found" in r.text:
        if ano == HOJE.year:
            raise SemDadosAinda(f"{cfg['chave']} {ano}: sem dados publicados ainda")
        raise RuntimeError(f"{cfg['chave']} {ano}: ano encerrado sem dados (404)")
    if r.status_code != 200 or not r.content:
        raise RuntimeError(f"{cfg['chave']} {ano}: resposta {r.status_code} sem corpo")

    registros = r.json()
    if not isinstance(registros, list) or not registros:
        raise RuntimeError(f"{cfg['chave']} {ano}: resposta 200 sem registros")

    destino = f"{LANDING}/{cfg['chave']}/ano={ano}/extracao={EXTRACAO}.json"
    return gravar(destino, r.content), len(registros)


def extrair_ipea(cfg):
    """A série completa a cada extração. Devolve (arquivo, registros)."""
    r = chamar(URL_IPEA.format(codigo=cfg["codigo"]))
    if r.status_code != 200 or not r.content:
        raise RuntimeError(f"{cfg['chave']}: resposta {r.status_code} sem corpo")

    registros = r.json().get("value") or []
    if not registros:
        raise RuntimeError(f"{cfg['chave']}: resposta 200 sem registros")

    destino = f"{LANDING}/{cfg['chave']}/extracao={EXTRACAO}.json"
    return gravar(destino, r.content), len(registros)


fatias = [(cfg, ano) for cfg in selecionados for ano in ANOS] if FONTE == "bcb" else [(cfg, None) for cfg in selecionados]
resultado = []

if EXTRAIR:
    for cfg, ano in fatias:
        fatia = f"{cfg['chave']} {ano}" if ano else cfg["chave"]
        try:
            arquivo, n = extrair_bcb(cfg, ano) if FONTE == "bcb" else extrair_ipea(cfg)
            resultado.append({"fatia": fatia, "situacao": "ok", "registros_api": n, "arquivo": arquivo})
        except SemDadosAinda as e:
            resultado.append({"fatia": fatia, "situacao": "sem dados ainda", "registros_api": 0, "arquivo": None})
            print(f"  {e}")
        except Exception as e:
            resultado.append({"fatia": fatia, "situacao": f"falha: {e}", "registros_api": None, "arquivo": None})
        time.sleep(0.3)

    display(spark.createDataFrame(resultado, "fatia string, situacao string, registros_api long, arquivo string"))

    falhas = [r["fatia"] for r in resultado if r["situacao"].startswith("falha")]
    assert not falhas, f"Extração com falha em {len(falhas)} fatia(s): {falhas}"
else:
    print("extrair = nao: nenhuma chamada às APIs; a carga usa apenas o que já está na landing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência landing × API
# MAGIC
# MAGIC Cada arquivo gravado nesta execução é relido do volume, e a quantidade de registros precisa ser igual à que a API entregou.
# MAGIC Isso confirma que a gravação não truncou nem corrompeu a resposta.

# COMMAND ----------

def contar_no_arquivo(caminho):
    with open(caminho, encoding="utf-8") as f:
        corpo = json.load(f)
    return len(corpo) if FONTE == "bcb" else len(corpo["value"])


gravados = [r for r in resultado if r["arquivo"]]
divergentes = []
for r in gravados:
    r["registros_arquivo"] = contar_no_arquivo(r["arquivo"])
    if r["registros_arquivo"] != r["registros_api"]:
        divergentes.append(r["fatia"])

if gravados:
    display(spark.createDataFrame([(r["fatia"], r["registros_api"], r["registros_arquivo"]) for r in gravados],
                                  "fatia string, registros_api long, registros_arquivo long"))
assert not divergentes, f"Arquivos divergentes da resposta da API: {divergentes}"
print(f"{len(gravados)} arquivo(s) conferido(s) contra a API.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Carga na Bronze (Auto Loader)
# MAGIC
# MAGIC O Auto Loader lê a pasta da fonte na landing e carrega **apenas os arquivos que ainda não processou**.
# MAGIC O controle fica no checkpoint da tabela; por isso cada tabela tem o seu checkpoint, e duas fontes nunca dividem um.
# MAGIC
# MAGIC | Opção | Valor | Motivo |
# MAGIC | --- | --- | --- |
# MAGIC | `multiLine` | `true` | Cada arquivo é um único documento JSON (um array no BCB, um objeto no Ipeadata) |
# MAGIC | `cloudFiles.inferColumnTypes` | `false` | A Bronze guarda os valores como texto, fiéis à origem. A conversão de tipos é responsabilidade da Silver |
# MAGIC | `trigger(availableNow=True)` | | Processa o que houver e termina, adequado a um Job agendado |
# MAGIC
# MAGIC **Colunas de linhagem acrescentadas:** `_arquivo` (caminho de origem, de onde a Silver extrai índice e data de extração) e `_carregado_em`.
# MAGIC
# MAGIC **Grão da Bronze:** no BCB, uma linha por registro da API (índice × data × extração). No Ipeadata, uma linha por arquivo,
# MAGIC com os registros no campo `value`. Como os tipos não são inferidos, esse campo fica gravado como **texto JSON**;
# MAGIC a Silver converte o texto em array (`from_json`) e abre um registro por linha (`explode`).

# COMMAND ----------

from pyspark.sql import functions as F

fluxo = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "json")
         .option("multiLine", "true")
         .option("cloudFiles.inferColumnTypes", "false")
         .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/_schema")
         .option("pathGlobFilter", "*.json")
         .load(LANDING)
         .withColumn("_arquivo", F.col("_metadata.file_path"))
         .withColumn("_carregado_em", F.current_timestamp()))

consulta = (fluxo.writeStream
            .option("checkpointLocation", CHECKPOINT)
            .trigger(availableNow=True)
            .toTable(TABELA))
consulta.awaitTermination()

spark.sql(f"COMMENT ON TABLE {TABELA} IS 'Cópia fiel das respostas da API ({FONTE}), uma linha por registro (bcb) ou por arquivo (ipea), com linhagem do arquivo de origem.'")
print(f"Carga concluída em {TABELA}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferência landing × Bronze
# MAGIC
# MAGIC Cada arquivo gravado nesta execução precisa estar **inteiro** na tabela: a quantidade de registros na Bronze, por arquivo,
# MAGIC tem de ser igual à da API. Em seguida, um resumo da tabela por índice.

# COMMAND ----------

from urllib.parse import unquote

bronze = spark.table(TABELA)
# bcb: uma linha por registro. ipea: o array "value" fica guardado como texto JSON (inferColumnTypes = false),
# então a contagem converte o texto para array só aqui, sem alterar o dado gravado.
registros = F.lit(1) if FONTE == "bcb" else F.size(F.from_json("value", "array<string>"))

# _metadata.file_path pode vir com prefixo "dbfs:" e com caracteres codificados (ex.: "=" como "%3D")
por_arquivo = {unquote(r["_arquivo"]).removeprefix("dbfs:"): r["n"]
               for r in bronze.groupBy("_arquivo").agg(F.sum(registros).alias("n")).collect()}

faltando = [(r["fatia"], r["registros_api"], por_arquivo.get(r["arquivo"], 0))
            for r in gravados if por_arquivo.get(r["arquivo"], 0) != r["registros_api"]]
assert not faltando, f"Arquivos incompletos na Bronze (fatia, API, Bronze): {faltando}"
print(f"{len(gravados)} arquivo(s) desta execução conferido(s) na Bronze.")

resumo = (bronze
          .withColumn("indice", F.regexp_extract("_arquivo", rf"/landing/{FONTE}/([^/]+)/", 1))
          .groupBy("indice")
          .agg(F.countDistinct("_arquivo").alias("arquivos"),
               F.sum(registros).alias("registros"),
               F.max("_carregado_em").alias("ultima_carga"))
          .orderBy("indice"))
display(resumo)
