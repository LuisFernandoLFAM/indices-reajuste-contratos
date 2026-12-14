"""Lógica pura do pipeline de índices de reajuste (sem Spark e sem Databricks).

Os notebooks 02_bronze e 03_silver importam daqui; os testes em tests/ cobrem cada função.
Nada neste módulo lê widgets, grava arquivos ou chama o Spark: tudo o que depende do ambiente
(data de hoje, função de GET, espera) chega por parâmetro, para poder ser testado.
"""

import re
import time
from datetime import date, datetime
from urllib.parse import unquote

# Expressões regulares aplicadas ao caminho do arquivo (_arquivo) dentro de textos SQL.
# [0-9] e não \d: a barra invertida é removida dentro do texto SQL do Spark.
RE_INDICE = r"/landing/(?:bcb|ipea)/([^/]+)/"
RE_EXTRACAO = r"extracao(?:=|%3D)([0-9]{4}-[0-9]{2}-[0-9]{2})"
# Versão completa (data e hora). Arquivos antigos só têm a data; como texto, "2026-12-10" < "2026-12-10_174012",
# então a comparação continua correta entre os dois formatos.
RE_VERSAO = r"extracao(?:=|%3D)([0-9]{4}-[0-9]{2}-[0-9]{2}(?:_[0-9]{6})?)"

TENTATIVAS = 6
ESPERA_MAXIMA = 30


class SemDadosAinda(Exception):
    """Janela sem dados publicados no ano corrente (ausência legítima)."""


# ---------------------------------------------------------------- parâmetros


def resolver_anos(texto, hoje):
    """'recentes' -> ano corrente (+ anterior em jan/fev); '2025' -> [2025]; '2016-2026' -> [2016, ..., 2026]."""
    texto = texto.strip().lower()
    if texto == "recentes":
        return [hoje.year - 1, hoje.year] if hoje.month <= 2 else [hoje.year]
    if "-" in texto:
        inicio, fim = (int(p) for p in texto.split("-"))
        return list(range(inicio, fim + 1))
    return [int(texto)]


def nome_extracao(agora: datetime):
    """Data e hora da extração no nome do arquivo: cada execução grava um arquivo novo."""
    return agora.strftime("%Y-%m-%d_%H%M%S")


# ---------------------------------------------------------------- chamadas às APIs


def janela_bcb(ano, hoje: date):
    """Parâmetros da consulta ao Banco Central: no ano corrente, a janela termina hoje (sem datas futuras)."""
    fim = min(date(ano, 12, 31), hoje)
    return {"formato": "json", "dataInicial": f"01/01/{ano}", "dataFinal": fim.strftime("%d/%m/%Y")}


def precisa_nova_tentativa(status):
    """304 sem corpo (instabilidade do Banco Central), 429 e 5xx merecem nova tentativa."""
    return status in (304, 429) or status >= 500


def espera_da_tentativa(numero):
    """Espera crescente entre tentativas: 1, 2, 4, 8, 16 e no máximo 30 segundos."""
    return min(2**numero, ESPERA_MAXIMA)


def chamar(url, params=None, tentativas=TENTATIVAS, get=None, dormir=time.sleep, avisar=print):
    """GET com novas tentativas. Esgotadas as tentativas, 429 e 5xx viram exceção; 304 volta para quem chamou."""
    if get is None:
        import requests

        get = requests.get
    r = None
    for i in range(tentativas):
        r = get(url, params=params, timeout=60)
        if precisa_nova_tentativa(r.status_code):
            espera = espera_da_tentativa(i)
            avisar(f"    {r.status_code}: nova tentativa em {espera}s")
            dormir(espera)
            continue
        return r
    r.raise_for_status()
    return r


def registros_bcb(r, chave, ano, ano_corrente):
    """Registros de uma resposta do Banco Central. Resposta vazia nunca vira "zero registros"."""
    if r.status_code == 404 and "Value(s) not found" in r.text:
        if ano == ano_corrente:
            raise SemDadosAinda(f"{chave} {ano}: sem dados publicados ainda")
        raise RuntimeError(f"{chave} {ano}: ano encerrado sem dados (404)")
    if r.status_code != 200 or not r.content:
        raise RuntimeError(f"{chave} {ano}: resposta {r.status_code} sem corpo")
    registros = r.json()
    if not isinstance(registros, list) or not registros:
        raise RuntimeError(f"{chave} {ano}: resposta 200 sem registros")
    return registros


def registros_ipea(r, chave):
    """Registros de uma resposta do Ipeadata (a série completa, no campo "value")."""
    if r.status_code != 200 or not r.content:
        raise RuntimeError(f"{chave}: resposta {r.status_code} sem corpo")
    registros = r.json().get("value") or []
    if not registros:
        raise RuntimeError(f"{chave}: resposta 200 sem registros")
    return registros


# ---------------------------------------------------------------- landing e Bronze


def caminho_landing(landing, chave, extracao, ano=None):
    """bcb: <landing>/<indice>/ano=<ano>/extracao=<...>.json · ipea: <landing>/<indice>/extracao=<...>.json"""
    pasta = f"{landing}/{chave}/ano={ano}" if ano is not None else f"{landing}/{chave}"
    return f"{pasta}/extracao={extracao}.json"


def contar_registros(corpo, fonte):
    """Registros de um arquivo da landing: um array no Banco Central, o campo "value" no Ipeadata."""
    return len(corpo) if fonte == "bcb" else len(corpo["value"])


def filtro_incremental(marca):
    """Filtro SQL da leitura incremental da Bronze.

    marca: último _carregado_em já processado pela Silver, como texto "AAAA-MM-DD HH:MM:SS[.ffffff]",
    ou None (primeira carga ou reprocessamento), quando a Bronze inteira é lida.
    """
    if marca is None:
        return "true"
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?", marca):
        raise ValueError(f"marca de carga inválida: {marca!r}")
    return f"_carregado_em > TIMESTAMP'{marca}'"


def caminho_normalizado(caminho):
    """_metadata.file_path pode vir com prefixo "dbfs:" e com "=" codificado como "%3D"."""
    return unquote(caminho).removeprefix("dbfs:")
