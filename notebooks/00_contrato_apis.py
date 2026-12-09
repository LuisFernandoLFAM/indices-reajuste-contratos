# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Sondagem das APIs (contrato dos dados)
# MAGIC
# MAGIC **Projeto final:** base de índices de reajuste de contratos.
# MAGIC
# MAGIC ### Por que este notebook existe
# MAGIC
# MAGIC Antes de construir a landing, a Bronze e a Silver, precisamos saber **como as APIs se comportam de verdade**.
# MAGIC A documentação ajuda, mas não conta tudo. É a mesma ideia do `desafio2_00_contrato_emsc`: testar primeiro, decidir depois.
# MAGIC
# MAGIC Este notebook **não grava nada**. Ele só chama as APIs e mostra os resultados. Nenhuma tabela, nenhum arquivo.
# MAGIC
# MAGIC ### O que vamos confirmar
# MAGIC
# MAGIC | Teste | Pergunta | Por que importa |
# MAGIC | --- | --- | --- |
# MAGIC | A | Os 9 códigos do Banco Central respondem? | Um código errado traz o índice errado, sem dar erro |
# MAGIC | B | Como funciona o limite de 10 anos? | Decide como fatiar a extração (o widget da Bronze) |
# MAGIC | C | O ICTI está mesmo na API do Ipeadata? | Decide se o ICTI entra na v1 |
# MAGIC | D | Qual o formato das datas e dos valores? | Decide a conversão de tipos na Silver |
# MAGIC | E | Quantas linhas vamos ter? | Confere se cabe na cota da Free Edition |
# MAGIC | F | Que problemas reais os dados têm? | As 3 regras de qualidade da Silver saem daqui |
# MAGIC
# MAGIC ### Conceito: "contrato dos dados"
# MAGIC
# MAGIC O **contrato** é o que a API promete entregar: quais campos, em que formato, com que limites.
# MAGIC Exemplo simples: se a API promete `valor` como número e um dia manda `"0.39"` (texto), o seu código precisa saber disso **antes** de quebrar.
# MAGIC Por isso sondamos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O catálogo de índices
# MAGIC
# MAGIC Esta lista é o **catálogo da v1**: os 10 índices que combinamos.
# MAGIC Ele vai virar a tabela `dim_indices` na Gold. Por enquanto, é só um dicionário em Python.
# MAGIC
# MAGIC Cada índice tem:
# MAGIC - `fonte`: de qual API vem (`bcb` = Banco Central, `ipea` = Ipeadata).
# MAGIC - `codigo`: o código da série na API.
# MAGIC - `periodicidade`: `diaria` ou `mensal`. Isso muda a regra de extração (teste B).
# MAGIC - `uso_tipico`: em que tipo de contrato o índice costuma aparecer. É o que o analista lê quando um edital cita o índice.
# MAGIC
# MAGIC **Por que `INCC-DI` (código 192) e não `INCC-M` (código 7456)?** Os dois existem. Escolhemos o INCC-DI para a v1. O INCC-M pode entrar depois, se fizer falta.

# COMMAND ----------

INDICES = {
    "ipca":     {"fonte": "bcb",  "codigo": "433",           "nome": "IPCA",                    "instituto": "IBGE", "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Índice geral; o mais comum em contratos de serviços"},
    "inpc":     {"fonte": "bcb",  "codigo": "188",           "nome": "INPC",                    "instituto": "IBGE", "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Contratos ligados a salário e mão de obra"},
    "igpm":     {"fonte": "bcb",  "codigo": "189",           "nome": "IGP-M",                   "instituto": "FGV",  "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Aluguéis e contratos privados mais antigos"},
    "igpdi":    {"fonte": "bcb",  "codigo": "190",           "nome": "IGP-DI",                  "instituto": "FGV",  "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Contratos antigos do setor público e de infraestrutura"},
    "incc":     {"fonte": "bcb",  "codigo": "192",           "nome": "INCC-DI",                 "instituto": "FGV",  "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Obras e construção civil"},
    "ipcfipe":  {"fonte": "bcb",  "codigo": "193",           "nome": "IPC-Fipe",                "instituto": "Fipe", "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Contratos regionais (município de São Paulo)"},
    "selic":    {"fonte": "bcb",  "codigo": "4390",          "nome": "Selic acumulada no mês",  "instituto": "BCB",  "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Custo do dinheiro; atualização de valores"},
    "dolar":    {"fonte": "bcb",  "codigo": "1",             "nome": "Dólar (venda)",           "instituto": "BCB",  "periodicidade": "diaria", "unidade": "R$/US$", "uso_tipico": "Compras importadas (ex.: peças aeronáuticas)"},
    "euro":     {"fonte": "bcb",  "codigo": "21619",         "nome": "Euro (venda)",            "instituto": "BCB",  "periodicidade": "diaria", "unidade": "R$/EUR", "uso_tipico": "Importação da Europa"},
    "icti":     {"fonte": "ipea", "codigo": "DIMAC12_ICTI2", "nome": "ICTI",                    "instituto": "Ipea", "periodicidade": "mensal", "unidade": "% a.m.", "uso_tipico": "Contratos de tecnologia da informação (Portaria SGD nº 6.432/2018)"},
}

ANO_INICIO = 2016   # escopo proposto: 10 anos completos (2016 a 2025) + o ano corrente, parcial
print(f"{len(INDICES)} índices no catálogo")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Funções de chamada
# MAGIC
# MAGIC Duas funções, uma por API. As duas têm **novas tentativas** (retry), igual ao desafio 2:
# MAGIC se a API responder 429 (muitas chamadas) ou 5xx (erro do servidor), esperamos e tentamos de novo.
# MAGIC Um erro 4xx (pedido errado) não adianta repetir: a função para e mostra o erro.
# MAGIC
# MAGIC **Detalhe do Banco Central:** as datas vão no formato brasileiro `dd/MM/aaaa`. Exemplo: `01/01/2025`.
# MAGIC
# MAGIC **Detalhe do Ipeadata:** a série vem inteira numa chamada só. Não há datas no pedido (o teste C confirma isso).

# COMMAND ----------

import time
from datetime import date

import pandas as pd
import requests

URL_BCB  = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
URL_IPEA = "https://www.ipeadata.gov.br/api/odata4"


def chamar(url, params=None, tentativas=5):
    """GET com novas tentativas para 429 e 5xx. Devolve a resposta (requests.Response)."""
    for i in range(tentativas):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            espera = min(2 ** i, 30)
            print(f"  {r.status_code} em {url}; nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        return r
    r.raise_for_status()
    return r


def bcb(codigo, data_ini=None, data_fim=None):
    """Valores de uma série do SGS. Datas no formato dd/MM/aaaa."""
    params = {"formato": "json"}
    if data_ini:
        params["dataInicial"] = data_ini
    if data_fim:
        params["dataFinal"] = data_fim
    return chamar(URL_BCB.format(codigo=codigo), params)


def ipea_valores(codigo):
    """Valores de uma série do Ipeadata (a série inteira)."""
    return chamar(f"{URL_IPEA}/ValoresSerie(SERCODIGO='{codigo}')")


def ipea_metadados(codigo):
    """Metadados de uma série do Ipeadata (nome, unidade, data da última atualização)."""
    return chamar(f"{URL_IPEA}/Metadados('{codigo}')")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste A · Os códigos do Banco Central respondem?
# MAGIC
# MAGIC Pedimos os **2 últimos valores** de cada série (`/dados/ultimos/2`). É a chamada mais leve possível.
# MAGIC
# MAGIC **O que olhar no resultado:**
# MAGIC - Todas as linhas com `status = 200`.
# MAGIC - Os valores fazem sentido? Índices de preço ficam perto de 0 a 2 (% ao mês). Dólar e euro ficam perto de 5 a 7 (R$).
# MAGIC   Se o "IPCA" aparecer com 5,77, o código está errado: isso é cotação de dólar.
# MAGIC
# MAGIC **Atenção à ordem:** em algumas séries, o `/ultimos` devolve do mais novo para o mais velho. Não confie na ordem da resposta. Na Silver, a ordem vem sempre de um `ORDER BY` nosso.
# MAGIC
# MAGIC **Uma peculiaridade que achamos na sondagem:** para algumas séries (no teste, INPC e Selic), o `/ultimos` respondeu **`304 Not Modified` sem corpo**,
# MAGIC mesmo sem nenhum pedido condicional. É um comportamento do servidor do Banco Central. A consulta **com datas** funciona normalmente para essas séries.
# MAGIC Por isso, quando vier 304, a célula tenta de novo com uma janela de datas (coluna `via`).
# MAGIC
# MAGIC **Lição para a Bronze:** um 304 sem corpo **não** pode virar "zero linhas". Ele é uma falha, não um vazio.
# MAGIC Lembra da regra do seu `compras-fab-pncp`, "erro nunca vira zero"? É a mesma coisa. E a Bronze vai usar sempre consultas com datas.

# COMMAND ----------

linhas = []
for chave, cfg in INDICES.items():
    if cfg["fonte"] != "bcb":
        continue
    r = chamar(URL_BCB.format(codigo=cfg["codigo"]) + "/ultimos/2", {"formato": "json"})
    via, status_ultimos = "/ultimos/2", r.status_code
    if r.status_code == 304:
        # o /ultimos falhou sem corpo; tenta a consulta com datas (últimos ~4 meses)
        inicio = (pd.Timestamp.today() - pd.DateOffset(months=4)).replace(day=1)
        r = bcb(cfg["codigo"], inicio.strftime("%d/%m/%Y"), pd.Timestamp.today().strftime("%d/%m/%Y"))
        via = "datas (fallback)"
    corpo = r.json()[-2:] if r.status_code == 200 else r.text[:120]
    linhas.append({"indice": cfg["nome"], "codigo": cfg["codigo"], "status_ultimos": status_ultimos,
                   "via": via, "status": r.status_code, "ultimos_2": str(corpo)})
    time.sleep(0.5)

display(pd.DataFrame(linhas))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste B · O limite de 10 anos
# MAGIC
# MAGIC A documentação do Banco Central diz que uma consulta pode cobrir **no máximo 10 anos**.
# MAGIC Vamos ver o que acontece na prática, com uma série **diária** (dólar) e uma **mensal** (IPCA).
# MAGIC
# MAGIC | Chamada | O que esperamos |
# MAGIC | --- | --- |
# MAGIC | Dólar sem datas | Erro: série diária exige `dataInicial` |
# MAGIC | Dólar com 11 anos | Erro: janela maior que 10 anos |
# MAGIC | Dólar com 1 ano | Funciona |
# MAGIC | IPCA sem datas | Funciona? Se sim, a regra dos 10 anos vale só para séries diárias |
# MAGIC
# MAGIC **Por que isso importa:** decide o **fatiamento** da extração. Se as séries diárias precisam de janelas,
# MAGIC a forma mais simples é fatiar **por ano**: um arquivo por série e por ano. É o mesmo raciocínio do `ano` do desafio 2.

# COMMAND ----------

def resumo(r):
    try:
        corpo = r.json()
    except ValueError:
        return r.text[:150]
    if isinstance(corpo, list):
        return f"{len(corpo)} linhas, de {corpo[0]['data']} a {corpo[-1]['data']}" if corpo else "lista vazia"
    return str(corpo)[:200]

testes_b = [
    ("Dólar sem datas",   lambda: bcb("1")),
    ("Dólar com 11 anos", lambda: bcb("1", "01/01/2015", "31/12/2025")),
    ("Dólar com 1 ano",   lambda: bcb("1", "01/01/2025", "31/12/2025")),
    ("IPCA sem datas",    lambda: bcb("433")),
]

linhas = []
for nome, chamada in testes_b:
    r = chamada()
    linhas.append({"chamada": nome, "status": r.status_code, "resultado": resumo(r)})
    time.sleep(0.5)

display(pd.DataFrame(linhas))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste C · O ICTI está na API do Ipeadata?
# MAGIC
# MAGIC O ICTI não está no Banco Central. Ele é calculado pelo Ipea. O Ipeadata publica 3 versões dele:
# MAGIC
# MAGIC | Código | O que é | Vamos usar? |
# MAGIC | --- | --- | --- |
# MAGIC | `DIMAC12_ICTI2` | Taxa de variação mensal (% a.m.) | **Sim**: mesma unidade do IPCA e do IGP-M |
# MAGIC | `DIMAC12_ICTI1` | Variação em 12 meses | Não: nós calculamos isso na Gold |
# MAGIC | `DIMAC12_ICTI3` | Número-índice (dez/2012 = 100) | Não: também calculamos na Gold, igual para todos os índices |
# MAGIC
# MAGIC **Por que usar a variação mensal e calcular o resto?** Para tratar **todos os índices do mesmo jeito**.
# MAGIC Se cada um viesse num formato, a Gold teria um caso especial para cada índice.
# MAGIC
# MAGIC Também testamos se o filtro de datas (`$filter`) funciona. Se não funcionar, a série vem sempre inteira.
# MAGIC
# MAGIC **Fique de olho no `SERATUALIZACAO`:** é a data da última atualização da série. O Banco Central não tem esse campo.

# COMMAND ----------

meta = ipea_metadados("DIMAC12_ICTI2").json()["value"][0]
display(pd.DataFrame([{k: meta[k] for k in ["SERCODIGO", "SERNOME", "FNTSIGLA", "PERNOME", "UNINOME", "SERATUALIZACAO", "SERSTATUS"]}]))

r = ipea_valores("DIMAC12_ICTI2")
icti = r.json()["value"]
print(f"status {r.status_code}: {len(icti)} meses, de {icti[0]['VALDATA']} a {icti[-1]['VALDATA']}")

# O $filter funciona? Pedimos só 2025.
r_f = chamar(f"{URL_IPEA}/ValoresSerie(SERCODIGO='DIMAC12_ICTI2')",
             {"$filter": "VALDATA ge 2025-01-01T00:00:00-03:00 and VALDATA lt 2026-01-01T00:00:00-03:00"})
print(f"com $filter de 2025: {len(r_f.json()['value'])} meses (se vier tudo de novo, o filtro é ignorado)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste D · O formato das datas e dos valores
# MAGIC
# MAGIC As duas APIs entregam a **mesma informação em formatos diferentes**. A Silver vai precisar converter as duas para o mesmo tipo.
# MAGIC
# MAGIC **O que olhar:**
# MAGIC - **Banco Central:** `data` é texto `dd/MM/aaaa`, e `valor` é **texto** (com ponto decimal). Os dois precisam de conversão.
# MAGIC - **Ipeadata:** `VALDATA` vem com **fuso horário** no fim (`-02:00` ou `-03:00`). O `-02:00` aparece nos meses do antigo **horário de verão**.
# MAGIC   Se converter para timestamp em UTC e depois para data, o dia continua certo (meia-noite em -02:00 é 02:00 em UTC, no mesmo dia).
# MAGIC   Mesmo assim, o jeito mais seguro é pegar só os 10 primeiros caracteres (`2013-01-01`). Assim o fuso nunca atrapalha.
# MAGIC - **Ipeadata:** `VALVALOR` já vem como **número**.
# MAGIC
# MAGIC Este é o tipo de detalhe que vira uma linha do README: *"datas do Ipeadata vêm com fuso; usamos só a parte da data"*.

# COMMAND ----------

amostra_bcb = bcb("433", "01/01/2025", "31/03/2025").json()
print("Banco Central (IPCA):", amostra_bcb[:2])
print("  tipo de 'data':", type(amostra_bcb[0]["data"]).__name__, "| tipo de 'valor':", type(amostra_bcb[0]["valor"]).__name__)

print("\nIpeadata (ICTI):", icti[:1])
print("  tipo de 'VALDATA':", type(icti[0]["VALDATA"]).__name__, "| tipo de 'VALVALOR':", type(icti[0]["VALVALOR"]).__name__)

fusos = pd.Series([v["VALDATA"][-6:] for v in icti]).value_counts()
print("\nFusos que aparecem no VALDATA do ICTI:")
print(fusos.to_string())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste E · Quantas linhas vamos ter?
# MAGIC
# MAGIC Agora baixamos **o escopo proposto inteiro** (de 2016 até hoje) para cada índice, só em memória:
# MAGIC - séries **mensais** do Banco Central: uma chamada com a janela toda (o teste B mostra se pode);
# MAGIC - séries **diárias**: uma chamada **por ano** (a regra dos 10 anos);
# MAGIC - ICTI: uma chamada (a série vem inteira), e filtramos de 2016 em diante.
# MAGIC
# MAGIC **O que olhar:** o total de linhas e o número de chamadas. Milhares de linhas cabem com folga na Free Edition. Milhões, não.
# MAGIC
# MAGIC Guardamos tudo num DataFrame do pandas, `dados`, para usar no teste F.
# MAGIC
# MAGIC **Cuidado com as datas (aprendemos isso testando este notebook):** o Banco Central manda `01/02/2016` e o Ipeadata manda `2016-02-01`.
# MAGIC Na primeira versão, convertemos as duas juntas, com uma regra de "dia primeiro". Resultado: `2016-02-01` virou **2 de janeiro**, e o ICTI pareceu ter 110 meses faltando.
# MAGIC Não deu erro nenhum: o dado só ficou errado, em silêncio.
# MAGIC A correção é converter **cada fonte com o seu formato explícito**, logo na entrada. Na Silver vamos fazer o mesmo, com `to_date(data, 'dd/MM/yyyy')` para o Banco Central.

# COMMAND ----------

from datetime import datetime

hoje = date.today()
anos = list(range(ANO_INICIO, hoje.year + 1))
registros, chamadas = [], 0


def iso_bcb(texto):
    """'01/02/2016' (dd/MM/aaaa) -> '2016-02-01'."""
    return datetime.strptime(texto, "%d/%m/%Y").date().isoformat()


for chave, cfg in INDICES.items():
    if cfg["fonte"] == "ipea":
        corpo = ipea_valores(cfg["codigo"]).json()["value"]
        chamadas += 1
        registros += [{"indice": chave, "data": v["VALDATA"][:10], "valor_texto": v["VALVALOR"]}
                      for v in corpo if v["VALDATA"][:4] >= str(ANO_INICIO)]
    elif cfg["periodicidade"] == "mensal":
        corpo = bcb(cfg["codigo"], f"01/01/{ANO_INICIO}", hoje.strftime("%d/%m/%Y")).json()
        chamadas += 1
        registros += [{"indice": chave, "data": iso_bcb(v["data"]), "valor_texto": v["valor"]} for v in corpo]
    else:
        for ano in anos:
            corpo = bcb(cfg["codigo"], f"01/01/{ano}", f"31/12/{ano}").json()
            chamadas += 1
            registros += [{"indice": chave, "data": iso_bcb(v["data"]), "valor_texto": v["valor"]} for v in corpo]
            time.sleep(0.3)
    time.sleep(0.5)

dados = pd.DataFrame(registros)
print(f"{chamadas} chamadas, {len(dados):,} linhas no total".replace(",", "."))
display(dados.groupby("indice").agg(linhas=("data", "size"), primeira=("data", "first"), ultima=("data", "last")).reset_index())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste F · Que problemas reais os dados têm?
# MAGIC
# MAGIC O professor pediu **3 regras de qualidade baseadas nos dados reais, não em palpites**. Então primeiro olhamos os dados.
# MAGIC
# MAGIC Vamos medir 5 candidatos a regra:
# MAGIC
# MAGIC | # | Candidato | Como medir |
# MAGIC | --- | --- | --- |
# MAGIC | F1 | Valor vazio ou que não vira número | Tentar converter `valor_texto` para número |
# MAGIC | F2 | Data repetida no mesmo índice | Contar pares (índice, data) duplicados |
# MAGIC | F3 | Mês faltando numa série mensal | Comparar os meses que chegaram com os meses esperados |
# MAGIC | F4 | Valores negativos | Contar por índice |
# MAGIC | F5 | Mês corrente ainda aberto | Ver se alguma série mensal já tem o mês atual |
# MAGIC
# MAGIC **Lembra da profundidade negativa da aula 3?** Lá, profundidade negativa era dado **válido** (evento acima do nível do mar).
# MAGIC Aqui é igual: **índice negativo é deflação**, um dado válido. Se o F4 achar negativos, isso **não** vira regra de descarte.
# MAGIC Vira uma linha no README explicando por que mantemos.

# COMMAND ----------

dados["valor"] = pd.to_numeric(dados["valor_texto"], errors="coerce")
dados["data_dt"] = pd.to_datetime(dados["data"], format="%Y-%m-%d")   # todas já em ISO (teste E)

# F1: valor que não vira número
f1 = dados[dados["valor"].isna()]
print(f"F1 · valor vazio ou não numérico: {len(f1)} linhas")
if len(f1):
    display(f1.head(20))

# F2: (indice, data) repetido
f2 = dados[dados.duplicated(["indice", "data_dt"], keep=False)]
print(f"F2 · data repetida no mesmo índice: {len(f2)} linhas")
if len(f2):
    display(f2.sort_values(["indice", "data_dt"]).head(20))

# F3: meses faltando nas séries mensais (de jan/ANO_INICIO até o último mês que cada série tem)
mensais = [k for k, c in INDICES.items() if c["periodicidade"] == "mensal"]
faltas = []
for k in mensais:
    meses = dados.loc[dados["indice"] == k, "data_dt"].dt.to_period("M")
    esperados = pd.period_range(f"{ANO_INICIO}-01", meses.max(), freq="M")
    faltando = sorted(set(esperados) - set(meses))
    faltas.append({"indice": k, "ultimo_mes": str(meses.max()), "meses_faltando": len(faltando), "quais": ", ".join(map(str, faltando[:6]))})
print("F3 · meses faltando nas séries mensais:")
display(pd.DataFrame(faltas))

# F4: negativos por índice
f4 = dados[dados["valor"] < 0].groupby("indice").size().rename("negativos").reset_index()
print("F4 · valores negativos por índice (deflação: dado válido):")
display(f4)

# F5: série mensal que já tem o mês corrente (valor ainda vai mudar até o fim do mês)
mes_atual = pd.Period(hoje, freq="M")
f5 = dados[(dados["indice"].isin(mensais)) & (dados["data_dt"].dt.to_period("M") == mes_atual)]
print(f"F5 · séries mensais com o mês corrente ({mes_atual}) já presente: {len(f5)} linhas")
if len(f5):
    display(f5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusões (preencher depois de rodar)
# MAGIC
# MAGIC Depois de rodar, anote aqui o que cada teste mostrou. Essas respostas viram as decisões do README.
# MAGIC
# MAGIC | Teste | Resultado | Decisão |
# MAGIC | --- | --- | --- |
# MAGIC | A | | |
# MAGIC | B | | |
# MAGIC | C | | |
# MAGIC | D | | |
# MAGIC | E | | |
# MAGIC | F | | |
# MAGIC
# MAGIC **Próximo passo:** com essas respostas, criamos o repositório, o catálogo e a landing.
