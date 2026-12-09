# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Sondagem das APIs (contrato dos dados)
# MAGIC
# MAGIC **Projeto:** base de índices de reajuste de contratos.
# MAGIC
# MAGIC ### Objetivo
# MAGIC
# MAGIC Confirmar **como as APIs se comportam na prática** antes de construir a landing, a Bronze e a Silver.
# MAGIC A documentação descreve o contrato esperado; esta sondagem confirma o contrato real e registra as diferenças.
# MAGIC
# MAGIC Este notebook **não grava nada**: nenhuma tabela e nenhum arquivo. Ele apenas chama as APIs e mostra os resultados.
# MAGIC
# MAGIC ### Testes
# MAGIC
# MAGIC | Teste | Pergunta | Impacto no desenho |
# MAGIC | --- | --- | --- |
# MAGIC | A | Os 9 códigos do Banco Central respondem com valores coerentes? | Um código errado traz o índice errado, sem gerar erro |
# MAGIC | B | Como funciona o limite de 10 anos por consulta? | Define o fatiamento da extração (os parâmetros da Bronze) |
# MAGIC | C | O ICTI está disponível na API do Ipeadata? | Define se o ICTI entra na primeira versão |
# MAGIC | D | Qual o formato das datas e dos valores? | Define a conversão de tipos na Silver |
# MAGIC | E | Qual o volume esperado? | Confirma que o volume cabe na capacidade do ambiente |
# MAGIC | F | Que problemas reais os dados apresentam? | Base para as regras de qualidade da Silver |
# MAGIC
# MAGIC ### Contrato dos dados
# MAGIC
# MAGIC O **contrato** é o que a API entrega: quais campos, em que formato e com quais limites.
# MAGIC Por exemplo: se o campo `valor` chega como texto (`"0.39"`) e não como número, a conversão precisa estar prevista no pipeline, e não ser descoberta numa falha.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Catálogo de índices
# MAGIC
# MAGIC Os 10 índices da primeira versão. Este dicionário é a origem da futura tabela de catálogo (dimensão de índices) na Gold.
# MAGIC
# MAGIC | Campo | Significado |
# MAGIC | --- | --- |
# MAGIC | `fonte` | API de origem: `bcb` (Banco Central, SGS) ou `ipea` (Ipeadata) |
# MAGIC | `codigo` | Código da série na API |
# MAGIC | `periodicidade` | `diaria` ou `mensal`. Muda a regra de extração (teste B) |
# MAGIC | `uso_tipico` | Tipo de contrato em que o índice costuma aparecer. Apoia o analista quando um edital cita o índice |
# MAGIC
# MAGIC **INCC-DI (192) ou INCC-M (7456):** as duas séries existem. A primeira versão usa o INCC-DI; o INCC-M fica como evolução.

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
# MAGIC Uma função genérica de chamada, com **novas tentativas** (retry), e uma função por API:
# MAGIC - respostas 429 (excesso de chamadas) ou 5xx (erro do servidor): espera crescente e nova tentativa;
# MAGIC - respostas 4xx (pedido inválido): sem nova tentativa, porque repetir não resolve.
# MAGIC
# MAGIC **Banco Central:** datas no formato `dd/MM/aaaa` (exemplo: `01/01/2025`).
# MAGIC
# MAGIC **Ipeadata:** a série completa vem em uma chamada, sem datas no pedido (confirmado no teste C).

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
# MAGIC Consulta dos **2 últimos valores** de cada série (`/dados/ultimos/2`), a chamada mais leve disponível.
# MAGIC
# MAGIC **Critério de leitura:**
# MAGIC - todas as linhas com `status = 200`;
# MAGIC - valores coerentes com a unidade: índices de preço entre cerca de -2 e +2 (% ao mês); dólar e euro entre cerca de 5 e 7 (R$).
# MAGIC   Um "IPCA" de 5,77 indicaria código trocado (esse é o valor de uma cotação de dólar).
# MAGIC
# MAGIC **Ordem da resposta:** em algumas séries, o `/ultimos` devolve do mais recente para o mais antigo. A ordem nunca é premissa: na Silver, ela vem sempre de um `ORDER BY`.
# MAGIC
# MAGIC **Comportamento observado:** em parte das chamadas, o `/ultimos` respondeu **`304 Not Modified` sem corpo**, sem nenhum pedido condicional
# MAGIC (IPCA, INPC e Selic, variando entre execuções). A consulta **com datas** respondeu normalmente para as mesmas séries.
# MAGIC Por isso, diante de um 304, a célula repete a consulta com uma janela de datas (coluna `via`).
# MAGIC
# MAGIC **Consequência para a Bronze:** uma resposta sem corpo é **falha**, nunca "zero linhas". A extração usa sempre consultas com datas.

# COMMAND ----------

linhas = []
for chave, cfg in INDICES.items():
    if cfg["fonte"] != "bcb":
        continue
    r = chamar(URL_BCB.format(codigo=cfg["codigo"]) + "/ultimos/2", {"formato": "json"})
    via, status_ultimos = "/ultimos/2", r.status_code
    if r.status_code == 304:
        # o /ultimos falhou sem corpo; repete a consulta com datas (últimos ~4 meses)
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
# MAGIC A documentação do Banco Central limita cada consulta a **10 anos**. O teste usa uma série **diária** (dólar) e uma **mensal** (IPCA).
# MAGIC
# MAGIC | Chamada | Resultado esperado |
# MAGIC | --- | --- |
# MAGIC | Dólar sem datas | Erro: série diária exige `dataInicial` |
# MAGIC | Dólar com 11 anos | Erro: janela maior que 10 anos |
# MAGIC | Dólar com 1 ano | Sucesso |
# MAGIC | IPCA sem datas | A confirmar: se funcionar, o limite vale só para séries diárias |
# MAGIC
# MAGIC **Impacto:** se as séries diárias exigem janelas, o fatiamento mais simples é **por ano**: um arquivo por índice e por ano.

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
# MAGIC ## Teste C · O ICTI na API do Ipeadata
# MAGIC
# MAGIC O ICTI não é publicado pelo Banco Central; ele é calculado pelo Ipea. O Ipeadata publica três versões:
# MAGIC
# MAGIC | Código | Conteúdo | Uso no projeto |
# MAGIC | --- | --- | --- |
# MAGIC | `DIMAC12_ICTI2` | Taxa de variação mensal (% a.m.) | **Sim**: mesma unidade do IPCA e do IGP-M |
# MAGIC | `DIMAC12_ICTI1` | Variação em 12 meses | Não: calculada na Gold |
# MAGIC | `DIMAC12_ICTI3` | Número-índice (dez/2012 = 100) | Não: calculado na Gold, com a mesma regra para todos os índices |
# MAGIC
# MAGIC **Motivo:** tratar **todos os índices do mesmo jeito**. Com uma única unidade de entrada, a Gold não precisa de casos especiais por índice.
# MAGIC
# MAGIC O teste também verifica se o filtro de datas (`$filter`) é aplicado e registra o campo `SERATUALIZACAO` (data da última atualização da série), que o Banco Central não oferece.

# COMMAND ----------

meta = ipea_metadados("DIMAC12_ICTI2").json()["value"][0]
display(pd.DataFrame([{k: meta[k] for k in ["SERCODIGO", "SERNOME", "FNTSIGLA", "PERNOME", "UNINOME", "SERATUALIZACAO", "SERSTATUS"]}]))

r = ipea_valores("DIMAC12_ICTI2")
icti = r.json()["value"]
print(f"status {r.status_code}: {len(icti)} meses, de {icti[0]['VALDATA']} a {icti[-1]['VALDATA']}")

# O $filter é aplicado? Pedimos só 2025.
r_f = chamar(f"{URL_IPEA}/ValoresSerie(SERCODIGO='DIMAC12_ICTI2')",
             {"$filter": "VALDATA ge 2025-01-01T00:00:00-03:00 and VALDATA lt 2026-01-01T00:00:00-03:00"})
print(f"com $filter de 2025: {len(r_f.json()['value'])} meses (se vier a série inteira, o filtro é ignorado)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Teste D · Formato das datas e dos valores
# MAGIC
# MAGIC As duas APIs entregam a mesma informação em formatos diferentes. A Silver converte ambas para os mesmos tipos.
# MAGIC
# MAGIC **Critério de leitura:**
# MAGIC - **Banco Central:** `data` em texto `dd/MM/aaaa` e `valor` em **texto** (ponto decimal). Os dois exigem conversão.
# MAGIC - **Ipeadata:** `VALDATA` com **fuso horário** (`-02:00` ou `-03:00`). O `-02:00` corresponde aos meses do antigo horário de verão.
# MAGIC   A conversão para timestamp em UTC preserva o dia (meia-noite em -02:00 equivale a 02:00 UTC do mesmo dia),
# MAGIC   mas a forma mais segura é usar apenas os 10 primeiros caracteres (`2013-01-01`), o que elimina o fuso da equação.
# MAGIC - **Ipeadata:** `VALVALOR` já vem como **número**.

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
# MAGIC ## Teste E · Volume esperado
# MAGIC
# MAGIC Extração completa do escopo proposto (2016 até hoje), apenas em memória:
# MAGIC - séries **mensais** do Banco Central: uma chamada com a janela inteira (permitido, conforme o teste B);
# MAGIC - séries **diárias**: uma chamada **por ano** (limite de 10 anos);
# MAGIC - ICTI: uma chamada (série completa), com filtro de 2016 em diante aplicado no código.
# MAGIC
# MAGIC **Critério de leitura:** total de linhas e de chamadas. O resultado fica no DataFrame `dados`, usado no teste F.
# MAGIC
# MAGIC **Conversão de datas por fonte:** as datas chegam como `01/02/2016` (Banco Central) e `2016-02-01` (Ipeadata).
# MAGIC Converter as duas com uma única regra de "dia primeiro" transforma `2016-02-01` em 2 de janeiro, sem gerar erro:
# MAGIC o ICTI aparentaria ter 110 meses faltando. Por isso cada fonte é convertida com o **seu formato explícito**, logo na entrada.
# MAGIC Na Silver, a mesma regra vale com `to_date(data, 'dd/MM/yyyy')` para o Banco Central.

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
# MAGIC ## Teste F · Problemas reais nos dados
# MAGIC
# MAGIC As regras de qualidade da Silver precisam partir do comportamento real dos dados, não de suposições. Por isso, primeiro medimos.
# MAGIC
# MAGIC | # | Candidato | Medição |
# MAGIC | --- | --- | --- |
# MAGIC | F1 | Valor vazio ou não numérico | Conversão de `valor_texto` para número |
# MAGIC | F2 | Data repetida no mesmo índice | Pares (índice, data) duplicados |
# MAGIC | F3 | Mês faltando em série mensal | Meses recebidos contra meses esperados |
# MAGIC | F4 | Valores negativos | Contagem por índice |
# MAGIC | F5 | Mês corrente ainda aberto | Séries mensais que já trazem o mês atual |
# MAGIC
# MAGIC **Valores negativos:** um índice de preços negativo representa **deflação**, um dado válido.
# MAGIC Se o F4 encontrar negativos, eles **não** viram regra de descarte; a decisão de mantê-los é documentada.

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

# F3: meses faltando nas séries mensais (de jan/ANO_INICIO até o último mês de cada série)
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

# F5: série mensal que já traz o mês corrente (valor ainda muda até o fim do mês)
mes_atual = pd.Period(hoje, freq="M")
f5 = dados[(dados["indice"].isin(mensais)) & (dados["data_dt"].dt.to_period("M") == mes_atual)]
print(f"F5 · séries mensais com o mês corrente ({mes_atual}) já presente: {len(f5)} linhas")
if len(f5):
    display(f5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusões
# MAGIC
# MAGIC Resultados da execução de 09/12/2026 no Databricks (serverless).
# MAGIC
# MAGIC | Teste | Resultado | Decisão |
# MAGIC | --- | --- | --- |
# MAGIC | A | Os 9 códigos responderam com valores coerentes. O `/ultimos` devolveu `304` sem corpo para IPCA, INPC e Selic; a consulta com datas funcionou | A extração usa sempre consulta com datas. Resposta sem corpo é tratada como falha |
# MAGIC | B | Série diária sem datas ou com 11 anos: erro `406`. Com 1 ano: 252 linhas. Série mensal sem datas: histórico completo (IPCA desde 1980, 562 meses) | Fatiamento por **índice × ano** para todas as séries do Banco Central |
# MAGIC | C | ICTI disponível: 166 meses (jan/2013 a out/2026), com `SERATUALIZACAO`. O `$filter` é ignorado | O ICTI entra na primeira versão. Na fonte `ipea`, um arquivo por extração com a série completa; o recorte de período acontece na Silver |
# MAGIC | D | Banco Central: data `dd/MM/aaaa` e valor em texto. Ipeadata: valor numérico e data com fuso (141 meses em `-03:00`, 25 em `-02:00`) | Conversão explícita na Silver, com um formato por fonte |
# MAGIC | E | 30 chamadas e cerca de 6.500 linhas (2016 até dez/2026) | Volume pequeno; o fatiamento por ano eleva o total para cerca de 100 chamadas, ainda leves |
# MAGIC | F | F1, F2 e F3: 0 ocorrências. F4: negativos em 7 índices (IGP-DI 34, IGP-M 33, INPC 16, IPC-Fipe 14, IPCA 13, ICTI 10, INCC 1). F5: Selic de dez/2026 já presente (0,31%), mês ainda aberto. Último mês disponível varia: IPCA, INPC e ICTI até out/2026; IGP-M, IGP-DI, INCC e IPC-Fipe até nov/2026 | Base para as regras de qualidade, documentadas no notebook da Silver. Negativos são mantidos (deflação) |
