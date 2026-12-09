# indices-reajuste-contratos

Base de índices de reajuste de contratos (IPCA, IGP-M, INCC, ICTI, dólar e outros) no Databricks Free Edition. O pipeline busca as séries nas APIs do **Banco Central (SGS)** e do **Ipeadata**, organiza tudo em camadas (landing, Bronze, Silver e Gold) e entrega tabelas prontas para o analista de Compras e Contratos responder: **qual índice encarece mais um contrato, em qualquer período que ele escolher?**

> **Contexto:** desafio técnico de Engenharia de Dados (nível Pleno) da EmpregaDados.
>
> **Status:** em construção. As seções marcadas com _(a preencher)_ são completadas camada por camada, com os números reais de cada execução.

---

## Sumário

- [A pergunta de negócio](#a-pergunta-de-negócio)
- [Fontes de dados](#fontes-de-dados)
- [Catálogo de índices](#catálogo-de-índices)
- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Pré-requisitos](#pré-requisitos)
- [Início rápido](#início-rápido)
- [Parâmetros](#parâmetros)
- [Camadas](#camadas)
- [Como o pipeline garante o que promete](#como-o-pipeline-garante-o-que-promete)
- [Resultados](#resultados)
- [Decisões e limitações conhecidas](#decisões-e-limitações-conhecidas)
- [Onde travei](#onde-travei)
- [Próximos passos](#próximos-passos)
- [Veja também](#veja-também)

---

## A pergunta de negócio

Todo contrato de serviço contínuo tem uma cláusula de reajuste, e ela aponta um índice: IPCA, IGP-M, INCC, ICTI... Na hora de preparar uma licitação ou analisar um contrato, o analista precisa saber:

1. **Quanto cada índice teria reajustado um contrato** no mês de aniversário (variação acumulada em 12 meses)?
2. **Quais índices mais encareceram** um contrato em cada ano, e quais oscilam mais?
3. **Quanto um índice variou entre duas datas quaisquer** que o analista escolher?

_(a preencher: a resposta, com os números da Gold)_

## Fontes de dados

| Fonte | API | Autenticação | Fatiamento |
| --- | --- | --- | --- |
| Banco Central (SGS) | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados` | Nenhuma | Índice × ano (séries diárias aceitam no máximo 10 anos por consulta) |
| Ipeadata | `https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='...')` | Nenhuma | Índice (a série vem inteira; o filtro de datas é ignorado) |

O comportamento real das duas APIs foi testado antes de qualquer construção, no notebook [`notebooks/00_contrato_apis.py`](notebooks/00_contrato_apis.py).

## Catálogo de índices

| Índice | Quem calcula | Fonte | Código | Periodicidade | Uso típico em contratos |
| --- | --- | --- | --- | --- | --- |
| IPCA | IBGE | BCB | 433 | Mensal | Índice geral; o mais comum em contratos de serviços |
| INPC | IBGE | BCB | 188 | Mensal | Contratos ligados a salário e mão de obra |
| IGP-M | FGV | BCB | 189 | Mensal | Aluguéis e contratos privados mais antigos |
| IGP-DI | FGV | BCB | 190 | Mensal | Contratos antigos do setor público e de infraestrutura |
| INCC-DI | FGV | BCB | 192 | Mensal | Obras e construção civil |
| IPC-Fipe | Fipe | BCB | 193 | Mensal | Contratos regionais (município de São Paulo) |
| Selic acumulada no mês | BCB | BCB | 4390 | Mensal | Custo do dinheiro; atualização de valores |
| Dólar (venda) | BCB | BCB | 1 | Diária | Compras importadas (ex.: peças aeronáuticas) |
| Euro (venda) | BCB | BCB | 21619 | Diária | Importação da Europa |
| ICTI | Ipea | Ipeadata | DIMAC12_ICTI2 | Mensal | Contratos de tecnologia da informação |

## Arquitetura

```mermaid
flowchart LR
    BCB[API Banco Central<br/>SGS] --> L[(landing<br/>JSON por índice e ano)]
    IPEA[API Ipeadata] --> L
    L --> B[Bronze<br/>cópia fiel, Auto Loader]
    B --> S[Silver<br/>contrato, MERGE, qualidade]
    S --> G[Gold<br/>catálogo, número-índice,<br/>variação 12 meses, comparativo]
    G --> A[Analista / painel]
```

_(a preencher: nomes finais das tabelas)_

## Estrutura do repositório

| Pasta ou arquivo | O que tem |
| --- | --- |
| `notebooks/00_contrato_apis.py` | Sondagem das APIs (não grava nada) |
| `notebooks/` | Notebooks da Bronze, da Silver e da Gold _(a preencher)_ |
| `resources/` | Definição do Job _(a preencher)_ |
| `databricks.yml` | Configuração do bundle _(a preencher)_ |

## Pré-requisitos

- Conta no **Databricks Free Edition**.
- **Databricks CLI** 0.218 ou mais nova, com um perfil configurado (`databricks auth login`).
- Nenhuma chave de API: as duas fontes são públicas.

## Início rápido

_(a preencher quando o bundle existir)_

```text
databricks bundle validate -p <perfil>
databricks bundle deploy -p <perfil>
databricks bundle run <job> -p <perfil>
```

## Parâmetros

_(a preencher: parâmetros do Job, das tarefas e widgets, com valor padrão e descrição)_

| Parâmetro | Onde | Padrão | Para que serve |
| --- | --- | --- | --- |
| | | | |

## Camadas

### Landing
_(a preencher: organização das pastas e conferência com a API)_

### Bronze
_(a preencher)_

### Silver
_(a preencher: schema, grão, chave, versão, decisão de escopo com contagens)_

### Qualidade
_(a preencher: as 3 regras, quantas linhas violaram cada uma e o que acontece com elas)_

### Gold
_(a preencher: cada tabela, a pergunta que responde e a conferência contra a Silver)_

## Como o pipeline garante o que promete

_(a preencher)_

- **Idempotência:** _(MERGE por chave com condição de versão; a segunda execução afeta 0 linhas)_
- **Conferências entre camadas:** _(landing × API, Bronze × Silver, Silver × Gold)_
- **Erro nunca vira zero:** _(uma resposta vazia da API é tratada como falha, não como "nenhum dado")_

## Resultados

_(a preencher: a resposta da pergunta de negócio, com números e o print do Job)_

## Decisões e limitações conhecidas

| Decisão | Motivo |
| --- | --- |
| Valores negativos são mantidos | Índice negativo é deflação, um dado válido |
| | |

**Fora da v1:** IST (Anatel, telecom), que não está em nenhuma das duas APIs; fórmulas paramétricas com IPA setorial da FGV, comuns em Óleo & Gás, cujos dados são pagos.

## Onde travei

_(a preencher)_

## Próximos passos

- **Ranking por uso:** quais índices os contratos públicos mais usam, e qual o mais comum em cada setor (TI, obras, serviços administrativos). A informação está nas cláusulas de reajuste dos contratos (PDFs do PNCP), então exige mineração de texto.
- **Painel AI/BI** no Databricks, consumindo a Gold e versionado no bundle.
- Mais índices: INCC-M, IST, índices setoriais.

## Veja também

- [compras-fab-pncp](https://github.com/LuisFernandoLFAM/compras-fab-pncp): pipeline das compras públicas da Força Aérea Brasileira (PNCP). Este projeto olha o outro lado do contrato: o reajuste.
- [lakehouse-sismico](https://github.com/LuisFernandoLFAM/lakehouse-sismico): pipeline de dados sísmicos (USGS e EMSC) no Databricks, com arquitetura medalhão e Job em bundle.

---

**Autor:** Luis Fernando Araujo Martins ([GitHub](https://github.com/LuisFernandoLFAM))
