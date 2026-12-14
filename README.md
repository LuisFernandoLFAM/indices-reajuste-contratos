# Índices de Reajuste de Contratos

[![Validar repositório](https://github.com/LuisFernandoLFAM/indices-reajuste-contratos/actions/workflows/validar.yml/badge.svg)](https://github.com/LuisFernandoLFAM/indices-reajuste-contratos/actions/workflows/validar.yml)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-00ADD4)
![PySpark](https://img.shields.io/badge/Python-PySpark-3776AB?logo=python&logoColor=white)
![Spark SQL](https://img.shields.io/badge/SQL-Spark%20SQL-E25A1C?logo=apachespark&logoColor=white)
![GitHub Pages](https://img.shields.io/badge/GitHub%20Pages-Chart.js-222222?logo=githubpages&logoColor=white)
[![Licença MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-green)](LICENSE)

Pipeline no Databricks Free Edition que busca 10 índices de reajuste de contratos (IPCA, IGP-M, INCC, ICTI, câmbio e outros) nas APIs públicas do **Banco Central (SGS)** e do **Ipeadata**, organiza tudo em camadas (landing, Bronze, Silver e Gold) e responde, para quem contrata e para quem fornece: **qual índice encarece mais um contrato, em qualquer período?**

**Calculadora de reajuste:** [luisfernandolfam.github.io/indices-reajuste-contratos](https://luisfernandolfam.github.io/indices-reajuste-contratos/) (compara até 4 índices ou monta a fórmula paramétrica do edital, com os dados da Gold).

![Calculadora comparando IPCA, IGP-M, INCC-DI e ICTI em 12 meses](docs/evidencias/05_calculadora_comparar_4_indices.jpg)

## 🎯 A pergunta e a resposta

Contratos com mais de um ano têm uma cláusula de reajuste que aponta um índice, ou uma combinação deles. Quem prepara a licitação, a proposta ou gere o contrato precisa saber quanto cada índice reajusta, quais mais encarecem e quais oscilam mais.

**Resposta (execução de 09/12/2026):**

| Índice | Reajuste em 12 meses até out/2026 | Acumulado 2021 a 2025 | Oscilação mensal média |
| --- | --- | --- | --- |
| INCC-DI | **6,74%** | **45,31%** | 0,42 p.p. |
| ICTI | 5,48% | 27,32% | 0,28 p.p. |
| IGP-M | 5,25% | 26,80% | **0,94 p.p.** |
| IGP-DI | 5,00% | 26,28% | **0,95 p.p.** |
| IPCA | 4,63% | 33,14% | 0,36 p.p. |
| INPC | 4,49% | 31,73% | 0,38 p.p. |
| IPC-Fipe | 3,59% | 32,05% | 0,32 p.p. |

- Out/2026 é o último mês publicado por todos os índices de preço (comparar meses diferentes distorceria o ranking).
- **O INCC-DI é o que mais encarece:** lidera em 12 meses e no acumulado de cinco anos.
- **O IGP-M e o IGP-DI são os mais imprevisíveis:** oscilam cerca de 2,6 vezes mais que o IPCA (o IGP-M subiu 23,14% em 2020 e fechou 2025 em −1,04%).
- Para qualquer outro período, `gold.indice_mensal` responde com uma divisão entre dois números-índice; a [calculadora](docs/calculadora.md) faz a conta.

## 🌐 Fontes

| Fonte | API | Autenticação |
| --- | --- | --- |
| Banco Central (SGS) | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados` | Nenhuma |
| Ipeadata | `https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='...')` | Nenhuma |

Os 10 índices e o uso típico de cada um: [docs/fontes-e-indices.md](docs/fontes-e-indices.md).

## 🧱 Arquitetura

```mermaid
flowchart TD
    BCB[API Banco Central<br/>SGS] --> L[(landing<br/>JSON por fonte, índice,<br/>ano e data de extração)]
    IPEA[API Ipeadata] --> L
    L -->|Auto Loader| B1[bronze.bcb_raw]
    L -->|Auto Loader| B2[bronze.ipea_raw]
    B1 --> S[silver.indices_valores<br/>MERGE + 3 regras]
    B2 --> S
    S --> G1[gold.dim_indices]
    S --> G2[gold.indice_mensal]
    G2 --> G3[gold.variacao_12m]
    G2 --> G4[gold.comparativo_anual]
    G1 --> E[(gold.exportacoes<br/>painel.json)]
    G2 --> E
    G4 --> E
    E -->|docs/data| P[Calculadora<br/>GitHub Pages]
```

O Job `pipeline_reajuste` (Databricks Asset Bundle) executa `setup` → `bronze_bcb` e `bronze_ipea` em paralelo → `silver` → `gold` → `exportar_painel`. A Bronze usa Auto Loader; a Silver lê só o lote novo da Bronze e grava com MERGE idempotente e 3 regras de qualidade; a Gold tem 4 tabelas, cada uma respondendo uma pergunta. Detalhes em [docs/arquitetura.md](docs/arquitetura.md).

| Camada | Onde | O que guarda |
| --- | --- | --- |
| Landing | Volume `bronze.landing` | A resposta da API, byte a byte: um arquivo JSON por fonte, índice, ano e extração |
| Bronze | `bronze.bcb_raw`, `bronze.ipea_raw` | Os registros como texto, fiéis à origem, com linhagem (`_arquivo`, `_carregado_em`) |
| Silver | `silver.indices_valores` | Um valor tipado por índice × data (a versão mais recente), mais as tabelas de qualidade e de controle da carga |
| Gold | `gold.dim_indices`, `gold.indice_mensal`, `gold.variacao_12m`, `gold.comparativo_anual` | Uma pergunta por tabela, só com meses fechados |

## 🧭 Decisões

| Decisão | Por quê |
| --- | --- |
| Sondagem das APIs antes do código ([`00_contrato_apis.py`](notebooks/00_contrato_apis.py)) | As regras de extração e de qualidade partiram do comportamento real das APIs |
| Extração por índice × ano e janela `recentes` | O Banco Central limita consultas a 10 anos; no dia a dia, só o ano corrente pode mudar |
| Data e hora da extração no nome do arquivo | Duas execuções no mesmo dia não se sobrescrevem; o histórico de revisões fica na landing |
| Uma Bronze por fonte, no mesmo notebook (widget `fonte`) | Mesmo código, checkpoint e tabela separados |
| Silver incremental, com marca em `silver.controle_carga` | O volume lido acompanha o que chegou, não o histórico; `reprocessar=sim` relê tudo quando preciso |
| MERGE com condição de versão e filtro de mudanças | Idempotente: repetir a carga não altera nada nem reescreve a tabela |
| Parar o Job a ter um número errado | Em contrato, 0,1 p.p. de erro num contrato de R$ 1 milhão vale R$ 1.000 por reajuste |
| Escopo de jan/2016 em diante e `DECIMAL(18,8)` | Mesma janela de 10 anos completos para os 10 índices; acumulações sem erro de ponto flutuante |
| Calculadora estática lendo um JSON exportado pelo Job | Sem servidor e sem custo; os dados mudam uma vez por mês |

Todas as decisões, limitações e aprendizados: [docs/decisoes-e-aprendizados.md](docs/decisoes-e-aprendizados.md).

## 📸 Mapa de evidências

| Afirmação | Evidência |
| --- | --- |
| O Job roda as 6 tarefas, com a Bronze em paralelo | [01_job_6_tarefas_verdes.jpg](docs/evidencias/01_job_6_tarefas_verdes.jpg), [09_job_grafo.jpg](docs/evidencias/09_job_grafo.jpg) |
| Cada arquivo da landing confere com a API, e a Bronze com a landing | Conferências que param o Job em [`02_bronze.py`](notebooks/02_bronze.py) ([garantias](docs/arquitetura.md#como-o-pipeline-garante-o-que-promete)) |
| A Silver é idempotente: o 2º MERGE afeta 0 linhas | [02_silver_segundo_merge_0_linhas.jpg](docs/evidencias/02_silver_segundo_merge_0_linhas.jpg) |
| A Silver lê só o lote novo: 0 de 8.041 linhas sem dado novo; 552 com extração | [Prova de 14/12/2026](docs/arquitetura.md#leitura-incremental) e a tabela `silver.controle_carga` |
| 3 regras de qualidade (marcar, retirar, falhar o Job), registradas por execução | [Qualidade](docs/arquitetura.md#qualidade) e a tabela `silver.qualidade_execucoes` |
| A Gold confere com a Silver, e os números com os oficiais (IGP-M 2020: 23,14%; IPCA 2021: 10,06%) | [03_gold_conferencia_e_resposta.jpg](docs/evidencias/03_gold_conferencia_e_resposta.jpg) |
| A calculadora reproduz a Gold e calcula a fórmula do edital | [04](docs/evidencias/04_calculadora_formula.jpg), [05](docs/evidencias/05_calculadora_comparar_4_indices.jpg), [06](docs/evidencias/06_calculadora_ranking_e_mapa_anual.jpg), [07](docs/evidencias/07_calculadora_modo_escuro.jpg) e [08](docs/evidencias/08_calculadora_celular.jpg) |
| Lógica testada e nenhuma chave no repositório nem no histórico | CI a cada push ([Actions](https://github.com/LuisFernandoLFAM/indices-reajuste-contratos/actions/workflows/validar.yml)): ruff, 44 testes (pytest), validação do repositório e gitleaks |

## 🚀 Como rodar

Pré-requisitos: conta no Databricks Free Edition, Git e a Databricks CLI. Nenhuma chave de API.

```text
git clone https://github.com/LuisFernandoLFAM/indices-reajuste-contratos.git
cd indices-reajuste-contratos
databricks auth login --host https://<seu-workspace>.cloud.databricks.com -p <perfil>
databricks bundle deploy -p <perfil>
databricks bundle run pipeline_reajuste -p <perfil> --params anos=2016-2026
```

Passo a passo completo, parâmetros e o que fazer se algo travar: [docs/como-executar.md](docs/como-executar.md).

## 📚 Documentação

| Documento | Conteúdo |
| --- | --- |
| [Arquitetura, camadas e garantias](docs/arquitetura.md) | Objetos do Unity Catalog, landing, Bronze, Silver (leitura incremental), qualidade, Gold, conferências e custos |
| [Como executar](docs/como-executar.md) | Passo a passo do clone à calculadora, parâmetros, problemas comuns e estrutura do repositório |
| [Fontes e índices](docs/fontes-e-indices.md) | As duas APIs e o catálogo dos 10 índices |
| [Calculadora](docs/calculadora.md) | Modos, fórmula paramétrica e de onde vêm os dados |
| [Decisões e aprendizados](docs/decisoes-e-aprendizados.md) | Todas as decisões, limitações, desafios e próximos passos |

> **Contexto:** desafio técnico de Engenharia de Dados (nível Pleno) da EmpregaDados.

---

**Autor:** Luis Fernando Araujo Martins ([GitHub](https://github.com/LuisFernandoLFAM)) · Licença [MIT](LICENSE)
