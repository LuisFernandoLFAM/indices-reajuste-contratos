# Índices de Reajuste de Contratos

[![Validar repositório](https://github.com/LuisFernandoLFAM/indices-reajuste-contratos/actions/workflows/validar.yml/badge.svg)](https://github.com/LuisFernandoLFAM/indices-reajuste-contratos/actions/workflows/validar.yml)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-00ADD4)
![PySpark](https://img.shields.io/badge/Python-PySpark-3776AB?logo=python&logoColor=white)
![Spark SQL](https://img.shields.io/badge/SQL-Spark%20SQL-E25A1C?logo=apachespark&logoColor=white)
![GitHub Pages](https://img.shields.io/badge/GitHub%20Pages-Chart.js-222222?logo=githubpages&logoColor=white)
[![Licença MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-green)](LICENSE)

Base de índices de reajuste de contratos (IPCA, IGP-M, INCC, ICTI, câmbio e outros) no Databricks Free Edition. O pipeline busca as séries nas APIs do **Banco Central (SGS)** e do **Ipeadata**, organiza tudo em camadas (landing, Bronze, Silver e Gold) e entrega tabelas prontas para quem prepara licitações, elabora propostas ou gere contratos responder: **qual índice encarece mais um contrato, em qualquer período?** Serve aos dois lados do contrato: quem contrata (órgãos públicos, empresas estatais e de economia mista, empresas privadas) e quem fornece.

> **Contexto:** desafio técnico de Engenharia de Dados (nível Pleno) da EmpregaDados.

**Calculadora de reajuste:** [luisfernandolfam.github.io/indices-reajuste-contratos](https://luisfernandolfam.github.io/indices-reajuste-contratos/). Compare até 4 índices em qualquer período ou monte a fórmula paramétrica do edital (parcela fixa e peso de cada índice), com os dados da Gold.

![Calculadora comparando IPCA, IGP-M, INCC-DI e ICTI em 12 meses](docs/evidencias/05_calculadora_comparar_4_indices.jpg)

## 📌 Resumo em números

| Indicador | Valor |
| --- | --- |
| Índices no catálogo | **10** (7 de preço, 1 de juros e 2 de câmbio), de 2 APIs públicas sem chave |
| Histórico | **De jan/2016 em diante:** 10 anos completos para todos os índices |
| Silver | **6.534 linhas** na execução de 10/12/2026, com balanço exato contra a Bronze (6.570 = 36 fora do escopo + 0 rejeitadas + 6.534) |
| Idempotência | **0 linhas** afetadas no 2º MERGE |
| Qualidade | **3 regras** (R1 marca, R2 retira, R3 falha o Job) e **5 conferências** entre camadas que param o Job |
| Job | **6 de 6 tarefas** concluídas em **3 min 9 s** |
| Repositório | CI a cada push: ruff, **38 testes** da lógica pura (pytest), validação e busca de segredos em todo o histórico do Git (gitleaks) |
| Resposta | **INCC-DI** é o índice que mais encarece: **6,74%** em 12 meses e **45,31%** em 5 anos |

---

## 📑 Sumário

- [🎯 A pergunta e a resposta](#-a-pergunta-e-a-resposta)
- [🧮 Calculadora de reajuste](#-calculadora-de-reajuste)
- [🌐 Fontes de dados](#-fontes-de-dados)
- [📚 Catálogo de índices](#-catálogo-de-índices)
- [🧱 Arquitetura](#-arquitetura)
- [📂 Estrutura do repositório](#-estrutura-do-repositório)
- [🚀 Passo a passo: do clone à calculadora](#-passo-a-passo-do-clone-à-calculadora)
- [🔧 Parâmetros](#-parâmetros)
- [🚧 Onde pode travar (e o que fazer)](#-onde-pode-travar-e-o-que-fazer)
- [🏅 Camadas](#-camadas)
- [✅ Como o pipeline garante o que promete](#-como-o-pipeline-garante-o-que-promete)
- [💡 Custos que vão além do dinheiro](#-custos-que-vão-além-do-dinheiro)
- [📸 Evidências](#-evidências)
- [🧭 Decisões e limitações conhecidas](#-decisões-e-limitações-conhecidas)
- [🧩 Principais desafios e aprendizados](#-principais-desafios-e-aprendizados)
- [🔭 Próximos passos](#-próximos-passos)
- [🔗 Veja também](#-veja-também)

---

## 🎯 A pergunta e a resposta

Contratos de serviços, obras e fornecimentos com mais de um ano de duração costumam ter uma cláusula de reajuste que aponta um índice, ou uma combinação de índices. Na preparação de uma licitação, na elaboração de uma proposta ou na gestão de um contrato, o analista precisa saber:

1. **Quanto cada índice teria reajustado um contrato** no mês de aniversário?
2. **Quais índices mais encareceram** os contratos em cada ano, e quais oscilam mais?
3. **Quanto um índice variou entre duas datas quaisquer?**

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

- **Out/2026 é o último mês publicado por todos os índices de preço.** Cada índice tem uma data de divulgação; comparar meses diferentes distorceria o ranking.
- **O INCC-DI é o índice que mais encarece contratos** no período: lidera em 12 meses e no acumulado de cinco anos (primeiro lugar em 2 dos 5 anos).
- **O IGP-M e o IGP-DI são os mais imprevisíveis:** oscilam cerca de 2,6 vezes mais que o IPCA. O IGP-M subiu 23,14% em 2020 e chegou a 37,06% em 12 meses (mai/2021), mas fechou 2025 em −1,04%. Para quem contrata, isso é risco; para quem fornece, também.
- **Para qualquer outro período**, a tabela `gold.indice_mensal` responde com uma divisão: número-índice do mês final ÷ número-índice do mês inicial − 1. A [calculadora](#-calculadora-de-reajuste) faz essa conta para o analista.

## 🧮 Calculadora de reajuste

Página estática publicada no GitHub Pages: [luisfernandolfam.github.io/indices-reajuste-contratos](https://luisfernandolfam.github.io/indices-reajuste-contratos/). Não tem servidor nem banco: a última tarefa do Job grava um recorte da Gold em JSON, e a página faz as contas no navegador.

| Modo | O que o analista informa | O que a página devolve |
| --- | --- | --- |
| **Comparar índices** | Até 4 índices, mês-base (I₀), mês do reajuste (I₁) e valor do contrato | Reajuste acumulado, valor reajustado e acréscimo de cada índice; maior e menor reajuste e a diferença em R$ |
| **Fórmula com pesos** | Parcela fixa e peso de cada índice (até 4), copiados da cláusula de reajuste do edital | Reajuste combinado, o fator calculado passo a passo e a contribuição de cada parcela em p.p. e em R$ |

A fórmula paramétrica é usada quando o preço do contrato reúne custos que variam de jeitos diferentes (mão de obra, materiais, equipamentos, itens importados): cada índice reajusta a sua parte do preço, e a parcela fixa não é reajustada. Ela aparece em contratos de vários tipos de contratante:

| Contratante | Base legal ou regulatória |
| --- | --- |
| Órgãos da administração direta, autarquias e fundações | Lei 14.133/2021, que admite índices específicos ou setoriais no reajuste |
| Empresas públicas e sociedades de economia mista | Lei 13.303/2016 e o regulamento de licitações e contratos de cada empresa |
| Concessões de serviços públicos (saneamento, energia) | Contrato de concessão e regras da agência reguladora |
| Empresas privadas | Contrato entre as partes |

É comum em obras e serviços de engenharia, manutenção, operação de instalações e fornecimento de equipamentos.

```text
R = V × [F + p₁ × (A₁/A₀) + p₂ × (B₁/B₀) + … − 1]        com F + p₁ + p₂ + … = 1
```

A página recusa o cálculo (e explica o motivo) quando os pesos não somam 1, quando um índice aparece duas vezes ou quando há peso sem índice. Também mostra o ranking de 12 meses no último mês comum e o mapa de calor da variação anual.

| Etapa | Onde |
| --- | --- |
| Recorte da Gold em JSON, com conferência das contagens | `notebooks/05_exportar_painel.py` (tarefa `exportar_painel`) |
| Arquivo gerado | `/Volumes/reajuste/gold/exportacoes/painel.json` |
| Cópia publicada | `docs/data/painel.json` |
| Página | `docs/index.html` (HTML, CSS e JavaScript, gráficos com Chart.js) |

## 🌐 Fontes de dados

| Fonte | API | Autenticação | Fatiamento |
| --- | --- | --- | --- |
| Banco Central (SGS) | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados` | Nenhuma | Índice × ano (consultas limitadas a 10 anos; séries diárias exigem datas) |
| Ipeadata | `https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='...')` | Nenhuma | Índice (a série vem completa; o filtro de datas é ignorado) |

O comportamento real das duas APIs foi testado antes da construção, no notebook [`notebooks/00_contrato_apis.py`](notebooks/00_contrato_apis.py).

## 📚 Catálogo de índices

A lista de índices vive em [`config/indices.json`](config/indices.json), versionada no Git. É a fonte única: a Bronze lê dali o que extrair, a Silver a periodicidade e a Gold o catálogo. Acrescentar um índice é acrescentar uma linha nesse arquivo.

| Índice | Quem calcula | Categoria | Fonte e código | Periodicidade | Uso típico em contratos |
| --- | --- | --- | --- | --- | --- |
| IPCA | IBGE | Preço | BCB 433 | Mensal | Índice geral; o mais comum em contratos de serviços |
| INPC | IBGE | Preço | BCB 188 | Mensal | Contratos ligados a salário e mão de obra |
| IGP-M | FGV | Preço | BCB 189 | Mensal | Aluguéis e contratos privados mais antigos |
| IGP-DI | FGV | Preço | BCB 190 | Mensal | Contratos antigos do setor público e de infraestrutura |
| INCC-DI | FGV | Preço | BCB 192 | Mensal | Obras e construção civil |
| IPC-Fipe | Fipe | Preço | BCB 193 | Mensal | Contratos regionais (município de São Paulo) |
| ICTI | Ipea | Preço | Ipeadata DIMAC12_ICTI2 | Mensal | Contratos de tecnologia da informação |
| Selic acumulada no mês | BCB | Juros | BCB 4390 | Mensal | Custo do dinheiro; atualização de valores |
| Dólar (venda) | BCB | Câmbio | BCB 1 | Diária | Equipamentos, peças e insumos importados |
| Euro (venda) | BCB | Câmbio | BCB 21619 | Diária | Importação da Europa |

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

O Job `pipeline_reajuste` executa: `setup` → `bronze_bcb` e `bronze_ipea` em paralelo → `silver` → `gold` → `exportar_painel`.

### Objetos no Unity Catalog

Contagem de linhas em 11/12/2026.

```text
reajuste                          catálogo
├── bronze
│   ├── landing                   volume · JSON das APIs, byte a byte
│   ├── checkpoints               volume · estado do Auto Loader
│   ├── bcb_raw                   1 linha por registro da API e extração · 7.491 linhas
│   └── ipea_raw                  1 linha por arquivo extraído · 3 linhas
├── silver
│   ├── indices_valores           1 linha por índice × data · 6.534 linhas
│   ├── indices_rejeitados        histórico das linhas retiradas pela R2, com o motivo · 0 linhas
│   ├── qualidade_execucoes       resultado das regras em cada execução · 18 linhas
│   └── controle_carga            marca da leitura incremental: 1 linha por fonte e execução (criada depois desta contagem)
└── gold
    ├── dim_indices               1 linha por índice · 10 linhas
    ├── indice_mensal             1 linha por índice × mês (número-índice) · 1.307 linhas
    ├── variacao_12m              1 linha por índice × mês (reajuste em 12 meses) · 1.187 linhas
    ├── comparativo_anual         1 linha por índice × ano · 110 linhas
    └── exportacoes               volume · painel.json da calculadora
```

A Bronze acumula todas as extrações (é o histórico); a Silver guarda só a versão mais recente de cada índice × data.

## 📂 Estrutura do repositório

```text
indices-reajuste-contratos/
├── .github/workflows/
│   └── validar.yml                  # CI: ruff, pytest, validação e gitleaks a cada push
├── config/
│   └── indices.json                 # catálogo de índices (fonte única)
├── docs/                            # site do GitHub Pages
│   ├── index.html                   # calculadora de reajuste (HTML, CSS e JavaScript)
│   ├── data/painel.json             # dados da calculadora, copiados do volume gold.exportacoes
│   └── evidencias/                  # prints das execuções e da calculadora
├── notebooks/
│   ├── 00_contrato_apis.py          # sondagem das APIs (não grava nada)
│   ├── 01_setup.py                  # catálogo, schemas e volumes
│   ├── 02_bronze.py                 # API → landing → Bronze (Auto Loader); usa src/reajuste_lib.py
│   ├── 03_silver.py                 # contrato, regras de qualidade e MERGE idempotente
│   ├── 04_gold.py                   # tabelas Gold, conferência com a Silver e a resposta
│   └── 05_exportar_painel.py        # recorte da Gold em JSON para a calculadora
├── resources/
│   └── pipeline_reajuste.job.yml    # Job: 6 tarefas, parâmetros e agendamento
├── scripts/
│   └── validar_repositorio.py       # validação sem Databricks: catálogo, bundle, painel e segredos
├── src/
│   └── reajuste_lib.py              # lógica pura (anos, nome do arquivo, novas tentativas, respostas das APIs, regex)
├── tests/
│   └── test_reajuste_lib.py         # testes da lógica pura, sem Spark e sem rede
├── .gitattributes                   # YAML do bundle e calculadora contam nas linguagens do GitHub
├── .gitignore
├── databricks.yml                   # configuração do bundle (target dev)
├── LICENSE                          # licença MIT
├── pyproject.toml                   # configuração do ruff (lint) e do pytest
├── requirements-dev.txt             # ferramentas da validação, com versões fixas
└── README.md
```

## 🚀 Passo a passo: do clone à calculadora

Qualquer pessoa reproduz o projeto na própria conta gratuita do **Databricks Free Edition**, sem cartão de crédito e sem chave de API (as duas fontes são públicas).

### 1. Pré-requisitos

- Conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) (serverless).
- [Git](https://git-scm.com/).
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) 0.218 ou mais nova:

```text
# Windows (PowerShell; depois, abra um terminal novo)
winget install Databricks.DatabricksCLI

# macOS (Homebrew)
brew install databricks/tap/databricks
```

- Python 3.12 (opcional): só para validar o repositório sem o Databricks (passo 8).

### 2. Clonar o repositório

```text
git clone https://github.com/LuisFernandoLFAM/indices-reajuste-contratos.git
cd indices-reajuste-contratos
```

### 3. Entrar na sua conta Databricks

```text
databricks auth login --host https://<seu-workspace>.cloud.databricks.com -p <perfil>
databricks current-user me -p <perfil>
```

O endereço do workspace e o login ficam no arquivo `~/.databrickscfg` da sua máquina: nenhum endereço ou token entra no repositório.

### 4. Validar e publicar o bundle

```text
databricks bundle validate -p <perfil>
databricks bundle deploy -p <perfil>
```

O `deploy` envia notebooks, configuração e `src/` para o workspace e cria o Job `[dev <usuário>] pipeline_reajuste`. Nada roda ainda. No target `dev`, o agendamento diário (9h, horário de Brasília) fica pausado.

### 5. Primeira execução: carga histórica

```text
databricks bundle run pipeline_reajuste -p <perfil> --params anos=2016-2026
```

A tarefa `setup` cria o catálogo `reajuste`, os schemas e os volumes; depois vêm Bronze, Silver, Gold e o `painel.json`. Se alguma conferência não fechar, o Job para com a mensagem do problema (veja [Onde pode travar](#-onde-pode-travar-e-o-que-fazer)).

### 6. Conferir a idempotência

```text
databricks bundle run pipeline_reajuste -p <perfil> --params extrair=nao
```

Reprocessa só o que já está na landing, sem chamar as APIs: o Job exige que o 2º MERGE da Silver afete 0 linhas.

Depois da carga histórica, o dia a dia é só `databricks bundle run pipeline_reajuste -p <perfil>` (padrões: `anos=recentes`, `extrair=sim`).

### 7. Atualizar os dados da calculadora

```text
databricks fs cp dbfs:/Volumes/reajuste/gold/exportacoes/painel.json docs/data/painel.json -p <perfil> --overwrite
git add docs/data/painel.json
git commit -m "Dados da calculadora atualizados"
git push
```

O GitHub Pages publica a calculadora (`docs/index.html`) em cerca de 1 minuto. Num fork, ative antes em **Settings → Pages**: branch `main`, pasta `/docs`.

### 8. Validar o repositório sem o Databricks (o mesmo que o CI roda)

```text
pip install -r requirements-dev.txt
ruff check .
pytest
python scripts/validar_repositorio.py
```

## 🔧 Parâmetros

| Parâmetro | Nível | Padrão | Para que serve |
| --- | --- | --- | --- |
| `catalogo` | Job | `reajuste` | Catálogo do Unity Catalog (permite outro em um ambiente de teste) |
| `anos` | Job | `recentes` | Janela de extração do Banco Central: `recentes` (ano corrente, mais o anterior em janeiro e fevereiro), um ano (`2025`) ou intervalo (`2016-2026`) |
| `extrair` | Job | `sim` | `nao` pula as APIs e processa só o que já está na landing |
| `reprocessar` | Job | `nao` | `sim` faz a Silver ignorar a marca da última carga e ler a Bronze inteira (recuperação e conferência completa) |
| `fonte` | Tarefa (`bronze_*`) | `bcb` / `ipea` | Define API, pasta da landing, tabela e checkpoint |
| `indice` | Tarefa (`bronze_*`) | `todos` | Permite reprocessar um único índice |
| `prova_idempotencia` | Tarefa (`silver`) | `sim` | Executa o MERGE uma segunda vez e exige 0 linhas afetadas |

## 🚧 Onde pode travar (e o que fazer)

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| `bronze_bcb` falha com `Extração com falha em N fatia(s)`, citando `304` ou `5xx` | Instabilidade do servidor do Banco Central; a mesma consulta costuma responder minutos depois | O notebook já tenta 6 vezes e o Job repete a tarefa 2 vezes, com 1 minuto de intervalo. Se ainda falhar, rode o Job de novo mais tarde: o checkpoint impede que algo já carregado seja relido |
| `Arquivos incompletos na Bronze (fatia, API, Bronze)` | Um arquivo da landing foi sobrescrito ou editado depois de carregado, e o Auto Loader não relê arquivo já processado | Não edite arquivos da landing. Rode o Job com `extrair=sim`: a nova extração grava um arquivo novo, com data e hora no nome |
| `R3: N mês(es) faltando nas séries [...]`, e a Silver não é gravada | A API deixou de devolver um mês, ou um ano não foi extraído | Consulte `silver.qualidade_execucoes` e rode o Job com `anos=<ano do mês faltando>` |
| `exportar_painel` falha com `JSON com N pontos mensais; a Gold tem M` | O recorte exportado não bate com a Gold (por exemplo, índice novo no catálogo ainda sem dados) | Confira se o índice novo chegou à Silver e rode o Job completo |
| A calculadora mostra dados antigos | A cópia do `painel.json` para o repositório é manual | Rode o [passo 7 do passo a passo](#7-atualizar-os-dados-da-calculadora): copia o arquivo, faz commit e o GitHub Pages publica em cerca de 1 minuto |
| `bundle deploy` ou `bundle run` pede o host ou falha na autenticação | Perfil da CLI ausente ou com login vencido | `databricks auth login -p <perfil>` e repita o comando com `-p <perfil>` |
| Comando com caminho `/Workspace/...` falha no Git Bash | O Git Bash converte caminhos iniciados por `/` em caminhos do Windows | Use o PowerShell |
| O agendamento diário não dispara | No target `dev` (modo development), o bundle pausa o agendamento | Comportamento esperado: rode com `bundle run`. Para agendar de verdade, crie um target sem `mode: development` |
| Uma nova execução não começa | `max_concurrent_runs: 1`: já existe uma execução em andamento | Espere a execução atual terminar |
| O selo "Validar repositório" fica vermelho | O ruff, um teste, a validação ou o gitleaks encontrou um problema | Rode `ruff check .`, `pytest` e `python scripts/validar_repositorio.py` na sua máquina: a mensagem diz o arquivo e o problema. Se foi o gitleaks, o log do CI mostra o arquivo e o commit (com o segredo mascarado): troque a credencial exposta e só depois limpe o histórico |

## 🏅 Camadas

### Landing

Arquivos JSON gravados **byte a byte**, exatamente como a API respondeu:

```text
/Volumes/reajuste/bronze/landing/
    bcb/<indice>/ano=<ano>/extracao=<AAAA-MM-DD_HHMMSS>.json
    ipea/<indice>/extracao=<AAAA-MM-DD_HHMMSS>.json
```

A data e a hora da extração (UTC) no nome do arquivo fazem cada execução gerar um arquivo novo (o Auto Loader não relê um arquivo já processado, mesmo sobrescrito) e mantêm o histórico de cada extração. A carga inicial gravou 99 arquivos do Banco Central (9 índices × 11 anos) e 1 do Ipeadata.

### Bronze

Auto Loader com `trigger(availableNow=True)`, uma tabela e um checkpoint por fonte. Os valores ficam como texto, fiéis à origem (`cloudFiles.inferColumnTypes = false`), com as colunas de linhagem `_arquivo` e `_carregado_em`.

| Tabela | Grão | Carga inicial |
| --- | --- | --- |
| `bronze.bcb_raw` | Um registro da API por índice, data e extração | 6.401 registros |
| `bronze.ipea_raw` | Um arquivo por extração (registros no campo `value`, texto JSON) | 1 arquivo, 166 registros |

### Silver

**Tabela `silver.indices_valores`**, com schema explícito e `COMMENT` em todas as colunas.

| Item | Definição |
| --- | --- |
| Grão | Uma linha por **índice × data** (1º dia do mês para séries mensais; dia da cotação para câmbio) |
| Chave | (`indice`, `data`) |
| Versão | Data e hora da extração, lidas do nome do arquivo de origem (`data_extracao` guarda a data); a Silver guarda a extração mais recente de cada chave |
| Atualização | Só com extração mais nova **e** valor diferente, ou quando o mês de referência se encerra |
| Tipos | `data` como `DATE`; `valor` como `DECIMAL(18,8)` (acumulações por multiplicação sem erro de ponto flutuante) |

**Decisão de escopo: de jan/2016 em diante.** O IPCA tem histórico desde 1980, mas o ICTI começa em 2013; a partir de 2016, os 10 índices têm a mesma janela de 10 anos completos.

Balanço da execução de 10/12/2026 (a cada extração com dado novo, os números crescem e o balanço continua fechando):

| Contagem | Linhas |
| --- | --- |
| Chaves distintas na Bronze | 6.570 |
| Fora do escopo (ICTI de 2013 a 2015) | 36 |
| Retiradas pela regra R2 | 0 |
| Na Silver | **6.534** |

### Qualidade

As regras partiram do comportamento real das APIs, medido na sondagem. O resultado de cada execução fica em `silver.qualidade_execucoes`.

| Regra | Evidência que motivou | Tratamento | Violações (10/12) |
| --- | --- | --- | --- |
| **R1** · mês ainda não encerrado | A Selic do mês corrente chega parcial (0,31% em 08/12, 0,36% em 09/12) | **Marca** (`mes_fechado = false`); fica fora da Gold | 17 linhas |
| **R2** · valor que não converte para número | O Banco Central envia o valor como texto | **Retira** da Silver, para `silver.indices_rejeitados` com o motivo | 0 |
| **R3** · mês faltando em série mensal | Um mês ausente quebraria o número-índice sem erro aparente | **Falha o Job** antes de gravar | 0 |

As regras são genéricas: valem para qualquer índice novo sem configuração. Uma rejeição da R2 numa série mensal deixa o mês vazio e aciona a R3, o que é intencional.

**Valores negativos são mantidos:** um índice de preços negativo é deflação. Entre 2016 e 2026 houve 34 meses negativos no IGP-DI, 33 no IGP-M, 16 no INPC, 14 no IPC-Fipe, 13 no IPCA, 10 no ICTI e 1 no INCC.

### Gold

Todas as tabelas são recriadas a cada execução (`CREATE OR REPLACE`), com `COMMENT` na tabela e nas colunas, e usam só meses fechados.

| Tabela | Grão | Pergunta |
| --- | --- | --- |
| `gold.dim_indices` | Índice | O que é cada índice e em que contrato aparece? |
| `gold.indice_mensal` | Índice × mês | Quanto um índice variou entre dois meses quaisquer? (número-índice, base 100) |
| `gold.variacao_12m` | Índice × mês | Qual o reajuste de um contrato com aniversário no mês? |
| `gold.comparativo_anual` | Índice × ano | Quais índices mais encareceram em cada ano, e quais oscilam mais? |

O número-índice acumula as variações mensais com `exp(sum(ln(1 + v)))` numa função de janela. Para o câmbio, a variação mensal é a da cotação média do mês.

## ✅ Como o pipeline garante o que promete

| Garantia | Como | Resultado |
| --- | --- | --- |
| **Landing × API** | Cada arquivo é relido do volume e a contagem comparada com a resposta da API | 100 arquivos conferidos na carga inicial |
| **Landing × Bronze** | Registros por arquivo na tabela = registros da API | Todos os arquivos da execução completos |
| **Silver × Bronze** | Por lote: chaves lidas = fora do escopo + rejeitadas + aceitas, e nenhuma aceita fora da Silver. Com `reprocessar=sim`, também o balanço da tabela inteira | 6.570 = 36 + 0 + 6.534 (balanço completo, execução de 10/12/2026) |
| **Gold × Silver** | `assert_true` por índice: observações, meses, janelas de 12 meses e anos | 10 índices conferidos, todos fecham |
| **Gold × painel.json** | Pontos exportados = meses da Gold + mês-base de cada série mensal; anos = anos completos da Gold; mesmos índices | O Job falha se o JSON não bater com a Gold |
| **Idempotência** | MERGE por chave com condição de versão; só chaves novas ou alteradas entram no MERGE | 2º MERGE: **0 linhas** afetadas; Job com `extrair=nao`: 0 chaves novas ou alteradas |
| **Lógica testada** | `pytest` a cada push: janela de anos, nome do arquivo com data e hora, novas tentativas (`304`, `429`, `5xx`), regras de resposta das APIs e expressões regulares da Silver, com APIs simuladas | 38 testes; um teste refaz o erro de 10/12/2026 (duas execuções no mesmo dia) e falharia se ele voltasse |
| **Repositório consistente** | CI a cada push: ruff no Python; catálogo, Job (cada tarefa aponta para um notebook que existe), dados da calculadora e busca de tokens nos arquivos atuais | Selo "Validar repositório" no topo deste README |
| **Nenhum segredo no histórico** | gitleaks no CI varre todos os commits, não só os arquivos atuais (versão fixa, com o SHA-256 do binário conferido antes de rodar) | O CI falha se encontrar uma credencial em qualquer commit |
| **Erro nunca vira zero** | Resposta sem corpo ou vazia é falha, não "nenhum dado"; `404` só é aceito como "ainda sem dados" no ano corrente | Falhas reais param a extração com a lista das fatias afetadas |
| **Números corretos** | Comparação com valores oficiais publicados | IGP-M 2020: 23,14%; IPCA 2021: 10,06%; IPCA 2020: 4,52%; IGP-M em 12 meses até mai/2021: 37,06% |

## 💡 Custos que vão além do dinheiro

O Free Edition não cobra em dinheiro, mas todo processamento consome a cota diária de computação. Em uma conta de nuvem, esse mesmo consumo vira fatura. E, em contratos, um dado errado custa mais caro do que qualquer processamento. O pipeline trata dos dois custos.

### Custo computacional

| Decisão | O que evita | Medido no projeto |
| --- | --- | --- |
| Silver incremental: lê só as linhas da Bronze carregadas depois da última carga (`silver.controle_carga`) | Reler todas as extrações do histórico a cada execução | O volume lido acompanha o que chegou, não o histórico; a marca só avança depois de todas as conferências |
| Filtro de mudanças antes do MERGE | Reescrever a tabela inteira quando nada mudou | No teste local, um MERGE sem mudanças copiava as 6.531 linhas da Silver; com o filtro, copia 0 (`numTargetRowsCopied` no `DESCRIBE HISTORY`) |
| MERGE só com chaves novas ou alteradas | Regravar o histórico a cada execução | Execução de 10/12/2026 com 2 chaves novas: 1 arquivo de 2,8 KB escrito na Silver |
| Janela `recentes` | Baixar 10 anos de histórico todo dia | A extração diária busca só o ano corrente (e o anterior em janeiro e fevereiro) |
| Auto Loader com checkpoint | Reler arquivos já carregados | Cada arquivo da landing é lido uma única vez |
| `extrair=nao` | Chamar as APIs só para reprocessar | Silver e Gold refeitas com o que já está na landing |
| Serverless, sem cluster declarado | Máquina ligada e parada | Consome só durante a execução; o Job completo leva cerca de 3 minutos |
| Uma execução por vez e agendamento pausado em desenvolvimento | Execuções simultâneas ou esquecidas consumindo a cota | `max_concurrent_runs: 1` no Job |
| Número-índice na Gold | Guardar todas as combinações de período | Qualquer período sai de uma divisão entre dois números-índice |

Tempo por tarefa na execução de 10/12/2026: `setup` 27 s, `bronze_bcb` 43 s, `bronze_ipea` 43 s (em paralelo), `silver` 53 s, `gold` 55 s e `exportar_painel` 8 s. Total: 3 min 9 s.

### Custo do dado errado

Em contrato, o índice vira dinheiro. Num contrato de R$ 1 milhão, cada 0,1 ponto percentual de erro no reajuste vale R$ 1.000, e o erro se repete em todos os reajustes seguintes, porque o valor reajustado passa a ser a nova base. Por isso o pipeline prefere parar a entregar um número errado:

| Risco | O que aconteceria se passasse | O que o pipeline faz |
| --- | --- | --- |
| Mês faltando em série mensal | O número-índice quebraria, e todo reajuste que atravessasse aquele mês sairia errado | R3 falha o Job antes de gravar a Silver |
| Mês ainda não encerrado (Selic parcial, câmbio do mês corrente) | Reajuste calculado com valor provisório | R1 marca a linha; a Gold usa só meses fechados |
| Valor que não converte para número | Linha vazia tratada como zero | R2 retira a linha e guarda o motivo em `silver.indices_rejeitados` |
| Arquivo incompleto entre a API e a Bronze | Cotação perdida sem nenhum aviso (aconteceu em 10/12/2026) | A conferência landing × Bronze parou o Job |
| Resposta vazia da API | "Nenhum dado" confundido com "zero" | Resposta sem corpo é falha, com nova tentativa |
| Gold diferente da Silver | Calculadora com número diferente da base | `assert_true` por índice; o Job falha |
| JSON da calculadora diferente da Gold | Página publicada com dado incompleto | Conferência na exportação; o Job falha |
| Número diferente do oficial | Perda de confiança na ferramenta | Comparação com valores publicados (IGP-M 2020: 23,14%; IPCA 2021: 10,06%) |

## 📸 Evidências

| Evidência | Arquivo |
| --- | --- |
| Job `pipeline_reajuste` com as 6 tarefas concluídas (segunda execução no mesmo dia, depois da correção do nome dos arquivos) | [01_job_6_tarefas_verdes.jpg](docs/evidencias/01_job_6_tarefas_verdes.jpg) |
| Grafo do Job: `setup`, Bronze em paralelo, Silver, Gold e exportação | [09_job_grafo.jpg](docs/evidencias/09_job_grafo.jpg) |
| Silver: balanço com a Bronze, 2º MERGE com 0 linhas e `DESCRIBE HISTORY` | [02_silver_segundo_merge_0_linhas.jpg](docs/evidencias/02_silver_segundo_merge_0_linhas.jpg) |
| Gold: conferência com a Silver e a resposta | [03_gold_conferencia_e_resposta.jpg](docs/evidencias/03_gold_conferencia_e_resposta.jpg) |
| Calculadora: fórmula paramétrica com parcela fixa (exemplo ilustrativo) | [04_calculadora_formula.jpg](docs/evidencias/04_calculadora_formula.jpg) |
| Calculadora: comparação de 4 índices | [05_calculadora_comparar_4_indices.jpg](docs/evidencias/05_calculadora_comparar_4_indices.jpg) |
| Calculadora: ranking de 12 meses e variação anual | [06_calculadora_ranking_e_mapa_anual.jpg](docs/evidencias/06_calculadora_ranking_e_mapa_anual.jpg) |
| Calculadora no modo escuro | [07_calculadora_modo_escuro.jpg](docs/evidencias/07_calculadora_modo_escuro.jpg) |
| Calculadora no celular | [08_calculadora_celular.jpg](docs/evidencias/08_calculadora_celular.jpg) |

## 🧭 Decisões e limitações conhecidas

| Decisão | Motivo |
| --- | --- |
| Fatiamento por índice × ano no Banco Central | Séries diárias exigem datas e aceitam no máximo 10 anos por consulta; o mesmo padrão para as mensais mantém a landing uniforme |
| Data e hora da extração no nome do arquivo | Permite reprocessar o ano corrente quantas vezes for preciso sem perder dados novos nem recarregar arquivos antigos, e guarda o histórico das revisões |
| Datas de extração em UTC | O serverless roda em UTC; uma execução às 23h28 de Brasília grava extração do dia seguinte. A ordem das versões não muda |
| Filtro de mudanças antes do MERGE | Sem ele, um MERGE sem alterações ainda reescrevia todos os arquivos da tabela |
| `DECIMAL(18,8)` para valores | Acumulações por multiplicação sem erro de ponto flutuante; cobre as 7 casas do euro |
| Ranking só com anos completos | A defasagem de publicação deixa o ano corrente com meses diferentes por índice |
| Lógica pura em `src/reajuste_lib.py`, fora dos notebooks | Pode ser testada no CI sem Spark e sem Databricks; os notebooks só orquestram e importam dela |
| SQL portável (sem `QUALIFY`) | O mesmo código roda no Databricks e no Spark aberto usado nos testes locais |
| Calculadora estática lendo um JSON exportado | Sem servidor e sem custo; os dados mudam uma vez por mês, então um arquivo atualizado pelo Job basta |
| Pesos da fórmula digitados pelo analista | Os pesos são definidos em cada edital; a página valida a soma e mostra o cálculo passo a passo para conferência |
| Até 4 índices por comparação | Limite em que as cores do gráfico continuam distinguíveis, inclusive para daltônicos; a 3ª e a 4ª linhas também são tracejadas |

**Fora da versão atual:** IST (Anatel, telecom), que não está em nenhuma das duas APIs; índices setoriais da FGV (como os IPAs por segmento), frequentes em fórmulas paramétricas, cujos dados são pagos (a calculadora já aceita fórmulas, mas só com os índices do catálogo); INCC-M (a série existe no SGS, código 7456).

## 🧩 Principais desafios e aprendizados

| Desafio | Causa | Solução e aprendizado |
| --- | --- | --- |
| `ipca 2026` falhou com `304 Not Modified` sem corpo | Instabilidade intermitente do servidor do Banco Central (a mesma consulta respondia `200` minutos depois) | `304` entrou nas respostas com nova tentativa; a janela do ano corrente termina hoje, e não em 31/12 |
| `size(value)` falhou na Bronze do Ipeadata | Com `inferColumnTypes = false`, o campo `value` é gravado como texto JSON, não como array | `from_json` só na conferência e na Silver; a Bronze continua fiel |
| Datas do ICTI aparentavam 110 meses faltando | Conversão conjunta de `dd/MM/aaaa` (BCB) e `aaaa-MM-dd` (Ipeadata) inverteu dia e mês, sem gerar erro | Cada fonte convertida com o seu formato explícito |
| `\d` em expressão regular dentro de SQL | A barra é removida em textos SQL do Spark; a data de extração viria nula | `[0-9]` no lugar de `\d` |
| Job falhou na conferência landing × Bronze (`dolar 2026`: API 235, Bronze 234) ao rodar duas vezes no mesmo dia | O nome do arquivo tinha só a data: a 2ª execução sobrescreveu o arquivo do dia com a cotação nova, e o Auto Loader não relê arquivo já processado. A conferência pegou a perda | Hora no nome do arquivo (`AAAA-MM-DD_HHMMSS`); a Silver ordena as versões por data e hora |
| `databricks repos create` falhou no Git Bash | O Git Bash converte caminhos iniciados por `/` em caminhos do Windows | Comandos da CLI com `/Workspace/...` executados no PowerShell |

## 🔭 Próximos passos

- **Atualização automática da calculadora:** hoje a cópia do `painel.json` para o repositório é manual; uma GitHub Action agendada pode buscar o arquivo do volume e publicar.
- **Ranking por uso:** quais índices os contratos públicos mais usam, e qual o mais comum por setor (TI, obras, serviços). A informação está nas cláusulas de reajuste dos contratos (PDFs do PNCP).
- Mais índices: INCC-M, IST e índices setoriais.

## 🔗 Veja também

- [compras-fab-pncp](https://github.com/LuisFernandoLFAM/compras-fab-pncp): pipeline das compras públicas da Força Aérea Brasileira (PNCP). Este projeto olha o outro lado do contrato: o reajuste.
- [lakehouse-sismico](https://github.com/LuisFernandoLFAM/lakehouse-sismico): pipeline de dados sísmicos (USGS e EMSC) no Databricks, com arquitetura medalhão e Job em bundle.

---

**Autor:** Luis Fernando Araujo Martins ([GitHub](https://github.com/LuisFernandoLFAM)) · Licença [MIT](LICENSE)
