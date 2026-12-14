# Como executar

[← Voltar ao README](../README.md)

Qualquer pessoa reproduz o projeto na própria conta gratuita do **Databricks Free Edition**, sem cartão de crédito e sem chave de API (as duas fontes são públicas).

## 1. Pré-requisitos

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

## 2. Clonar o repositório

```text
git clone https://github.com/LuisFernandoLFAM/indices-reajuste-contratos.git
cd indices-reajuste-contratos
```

## 3. Entrar na sua conta Databricks

```text
databricks auth login --host https://<seu-workspace>.cloud.databricks.com -p <perfil>
databricks current-user me -p <perfil>
```

O endereço do workspace e o login ficam no arquivo `~/.databrickscfg` da sua máquina: nenhum endereço ou token entra no repositório.

## 4. Validar e publicar o bundle

```text
databricks bundle validate -p <perfil>
databricks bundle deploy -p <perfil>
```

O `deploy` envia notebooks, configuração e `src/` para o workspace e cria o Job `[dev <usuário>] pipeline_reajuste`. Nada roda ainda. No target `dev`, o agendamento diário (9h, horário de Brasília) fica pausado.

## 5. Primeira execução: carga histórica

```text
databricks bundle run pipeline_reajuste -p <perfil> --params anos=2016-2026
```

A tarefa `setup` cria o catálogo `reajuste`, os schemas e os volumes; depois vêm Bronze, Silver, Gold e o `painel.json`. Se alguma conferência não fechar, o Job para com a mensagem do problema (veja [Onde pode travar](#onde-pode-travar-e-o-que-fazer)).

## 6. Conferir a idempotência

```text
databricks bundle run pipeline_reajuste -p <perfil> --params extrair=nao
```

Reprocessa só o que já está na landing, sem chamar as APIs: o Job exige que o 2º MERGE da Silver afete 0 linhas.

Depois da carga histórica, o dia a dia é só `databricks bundle run pipeline_reajuste -p <perfil>` (padrões: `anos=recentes`, `extrair=sim`).

## 7. Atualizar os dados da calculadora

```text
databricks fs cp dbfs:/Volumes/reajuste/gold/exportacoes/painel.json docs/data/painel.json -p <perfil> --overwrite
git add docs/data/painel.json
git commit -m "Dados da calculadora atualizados"
git push
```

O GitHub Pages publica a calculadora (`docs/index.html`) em cerca de 1 minuto. Num fork, ative antes em **Settings → Pages**: branch `main`, pasta `/docs`.

## 8. Validar o repositório sem o Databricks (o mesmo que o CI roda)

```text
pip install -r requirements-dev.txt
ruff check .
pytest
python scripts/validar_repositorio.py
```

## Parâmetros

| Parâmetro | Nível | Padrão | Para que serve |
| --- | --- | --- | --- |
| `catalogo` | Job | `reajuste` | Catálogo do Unity Catalog (permite outro em um ambiente de teste) |
| `anos` | Job | `recentes` | Janela de extração do Banco Central: `recentes` (ano corrente, mais o anterior em janeiro e fevereiro), um ano (`2025`) ou intervalo (`2016-2026`) |
| `extrair` | Job | `sim` | `nao` pula as APIs e processa só o que já está na landing |
| `reprocessar` | Job | `nao` | `sim` faz a Silver ignorar a marca da última carga e ler a Bronze inteira (recuperação e conferência completa) |
| `fonte` | Tarefa (`bronze_*`) | `bcb` / `ipea` | Define API, pasta da landing, tabela e checkpoint |
| `indice` | Tarefa (`bronze_*`) | `todos` | Permite reprocessar um único índice |
| `prova_idempotencia` | Tarefa (`silver`) | `sim` | Executa o MERGE uma segunda vez e exige 0 linhas afetadas |

## Onde pode travar (e o que fazer)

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
| Uma tarefa sem extração (`bronze_ipea` com `extrair=nao`) demora minutos em vez de segundos | Espera do serverless para alocar recursos (em 14/12/2026, 314 s numa execução e 17 a 27 s nas outras três) | Nada a fazer se terminar em SUCCESS; se for frequente, rode fora do horário de pico |
| Uma nova execução não começa | `max_concurrent_runs: 1`: já existe uma execução em andamento | Espere a execução atual terminar |
| O selo "Validar repositório" fica vermelho | O ruff, um teste, a validação ou o gitleaks encontrou um problema | Rode `ruff check .`, `pytest` e `python scripts/validar_repositorio.py` na sua máquina: a mensagem diz o arquivo e o problema. Se foi o gitleaks, o log do CI mostra o arquivo e o commit (com o segredo mascarado): troque a credencial exposta e só depois limpe o histórico |

## Estrutura do repositório

```text
indices-reajuste-contratos/
├── .github/workflows/
│   └── validar.yml                  # CI: ruff, pytest, validação e gitleaks a cada push
├── config/
│   └── indices.json                 # catálogo de índices (fonte única)
├── docs/                            # documentação e site do GitHub Pages
│   ├── arquitetura.md               # camadas, objetos do catálogo, garantias e custos
│   ├── como-executar.md             # este documento
│   ├── fontes-e-indices.md          # APIs e catálogo de índices
│   ├── calculadora.md               # modos e fórmula da calculadora
│   ├── decisoes-e-aprendizados.md   # decisões, limitações, desafios e próximos passos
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
└── README.md                        # pergunta, decisões e mapa de evidências
```
