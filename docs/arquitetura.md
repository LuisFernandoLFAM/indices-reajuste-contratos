# Arquitetura, camadas e garantias

[← Voltar ao README](../README.md)

## Visão geral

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

## Objetos no Unity Catalog

Contagem de linhas em 14/12/2026.

```text
reajuste                          catálogo
├── bronze
│   ├── landing                   volume · JSON das APIs, byte a byte
│   ├── checkpoints               volume · estado do Auto Loader
│   ├── bcb_raw                   1 linha por registro da API e extração · 8.593 linhas
│   └── ipea_raw                  1 linha por arquivo extraído · 5 linhas
├── silver
│   ├── indices_valores           1 linha por índice × data · 6.540 linhas
│   ├── indices_rejeitados        histórico das linhas retiradas pela R2, com o motivo · 0 linhas
│   ├── qualidade_execucoes       resultado das regras: 3 linhas por execução
│   └── controle_carga            marca da leitura incremental: 1 linha por fonte e execução
└── gold
    ├── dim_indices               1 linha por índice · 10 linhas
    ├── indice_mensal             1 linha por índice × mês (número-índice) · 1.309 linhas
    ├── variacao_12m              1 linha por índice × mês (reajuste em 12 meses) · 1.189 linhas
    ├── comparativo_anual         1 linha por índice × ano · 110 linhas
    └── exportacoes               volume · painel.json da calculadora
```

A Bronze acumula todas as extrações (é o histórico); a Silver guarda só a versão mais recente de cada índice × data.

## Landing

Arquivos JSON gravados **byte a byte**, exatamente como a API respondeu:

```text
/Volumes/reajuste/bronze/landing/
    bcb/<indice>/ano=<ano>/extracao=<AAAA-MM-DD_HHMMSS>.json
    ipea/<indice>/extracao=<AAAA-MM-DD_HHMMSS>.json
```

A data e a hora da extração (UTC) no nome do arquivo fazem cada execução gerar um arquivo novo (o Auto Loader não relê um arquivo já processado, mesmo sobrescrito) e mantêm o histórico de cada extração. A carga inicial gravou 99 arquivos do Banco Central (9 índices × 11 anos) e 1 do Ipeadata.

## Bronze

Auto Loader com `trigger(availableNow=True)`, uma tabela e um checkpoint por fonte. Os valores ficam como texto, fiéis à origem (`cloudFiles.inferColumnTypes = false`), com as colunas de linhagem `_arquivo` e `_carregado_em`.

| Tabela | Grão | Carga inicial |
| --- | --- | --- |
| `bronze.bcb_raw` | Um registro da API por índice, data e extração | 6.401 registros |
| `bronze.ipea_raw` | Um arquivo por extração (registros no campo `value`, texto JSON) | 1 arquivo, 166 registros |

## Silver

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

### Leitura incremental

A Silver lê da Bronze só as linhas carregadas depois da última carga concluída: a marca (maior `_carregado_em` já processado, por fonte) fica em `silver.controle_carga`. O filtro vem antes de unir as duas fontes e, no Ipeadata, antes de abrir o JSON; como a Bronze é Delta, os arquivos antigos nem são lidos. A marca só avança depois de todas as conferências: se o Job falhar no meio, a próxima execução relê o mesmo lote. Com `reprocessar=sim`, a Bronze inteira é lida (recuperação e balanço completo).

Prova de 14/12/2026, com os dados reais:

| Execução | Modo | Linhas da Bronze lidas (BCB / Ipeadata) | Silver |
| --- | --- | --- | --- |
| 1ª com o código novo (`extrair=nao`) | completo (ainda sem marca) | 8.041 / 4 | 6.538 |
| Sem dado novo (`extrair=nao`) | incremental | **0 / 0** | 6.538 |
| Com extração | incremental | **552 / 1** (exatamente o que a Bronze cresceu) | 6.540 |
| `reprocessar=sim` | completo | 8.593 / 5 | 6.540 (igual à incremental) |

Com esse volume, o tempo da tarefa `silver` quase não muda (40 a 62 s): o que pesa é a partida do serverless e as conferências. A diferença está nas linhas lidas, que agora acompanham o que chegou, e não o histórico de extrações.

## Qualidade

As regras partiram do comportamento real das APIs, medido na sondagem. O resultado de cada execução fica em `silver.qualidade_execucoes`.

| Regra | Evidência que motivou | Tratamento | Violações (10/12) |
| --- | --- | --- | --- |
| **R1** · mês ainda não encerrado | A Selic do mês corrente chega parcial (0,31% em 08/12, 0,36% em 09/12) | **Marca** (`mes_fechado = false`); fica fora da Gold | 17 linhas |
| **R2** · valor que não converte para número | O Banco Central envia o valor como texto | **Retira** da Silver, para `silver.indices_rejeitados` com o motivo | 0 |
| **R3** · mês faltando em série mensal | Um mês ausente quebraria o número-índice sem erro aparente | **Falha o Job** antes de gravar | 0 |

As regras são genéricas: valem para qualquer índice novo sem configuração. Uma rejeição da R2 numa série mensal deixa o mês vazio e aciona a R3, o que é intencional.

**Valores negativos são mantidos:** um índice de preços negativo é deflação. Entre 2016 e 2026 houve 34 meses negativos no IGP-DI, 33 no IGP-M, 16 no INPC, 14 no IPC-Fipe, 13 no IPCA, 10 no ICTI e 1 no INCC.

## Gold

Todas as tabelas são recriadas a cada execução (`CREATE OR REPLACE`), com `COMMENT` na tabela e nas colunas, e usam só meses fechados.

| Tabela | Grão | Pergunta |
| --- | --- | --- |
| `gold.dim_indices` | Índice | O que é cada índice e em que contrato aparece? |
| `gold.indice_mensal` | Índice × mês | Quanto um índice variou entre dois meses quaisquer? (número-índice, base 100) |
| `gold.variacao_12m` | Índice × mês | Qual o reajuste de um contrato com aniversário no mês? |
| `gold.comparativo_anual` | Índice × ano | Quais índices mais encareceram em cada ano, e quais oscilam mais? |

O número-índice acumula as variações mensais com `exp(sum(ln(1 + v)))` numa função de janela. Para o câmbio, a variação mensal é a da cotação média do mês.

## Como o pipeline garante o que promete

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

## Custos que vão além do dinheiro

O Free Edition não cobra em dinheiro, mas todo processamento consome a cota diária de computação. Em uma conta de nuvem, esse mesmo consumo vira fatura. E, em contratos, um dado errado custa mais caro do que qualquer processamento. O pipeline trata dos dois custos.

## Custo computacional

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

## Custo do dado errado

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
