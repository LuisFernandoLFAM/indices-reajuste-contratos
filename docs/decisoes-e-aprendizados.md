# Decisões, aprendizados e próximos passos

[← Voltar ao README](../README.md)

## Decisões e limitações conhecidas

| Decisão | Motivo |
| --- | --- |
| Fatiamento por índice × ano no Banco Central | Séries diárias exigem datas e aceitam no máximo 10 anos por consulta; o mesmo padrão para as mensais mantém a landing uniforme |
| Data e hora da extração no nome do arquivo | Permite reprocessar o ano corrente quantas vezes for preciso sem perder dados novos nem recarregar arquivos antigos, e guarda o histórico das revisões |
| Datas de extração em UTC | O serverless roda em UTC; uma execução às 23h28 de Brasília grava extração do dia seguinte. A ordem das versões não muda |
| Silver incremental (marca em `silver.controle_carga`) | O volume lido acompanha o que chegou, não o histórico de extrações; `reprocessar=sim` mantém a releitura completa para recuperação |
| Filtro de mudanças antes do MERGE | Sem ele, um MERGE sem alterações ainda reescrevia todos os arquivos da tabela |
| `DECIMAL(18,8)` para valores | Acumulações por multiplicação sem erro de ponto flutuante; cobre as 7 casas do euro |
| Ranking só com anos completos | A defasagem de publicação deixa o ano corrente com meses diferentes por índice |
| Lógica pura em `src/reajuste_lib.py`, fora dos notebooks | Pode ser testada no CI sem Spark e sem Databricks; os notebooks só orquestram e importam dela |
| SQL portável (sem `QUALIFY`) | O mesmo código roda no Databricks e no Spark aberto usado nos testes locais |
| Calculadora estática lendo um JSON exportado | Sem servidor e sem custo; os dados mudam uma vez por mês, então um arquivo atualizado pelo Job basta |
| Pesos da fórmula digitados pelo analista | Os pesos são definidos em cada edital; a página valida a soma e mostra o cálculo passo a passo para conferência |
| Até 4 índices por comparação | Limite em que as cores do gráfico continuam distinguíveis, inclusive para daltônicos; a 3ª e a 4ª linhas também são tracejadas |

**Fora da versão atual:** IST (Anatel, telecom), que não está em nenhuma das duas APIs; índices setoriais da FGV (como os IPAs por segmento), frequentes em fórmulas paramétricas, cujos dados são pagos (a calculadora já aceita fórmulas, mas só com os índices do catálogo); INCC-M (a série existe no SGS, código 7456).

## Principais desafios e aprendizados

| Desafio | Causa | Solução e aprendizado |
| --- | --- | --- |
| `ipca 2026` falhou com `304 Not Modified` sem corpo | Instabilidade intermitente do servidor do Banco Central (a mesma consulta respondia `200` minutos depois) | `304` entrou nas respostas com nova tentativa; a janela do ano corrente termina hoje, e não em 31/12 |
| `size(value)` falhou na Bronze do Ipeadata | Com `inferColumnTypes = false`, o campo `value` é gravado como texto JSON, não como array | `from_json` só na conferência e na Silver; a Bronze continua fiel |
| Datas do ICTI aparentavam 110 meses faltando | Conversão conjunta de `dd/MM/aaaa` (BCB) e `aaaa-MM-dd` (Ipeadata) inverteu dia e mês, sem gerar erro | Cada fonte convertida com o seu formato explícito |
| `\d` em expressão regular dentro de SQL | A barra é removida em textos SQL do Spark; a data de extração viria nula | `[0-9]` no lugar de `\d` |
| Job falhou na conferência landing × Bronze (`dolar 2026`: API 235, Bronze 234) ao rodar duas vezes no mesmo dia | O nome do arquivo tinha só a data: a 2ª execução sobrescreveu o arquivo do dia com a cotação nova, e o Auto Loader não relê arquivo já processado. A conferência pegou a perda | Hora no nome do arquivo (`AAAA-MM-DD_HHMMSS`); a Silver ordena as versões por data e hora |
| `databricks repos create` falhou no Git Bash | O Git Bash converte caminhos iniciados por `/` em caminhos do Windows | Comandos da CLI com `/Workspace/...` executados no PowerShell |

## Próximos passos

- **Atualização automática da calculadora:** hoje a cópia do `painel.json` para o repositório é manual; uma GitHub Action agendada pode buscar o arquivo do volume e publicar.
- **Ranking por uso:** quais índices os contratos públicos mais usam, e qual o mais comum por setor (TI, obras, serviços). A informação está nas cláusulas de reajuste dos contratos (PDFs do PNCP).
- Mais índices: INCC-M, IST e índices setoriais.

## Veja também

- [compras-fab-pncp](https://github.com/LuisFernandoLFAM/compras-fab-pncp): pipeline das compras públicas da Força Aérea Brasileira (PNCP). Este projeto olha o outro lado do contrato: o reajuste.
- [lakehouse-sismico](https://github.com/LuisFernandoLFAM/lakehouse-sismico): pipeline de dados sísmicos (USGS e EMSC) no Databricks, com arquitetura medalhão e Job em bundle.

---

**Autor:** Luis Fernando Araujo Martins ([GitHub](https://github.com/LuisFernandoLFAM)) · Licença [MIT](../LICENSE)
