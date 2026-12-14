# Calculadora de reajuste

[← Voltar ao README](../README.md)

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
