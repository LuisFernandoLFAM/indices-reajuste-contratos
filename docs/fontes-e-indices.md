# Fontes de dados e catálogo de índices

[← Voltar ao README](../README.md)

## Fontes de dados

| Fonte | API | Autenticação | Fatiamento |
| --- | --- | --- | --- |
| Banco Central (SGS) | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados` | Nenhuma | Índice × ano (consultas limitadas a 10 anos; séries diárias exigem datas) |
| Ipeadata | `https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='...')` | Nenhuma | Índice (a série vem completa; o filtro de datas é ignorado) |

O comportamento real das duas APIs foi testado antes da construção, no notebook [`notebooks/00_contrato_apis.py`](../notebooks/00_contrato_apis.py).

## Catálogo de índices

A lista de índices vive em [`config/indices.json`](../config/indices.json), versionada no Git. É a fonte única: a Bronze lê dali o que extrair, a Silver a periodicidade e a Gold o catálogo. Acrescentar um índice é acrescentar uma linha nesse arquivo.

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
