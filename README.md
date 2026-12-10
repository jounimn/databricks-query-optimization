# Otimização de queries no Databricks, Spark e Power BI

Treinamento para as áreas que consomem dados escreverem consultas, notebooks, cargas e relatórios que pesam menos num cluster disputado, e para conseguirem manter as próprias tabelas.

| Peça | O que é | Abrir |
|---|---|---|
| **Trilha interativa** | Dez módulos com conceito, diagrama, código antes e depois, exercício e quiz. Roteiros por perfil. | [jounimn.github.io/databricks-query-optimization](https://jounimn.github.io/databricks-query-optimization/) |
| **Guia em PDF** | A referência completa, com fontes e com o que foi e não foi verificado. | [guia/guia-otimizacao-queries.pdf](guia/guia-otimizacao-queries.pdf) |
| **Notebooks** | Onze notebooks Databricks com dados sintéticos de SAC, financeiro, custos e RH. | [notebooks/](notebooks/) |

![Os quatro pontos de custo de uma query](img/custos.svg)

Toda otimização do treinamento reduz um destes quatro pontos: leitura, shuffle, uso do driver ou tempo ocioso.

## Começar em 10 minutos

1. **Crie a base de dados sintética.** No Databricks, importe a pasta [`notebooks/`](notebooks/) (instruções em [notebooks/LEIA-ME.md](notebooks/LEIA-ME.md)) e rode [`00_setup_dados`](notebooks/00_setup_dados.py). Ele chama [`_comum`](notebooks/_comum.py), que define catálogo, esquema e a função de medição.
2. **Abra a [trilha](https://jounimn.github.io/databricks-query-optimization/)**, escolha seu perfil e siga o roteiro.
3. **Em cada módulo**, leia o conceito na trilha e rode o notebook correspondente no seu workspace.

## Os dois arquivos que criam a base

| Arquivo | Papel |
|---|---|
| [`notebooks/_comum.py`](notebooks/_comum.py) | Widgets `catalogo`, `esquema` e `pasta_arquivos`; cria o esquema e o volume; define `medir()`. Todos os outros notebooks começam com `%run ./_comum`. |
| [`notebooks/00_setup_dados.py`](notebooks/00_setup_dados.py) | Gera as tabelas `chamadas`, `chamadas_bruta`, `clientes`, `faturas`, `custos`, `centros_custo`, `atendentes` e `folha`, e os CSV do módulo de importação. Padrão: 2 milhões de chamadas. |

Nenhum dado é real. A base tem três características plantadas de propósito: uma chave desbalanceada (`id_cliente = -1` em 15% das chamadas), uma coluna pesada (`observacao`) e 5% de linhas duplicadas na tabela bruta.

## Módulos

| # | Módulo | Trilha | Notebook | No guia |
|---|---|---|---|---|
| 0 | Por que o cluster fica disputado | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-0) | conceitual | Módulo 0 |
| 1 | Diagnosticar antes de otimizar | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-1) | [`01_diagnostico`](notebooks/01_diagnostico.py) | Módulo 1 |
| 2 | Ler menos dados | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-2) | [`02_ler_menos`](notebooks/02_ler_menos.py) | Módulo 2 |
| 3 | Joins e agregações | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-3) | [`03_joins_agregacoes`](notebooks/03_joins_agregacoes.py) | Módulo 3 |
| 4 | Notebooks PySpark e Pandas | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-4) | [`04_notebooks_pyspark`](notebooks/04_notebooks_pyspark.py) | Módulo 4 |
| 5 | Importação inteligente | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-5) | [`05_importacao_inteligente`](notebooks/05_importacao_inteligente.py) | Módulo 5 |
| 6 | Chamadas de API em notebooks | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-6) | [`06_apis_em_notebooks`](notebooks/06_apis_em_notebooks.py) | Módulo 6 |
| 7 | Power BI sobre Databricks | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-7) | [`07_power_bi`](notebooks/07_power_bi.py) | Módulo 7 |
| 8 | Rotina de custos | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-8) | [`08_rotina_custos`](notebooks/08_rotina_custos.py) | Módulo 8 |
| 9 | Autonomia e manutenção | [abrir](https://jounimn.github.io/databricks-query-optimization/#modulo-9) | [`09_autonomia_manutencao`](notebooks/09_autonomia_manutencao.py) | Módulo 9 |

A numeração é a mesma nas três peças. Cada notebook traz, no topo, o link para o seu módulo na trilha e para o guia.

## Roteiros por perfil

| Perfil | Módulos, na ordem | Leitura e prática (estimativa) |
|---|---|---|
| Analista SQL | 0 → 1 → 2 → 3 → 9 | 3 h 30 |
| Notebooks (PySpark ou Pandas) | 0 → 1 → 2 → 3 → 4 → 5 → 6 | 5 h 10 |
| Power BI | 0 → 1 → 2 → 7 → 9 | 3 h 25 |
| Dono de dados da área | 0 a 9 | 7 h 30 |

## Estrutura do repositório

```
index.html                         trilha interativa (GitHub Pages), arquivo único
img/                               diagramas em SVG usados pela trilha e por este README
guia/guia-otimizacao-queries.pdf   guia escrito
notebooks/                         _comum, 00_setup_dados e os nove notebooks de módulo
ferramentas/gerar_svg.py           script que gera os diagramas
handover.md                        como manter este repositório
```

## Requisitos

- Databricks Runtime 15.4 LTS ou superior.
- Unity Catalog recomendado. Sem ele, use `catalogo = hive_metastore` e informe `pasta_arquivos`.
- O notebook 08 precisa de acesso às tabelas `system.*`, que um administrador libera.

## O que foi testado

- Os notebooks rodaram de ponta a ponta em Spark 4.0.1 de código aberto, sem falhas.
- Os comandos exclusivos de Delta Lake e do Databricks (`COPY INTO`, `MERGE`, `OPTIMIZE`, `INSERT ... REPLACE WHERE`, `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, restrições, comentários, `CLUSTER BY`) seguem a documentação, mas não foram executados fora da plataforma.
- As consultas de custo foram validadas contra tabelas de teste com os nomes de coluna documentados: sintaxe e colunas, não números.
- Os tempos citados vêm de tabela pequena, fora do Databricks. Mostram direção, não magnitude.
- O comportamento de query folding do Power BI com o conector do Databricks não foi testado. O módulo 7 ensina a conferir.

Detalhes e fontes na última seção do [guia](guia/guia-otimizacao-queries.pdf).

## Manutenção

Veja [handover.md](handover.md).
