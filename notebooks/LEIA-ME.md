# Notebooks do treinamento

Onze notebooks Databricks, em Python e SQL, com dados sintéticos. Acompanham a [trilha interativa](https://jounimn.github.io/databricks-query-optimization/) e o [guia em PDF](../guia/guia-otimizacao-queries.pdf).

## Como importar

**Opção A: pasta Git (recomendada).** No workspace: **Workspace → Create → Git folder**, informe `https://github.com/jounimn/databricks-query-optimization` e abra a pasta `notebooks`. Os arquivos `.py` aparecem como notebooks.

**Opção B: importar arquivos.** Baixe o repositório (Code → Download ZIP) e, no workspace, use **Import → File** com a pasta `notebooks`.

Depois:

1. Abra [`00_setup_dados`](00_setup_dados.py), ajuste os widgets `catalogo` e `esquema` e rode tudo. Leva poucos minutos com o tamanho padrão.
2. Siga a numeração. Cada notebook começa com `%run ./_comum`, então mantenha todos na mesma pasta.

Sem Unity Catalog: `catalogo = hive_metastore` e, em `pasta_arquivos`, um caminho como `dbfs:/tmp/treino_otimizacao`.

## Conteúdo

| Notebook | Módulo na trilha | Precisa de |
|---|---|---|
| [`_comum`](_comum.py) | Configuração e função `medir()` | |
| [`00_setup_dados`](00_setup_dados.py) | [Cria a base](https://jounimn.github.io/databricks-query-optimization/) | permissão para criar esquema e volume |
| [`01_diagnostico`](01_diagnostico.py) | [1 · Diagnosticar](https://jounimn.github.io/databricks-query-optimization/#modulo-1) | |
| [`02_ler_menos`](02_ler_menos.py) | [2 · Ler menos dados](https://jounimn.github.io/databricks-query-optimization/#modulo-2) | |
| [`03_joins_agregacoes`](03_joins_agregacoes.py) | [3 · Joins e agregações](https://jounimn.github.io/databricks-query-optimization/#modulo-3) | |
| [`04_notebooks_pyspark`](04_notebooks_pyspark.py) | [4 · Notebooks](https://jounimn.github.io/databricks-query-optimization/#modulo-4) | |
| [`05_importacao_inteligente`](05_importacao_inteligente.py) | [5 · Importação](https://jounimn.github.io/databricks-query-optimization/#modulo-5) | Delta Lake |
| [`06_apis_em_notebooks`](06_apis_em_notebooks.py) | [6 · APIs](https://jounimn.github.io/databricks-query-optimization/#modulo-6) | nada: usa API simulada, sem rede |
| [`07_power_bi`](07_power_bi.py) | [7 · Power BI](https://jounimn.github.io/databricks-query-optimization/#modulo-7) | |
| [`08_rotina_custos`](08_rotina_custos.py) | [8 · Custos](https://jounimn.github.io/databricks-query-optimization/#modulo-8) | acesso às tabelas `system.*` |
| [`09_autonomia_manutencao`](09_autonomia_manutencao.py) | [9 · Autonomia](https://jounimn.github.io/databricks-query-optimization/#modulo-9) | Delta Lake |

## Requisitos

- Databricks Runtime 15.4 LTS ou superior.
- Um cluster pequeno basta. Os exemplos foram dimensionados para não pesar em ambiente disputado.

## O que foi testado

Os notebooks rodaram de ponta a ponta em Spark 4.0.1 de código aberto, sem falhas. Os comandos exclusivos do Databricks (`COPY INTO`, `MERGE`, `OPTIMIZE`, `INSERT ... REPLACE WHERE`, `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, restrições, comentários, `CLUSTER BY`) seguem a documentação, mas não puderam ser executados fora da plataforma. As consultas do notebook 08 foram validadas contra tabelas de teste com os nomes de coluna documentados.

Se um comando falhar no seu workspace, o mais provável é diferença de versão do runtime ou de permissão.

## Limpeza

```sql
DROP SCHEMA IF EXISTS main.treino_otimizacao CASCADE;
```
