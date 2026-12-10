# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Diagnosticar antes de otimizar
# MAGIC
# MAGIC [Trilha interativa, módulo 1](https://jounimn.github.io/databricks-query-optimization/#modulo-1) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** ao final você sabe responder, para qualquer consulta, *quanto ela leu*, *onde gastou tempo* e *o que mudar primeiro*.
# MAGIC
# MAGIC Otimizar sem medir é chute. A ordem é sempre:
# MAGIC
# MAGIC 1. **Antes de rodar:** `EXPLAIN` mostra o plano. Custa quase nada.
# MAGIC 2. **Depois de rodar:** o Query Profile (SQL warehouse) ou a Spark UI (cluster de notebooks) mostram o que aconteceu de verdade.
# MAGIC 3. **Na rotina:** o histórico de queries mostra o que pesa todo dia (módulo 8).

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lendo um plano com `EXPLAIN FORMATTED`
# MAGIC
# MAGIC O plano se lê **de baixo para cima**: primeiro a leitura da tabela, depois filtros, depois agregações.
# MAGIC Procure quatro coisas:
# MAGIC
# MAGIC | No plano | Significa | Bom sinal |
# MAGIC |---|---|---|
# MAGIC | `ReadSchema` | colunas lidas do arquivo | só as colunas que você usa |
# MAGIC | `PushedFilters` / `DataFilters` | filtros aplicados na leitura | seu filtro de data aparece aqui |
# MAGIC | `Exchange` | shuffle: dados trocando de máquina | poucos, e depois de filtrar |
# MAGIC | `BroadcastHashJoin` × `SortMergeJoin` | estratégia do join | broadcast quando um lado é pequeno |

# COMMAND ----------

# MAGIC %sql
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT fila, count(*) AS chamadas, avg(tma_seg) AS tma_medio
# MAGIC FROM chamadas
# MAGIC WHERE data_ref >= DATE'2026-10-01' AND data_ref < DATE'2026-11-01'
# MAGIC   AND canal = 'voz'
# MAGIC GROUP BY fila

# COMMAND ----------

# MAGIC %md
# MAGIC Agora a mesma pergunta escrita de um jeito comum, com função em volta da coluna de data e `SELECT *` numa subconsulta.
# MAGIC Compare `ReadSchema` e os filtros: o filtro de data deixa de ser uma comparação direta com a coluna.

# COMMAND ----------

# MAGIC %sql
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT fila, count(*) AS chamadas, avg(tma_seg) AS tma_medio
# MAGIC FROM (SELECT * FROM chamadas)
# MAGIC WHERE date_format(dt_inicio, 'yyyy-MM') = '2026-10'
# MAGIC   AND canal = 'voz'
# MAGIC GROUP BY fila

# COMMAND ----------

# MAGIC %md
# MAGIC **O que observar**
# MAGIC
# MAGIC - Nas duas versões o `ReadSchema` traz só as colunas usadas: o otimizador elimina o `SELECT *` da subconsulta quando há uma agregação por cima. O `SELECT *` custa caro quando é o **resultado final** (módulo 2).
# MAGIC - Na primeira versão o filtro `data_ref >= ... AND data_ref < ...` aparece como filtro de leitura. Como a tabela está organizada por `data_ref`, o Databricks pula os arquivos de outros meses.
# MAGIC - Na segunda versão o filtro vira `date_format(dt_inicio, ...) = '2026-10'`. O motor precisa ler todas as linhas, calcular a função e só então descartar.
# MAGIC
# MAGIC Em PySpark o equivalente é `df.explain(mode="formatted")`.

# COMMAND ----------

df = (spark.table("chamadas")
      .where("data_ref >= '2026-10-01' AND data_ref < '2026-11-01' AND canal = 'voz'")
      .groupBy("fila").count())
df.explain(mode="formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Medindo de verdade
# MAGIC
# MAGIC `medir()` (definida em `_comum`) executa a consulta inteira sem trazer linhas ao driver.
# MAGIC Rode cada versão duas vezes: a primeira execução inclui aquecimento de cache.

# COMMAND ----------

boa = spark.sql("""
    SELECT fila, count(*) AS chamadas, avg(tma_seg) AS tma_medio
    FROM chamadas
    WHERE data_ref >= DATE'2026-10-01' AND data_ref < DATE'2026-11-01' AND canal = 'voz'
    GROUP BY fila""")

ruim = spark.sql("""
    SELECT fila, count(*) AS chamadas, avg(tma_seg) AS tma_medio
    FROM chamadas
    WHERE date_format(dt_inicio, 'yyyy-MM') = '2026-10' AND canal = 'voz'
    GROUP BY fila""")

t_ruim = medir("função na coluna de data", ruim)
t_boa = medir("intervalo direto na coluna", boa)

# COMMAND ----------

# MAGIC %md
# MAGIC As duas consultas devolvem o mesmo resultado. Confira sempre: otimização que muda o número não é otimização.

# COMMAND ----------

assert sorted(boa.collect()) == sorted(ruim.collect()), "As duas versões deveriam devolver o mesmo resultado"
print("Resultados idênticos.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Conhecendo a tabela antes de consultar
# MAGIC
# MAGIC `DESCRIBE DETAIL` responde em um segundo o que muita gente descobre com um `SELECT count(*)` de cinco minutos:
# MAGIC tamanho em bytes, número de arquivos e as colunas de clustering.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL chamadas

# COMMAND ----------

# MAGIC %md
# MAGIC `DESCRIBE HISTORY` mostra quem escreveu na tabela, quando e com qual operação. Útil para saber se a tabela é atualizada todo dia ou se está parada.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY chamadas LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Depois de rodar: onde clicar
# MAGIC
# MAGIC **SQL warehouse (editor SQL, Power BI, DBeaver)**
# MAGIC Menu lateral **Query History** → clique na query → **See query profile**.
# MAGIC
# MAGIC **Notebook em cluster**
# MAGIC Abaixo da célula, expanda **Spark Jobs** → **View** abre a Spark UI. Use a aba **SQL / DataFrame**.
# MAGIC
# MAGIC **O que ler, nesta ordem**
# MAGIC
# MAGIC | Métrica | Pergunta | Se estiver ruim |
# MAGIC |---|---|---|
# MAGIC | Linhas lidas × linhas devolvidas | Li 50 milhões para devolver 12? | Filtrar mais cedo, usar tabela agregada (módulos 2 e 9) |
# MAGIC | Arquivos lidos × arquivos pulados | O filtro pulou arquivos? | Filtrar pela coluna de clustering, sem função (módulo 2) |
# MAGIC | Bytes de shuffle | Quanto dado trocou de máquina? | Agregar antes do join, rever chaves (módulo 3) |
# MAGIC | Spill para disco | Faltou memória numa etapa? | Reduzir linhas e colunas antes do join ou da ordenação |
# MAGIC | Tempo em fila | A query esperou recurso? | O problema é concorrência, não a query (módulos 0 e 8) |
# MAGIC
# MAGIC Uma query que passou 4 minutos em fila e 20 segundos executando não melhora com reescrita.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Exercício
# MAGIC
# MAGIC A consulta abaixo calcula o volume diário de chamadas abandonadas em novembro de 2026.
# MAGIC
# MAGIC 1. Rode o `EXPLAIN FORMATTED` dela.
# MAGIC 2. Responda: quais colunas são lidas? O filtro de data chega à leitura? Quantos `Exchange` existem?
# MAGIC 3. Reescreva para que o filtro de data seja aplicado na leitura e meça as duas versões com `medir()`.

# COMMAND ----------

exercicio = spark.sql("""
    SELECT CAST(dt_inicio AS DATE) AS dia, count(*) AS abandonadas
    FROM chamadas
    WHERE year(dt_inicio) = 2026 AND month(dt_inicio) = 11
      AND upper(status) = 'ABANDONADA'
    GROUP BY CAST(dt_inicio AS DATE)""")
exercicio.explain(mode="formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC - `data_ref` já existe e é a coluna de clustering: use-a no filtro e no agrupamento.
# MAGIC - `upper(status)` é desnecessário: o valor na tabela já é minúsculo. Função em coluna de filtro só quando o dado exige.

# COMMAND ----------

solucao = spark.sql("""
    SELECT data_ref AS dia, count(*) AS abandonadas
    FROM chamadas
    WHERE data_ref >= DATE'2026-11-01' AND data_ref < DATE'2026-12-01'
      AND status = 'abandonada'
    GROUP BY data_ref""")

medir("exercício, versão original", exercicio)
medir("exercício, versão corrigida", solucao)
assert sorted(exercicio.collect()) == sorted(solucao.collect())
