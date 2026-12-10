# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Ler menos dados
# MAGIC
# MAGIC [Trilha interativa, módulo 2](https://jounimn.github.io/databricks-query-optimization/#modulo-2) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** reduzir o que a consulta lê do storage. É onde está o maior ganho com o menor esforço.
# MAGIC
# MAGIC As tabelas ficam em arquivos Parquet, que são **colunares**: cada coluna é gravada separada, e cada arquivo guarda o mínimo e o máximo de cada coluna.
# MAGIC Disso saem as duas regras do módulo:
# MAGIC
# MAGIC - **Menos colunas** = menos bytes lidos de cada arquivo.
# MAGIC - **Filtro direto na coluna** = arquivos inteiros pulados pelo mínimo/máximo.
# MAGIC
# MAGIC **Sobre os tempos.** Com 2 milhões de linhas as diferenças em segundos são pequenas, e a primeira execução de cada célula inclui aquecimento.
# MAGIC Olhe também **bytes lidos** e **arquivos pulados** no Query Profile ou na Spark UI: essas métricas não dependem de quem mais está usando o cluster.
# MAGIC Em tabelas reais, com centenas de milhões de linhas, a mesma proporção vira minutos.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `SELECT *` × colunas nomeadas
# MAGIC
# MAGIC A tabela `chamadas` tem a coluna `observacao`, com 256 caracteres por linha. Quem pede `*` paga por ela.

# COMMAND ----------

tudo = spark.sql("SELECT * FROM chamadas WHERE data_ref >= DATE'2026-06-01'")
so_o_necessario = spark.sql("""
    SELECT id_chamada, data_ref, fila, canal, status, tma_seg
    FROM chamadas WHERE data_ref >= DATE'2026-06-01'""")

t1 = medir("SELECT *", tudo)
t2 = medir("6 colunas nomeadas", so_o_necessario)

# COMMAND ----------

# MAGIC %md
# MAGIC **Por quê.** Com colunas nomeadas, o motor nem abre os blocos de `observacao`, `protocolo` e das demais.
# MAGIC O efeito aumenta no Power BI em modo Import (módulo 7): cada coluna a mais é lida, trafegada e guardada em memória a cada refresh.
# MAGIC
# MAGIC **Regra prática:** `SELECT *` só com `LIMIT` pequeno, para olhar a cara do dado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Filtro que pula arquivos × filtro que lê tudo
# MAGIC
# MAGIC Três jeitos de pedir "outubro de 2026". Só o último permite pular arquivos.

# COMMAND ----------

f_texto = spark.sql("""
    SELECT count(*) AS n FROM chamadas
    WHERE CAST(data_ref AS STRING) LIKE '2026-10%'""")

f_funcao = spark.sql("""
    SELECT count(*) AS n FROM chamadas
    WHERE year(dt_inicio) = 2026 AND month(dt_inicio) = 10""")

f_intervalo = spark.sql("""
    SELECT count(*) AS n FROM chamadas
    WHERE data_ref >= DATE'2026-10-01' AND data_ref < DATE'2026-11-01'""")

medir("data convertida em texto + LIKE", f_texto)
medir("year() e month() na coluna", f_funcao)
medir("intervalo direto em data_ref", f_intervalo)
assert f_texto.first().n == f_funcao.first().n == f_intervalo.first().n

# COMMAND ----------

# MAGIC %md
# MAGIC **Por quê.** O arquivo guarda `min(data_ref)` e `max(data_ref)`. Com `data_ref >= X AND data_ref < Y` o motor compara o intervalo pedido com o intervalo do arquivo e descarta o arquivo sem abrir.
# MAGIC Quando a coluna está dentro de uma função, o motor não sabe o resultado sem ler cada linha.
# MAGIC
# MAGIC **Padrão a decorar:** coluna pura de um lado, valor constante do outro. Mova a conta para o lado do valor.
# MAGIC
# MAGIC | Em vez de | Escreva |
# MAGIC |---|---|
# MAGIC | `year(data_ref) = 2026` | `data_ref >= DATE'2026-01-01' AND data_ref < DATE'2027-01-01'` |
# MAGIC | `date_format(dt, 'yyyy-MM') = '2026-10'` | `dt >= '2026-10-01' AND dt < '2026-11-01'` |
# MAGIC | `datediff(current_date(), data_ref) <= 7` | `data_ref >= current_date() - INTERVAL 7 DAYS` |
# MAGIC | `upper(status) = 'RESOLVIDA'` | `status = 'resolvida'` (padronize na carga) |
# MAGIC | `valor * 1.1 > 1000` | `valor > 1000 / 1.1` |
# MAGIC
# MAGIC Usar `<` no limite superior, e não `BETWEEN ... AND '2026-10-31'`, evita perder as chamadas do dia 31 depois da meia-noite quando a coluna é timestamp.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. O tipo da coluna importa
# MAGIC
# MAGIC Em `chamadas_bruta` a data está como texto e a tabela não tem organização física. A mesma pergunta custa mais.

# COMMAND ----------

bruta = spark.sql("""
    SELECT fila, count(*) AS n FROM chamadas_bruta
    WHERE to_date(dt_inicio) >= DATE'2026-10-01' AND to_date(dt_inicio) < DATE'2026-11-01'
    GROUP BY fila""")

limpa = spark.sql("""
    SELECT fila, count(*) AS n FROM chamadas
    WHERE data_ref >= DATE'2026-10-01' AND data_ref < DATE'2026-11-01'
    GROUP BY fila""")

medir("tabela bruta, data em texto", bruta)
medir("tabela limpa, DATE com clustering", limpa)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lição para quem mantém tabela:** converta tipos **uma vez, na carga** (módulo 5). Cada consumidor que faz `to_date()` por conta própria repete o custo e impede o salto de arquivos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `LIMIT` não é desconto
# MAGIC
# MAGIC `LIMIT 10` sozinho é barato: o motor para de ler cedo. Com `ORDER BY`, agregação ou `DISTINCT` antes, a tabela inteira é processada para depois sobrarem 10 linhas.

# COMMAND ----------

medir("LIMIT 10 simples", spark.sql("SELECT id_chamada, dt_inicio, fila FROM chamadas LIMIT 10"))
medir("ORDER BY na tabela toda + LIMIT 10",
      spark.sql("SELECT id_chamada, dt_inicio, fila FROM chamadas ORDER BY dt_inicio DESC LIMIT 10"))
medir("filtro de data + ORDER BY + LIMIT 10", spark.sql("""
      SELECT id_chamada, dt_inicio, fila FROM chamadas
      WHERE data_ref >= DATE'2026-11-29'
      ORDER BY dt_inicio DESC LIMIT 10"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Desenvolva numa fatia, rode completo uma vez
# MAGIC
# MAGIC Enquanto a lógica ainda está mudando, trabalhe em um dia ou numa amostra. Cada tentativa custa centésimos do custo total.
# MAGIC O cluster disputado agradece: um desperdício comum é a consulta inteira rodando dez vezes até a lógica acertar.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW chamadas_dev AS
# MAGIC SELECT id_chamada, id_cliente, data_ref, fila, canal, status, tma_seg, nota_csat
# MAGIC FROM chamadas
# MAGIC WHERE data_ref = DATE'2026-11-10'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT fila, count(*) AS chamadas, round(avg(tma_seg)) AS tma, round(avg(nota_csat), 2) AS csat
# MAGIC FROM chamadas_dev
# MAGIC GROUP BY fila
# MAGIC ORDER BY chamadas DESC

# COMMAND ----------

# MAGIC %md
# MAGIC Para amostra aleatória da tabela toda existe `TABLESAMPLE`. Ele ainda lê os arquivos, mas reduz tudo o que vem depois (joins, agregações).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT canal, count(*) * 100 AS chamadas_estimadas
# MAGIC FROM chamadas TABLESAMPLE (1 PERCENT)
# MAGIC GROUP BY canal

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Perguntas que os metadados respondem
# MAGIC
# MAGIC Antes de varrer a tabela para saber tamanho ou período, pergunte aos metadados.
# MAGIC `DESCRIBE DETAIL` devolve tamanho e número de arquivos sem ler nenhuma linha.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL chamadas

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Exercício
# MAGIC
# MAGIC Um analista quer o TMA e o volume por fila e canal das chamadas de voz e chat dos últimos 30 dias da base (a base termina em 30/11/2026).
# MAGIC Ele escreveu a consulta abaixo. Encontre pelo menos três problemas, reescreva e compare com `medir()`.

# COMMAND ----------

original = spark.sql("""
    SELECT fila, canal, avg(tma_seg) AS tma, count(*) AS chamadas
    FROM (SELECT * FROM chamadas_bruta ORDER BY dt_inicio)
    WHERE datediff(DATE'2026-11-30', to_date(dt_inicio)) < 30
      AND lower(canal) IN ('voz', 'chat')
    GROUP BY fila, canal""")
medir("exercício, original", original)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC 1. **Tabela errada:** `chamadas_bruta` tem duplicatas e data em texto. A tabela limpa é `chamadas`. (Com a bruta, o volume sai inflado em cerca de 5%.)
# MAGIC 2. **`ORDER BY` na subconsulta:** ordenar antes de agregar não muda o resultado e é trabalho perdido.
# MAGIC 3. **Função na coluna de data:** troque por intervalo direto em `data_ref`.
# MAGIC 4. **`lower(canal)`:** o dado já está padronizado.

# COMMAND ----------

corrigida = spark.sql("""
    SELECT fila, canal, avg(tma_seg) AS tma, count(*) AS chamadas
    FROM chamadas
    WHERE data_ref > DATE'2026-11-30' - INTERVAL 30 DAYS AND data_ref <= DATE'2026-11-30'
      AND canal IN ('voz', 'chat')
    GROUP BY fila, canal""")
medir("exercício, corrigida", corrigida)
