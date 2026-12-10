# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Joins e agregações
# MAGIC
# MAGIC [Trilha interativa, módulo 3](https://jounimn.github.io/databricks-query-optimization/#modulo-3) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** reduzir shuffle. JOIN, GROUP BY, DISTINCT e funções de janela obrigam o cluster a redistribuir linhas entre máquinas. Quanto menos linhas e colunas chegam a essa etapa, menos custa.
# MAGIC
# MAGIC Dois erros deste módulo não são só lentos: **devolvem número errado**. Estão marcados com ⚠.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. ⚠ Join que multiplica linhas (fan-out)
# MAGIC
# MAGIC Pergunta: *quantas chamadas e quanto faturamento teve cada segmento de cliente em 2026?*
# MAGIC
# MAGIC Um cliente tem várias chamadas **e** várias faturas. Juntar as duas tabelas pelo cliente cria uma linha para cada par (chamada, fatura).
# MAGIC Um cliente com 30 chamadas e 20 faturas vira 600 linhas, e as somas saem infladas.

# COMMAND ----------

errado = spark.sql("""
    SELECT cl.segmento,
           count(c.id_chamada) AS chamadas,
           sum(f.valor)        AS faturamento
    FROM clientes cl
    JOIN chamadas c ON c.id_cliente = cl.id_cliente AND c.data_ref >= DATE'2026-01-01'
    JOIN faturas  f ON f.id_cliente = cl.id_cliente AND f.dt_emissao >= DATE'2026-01-01'
    GROUP BY cl.segmento""")

certo = spark.sql("""
    WITH ch AS (
      SELECT id_cliente, count(*) AS chamadas
      FROM chamadas
      WHERE data_ref >= DATE'2026-01-01' AND id_cliente <> -1
      GROUP BY id_cliente
    ),
    ft AS (
      SELECT id_cliente, sum(valor) AS faturamento
      FROM faturas
      WHERE dt_emissao >= DATE'2026-01-01'
      GROUP BY id_cliente
    )
    SELECT cl.segmento,
           sum(ch.chamadas)    AS chamadas,
           sum(ft.faturamento) AS faturamento
    FROM clientes cl
    LEFT JOIN ch ON ch.id_cliente = cl.id_cliente
    LEFT JOIN ft ON ft.id_cliente = cl.id_cliente
    GROUP BY cl.segmento""")

medir("join direto dos dois fatos (errado)", errado)
medir("agrega cada fato, depois junta (certo)", certo)

# COMMAND ----------

display(errado.orderBy("segmento"))

# COMMAND ----------

display(certo.orderBy("segmento"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Por quê.** Cada fato tem seu próprio grão (uma linha por chamada, uma linha por fatura). Para cruzar dois fatos, leve os dois **ao mesmo grão** antes do join, aqui o cliente.
# MAGIC O join passa a ser de uma linha por cliente de cada lado: menos shuffle e número correto.
# MAGIC
# MAGIC **Como desconfiar:** conte as linhas antes e depois do join. Se o resultado tem mais linhas que a maior das tabelas, há fan-out.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ⚠ `LEFT JOIN` com filtro da tabela da direita no `WHERE`
# MAGIC
# MAGIC Pergunta: *para cada atendente, quantas chamadas de ouvidoria atendeu em novembro?* Quem não atendeu nenhuma deve aparecer com zero.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Filtro no WHERE: o LEFT JOIN vira INNER JOIN e os atendentes sem chamada somem
# MAGIC SELECT count(*) AS atendentes_no_resultado
# MAGIC FROM (
# MAGIC   SELECT a.id_atendente, count(c.id_chamada) AS chamadas
# MAGIC   FROM atendentes a
# MAGIC   LEFT JOIN chamadas c ON c.id_atendente = a.id_atendente
# MAGIC   WHERE c.fila = 'ouvidoria' AND c.data_ref >= DATE'2026-11-01'
# MAGIC   GROUP BY a.id_atendente
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Filtro no ON: todos os atendentes permanecem, e a tabela de chamadas é filtrada antes do join
# MAGIC SELECT count(*) AS atendentes_no_resultado
# MAGIC FROM (
# MAGIC   SELECT a.id_atendente, count(c.id_chamada) AS chamadas
# MAGIC   FROM atendentes a
# MAGIC   LEFT JOIN chamadas c
# MAGIC          ON c.id_atendente = a.id_atendente
# MAGIC         AND c.fila = 'ouvidoria' AND c.data_ref >= DATE'2026-11-01'
# MAGIC   GROUP BY a.id_atendente
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC **Por quê.** No `LEFT JOIN`, quem não tem par fica com `NULL` nas colunas da direita. Um `WHERE c.fila = ...` descarta justamente essas linhas.
# MAGIC Condições sobre a tabela da direita vão no `ON`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tabela pequena no join: broadcast
# MAGIC
# MAGIC Quando um lado do join é pequeno (dimensões como `atendentes` e `centros_custo`), o Spark envia a tabela pequena inteira para cada executor e evita o shuffle da tabela grande.
# MAGIC Isso costuma ser automático. No Databricks a execução adaptativa (AQE) troca para broadcast em tempo de execução quando um lado tem até 30 MB.
# MAGIC
# MAGIC Confira no plano: `BroadcastHashJoin` é o que você quer ver. `SortMergeJoin` com uma dimensão pequena indica estatística faltando.

# COMMAND ----------

tma_diretoria = spark.sql("""
    SELECT cc.diretoria, cc.area, count(*) AS chamadas, round(avg(c.tma_seg)) AS tma
    FROM chamadas c
    JOIN atendentes a     ON a.id_atendente = c.id_atendente
    JOIN centros_custo cc ON cc.id_centro_custo = a.id_centro_custo
    WHERE c.data_ref >= DATE'2026-11-01'
    GROUP BY cc.diretoria, cc.area""")
tma_diretoria.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC Se o plano mostrar `SortMergeJoin` para uma dimensão que você sabe ser pequena, dê a dica explicitamente.
# MAGIC Use com critério: forçar broadcast de tabela grande derruba o driver.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT /*+ BROADCAST(a), BROADCAST(cc) */
# MAGIC        cc.diretoria, count(*) AS chamadas
# MAGIC FROM chamadas c
# MAGIC JOIN atendentes a     ON a.id_atendente = c.id_atendente
# MAGIC JOIN centros_custo cc ON cc.id_centro_custo = a.id_centro_custo
# MAGIC WHERE c.data_ref >= DATE'2026-11-01'
# MAGIC GROUP BY cc.diretoria

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Chave desbalanceada (skew)
# MAGIC
# MAGIC Num shuffle, todas as linhas com a mesma chave vão para a mesma tarefa. Se uma chave concentra muito volume, uma tarefa fica gigante e segura a query inteira.
# MAGIC
# MAGIC Veja a distribuição de `id_cliente`:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT id_cliente, count(*) AS chamadas,
# MAGIC        round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct_do_total
# MAGIC FROM chamadas
# MAGIC GROUP BY id_cliente
# MAGIC ORDER BY chamadas DESC
# MAGIC LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC `-1` é "cliente não identificado": 15% da tabela numa chave só, e ela **não existe** em `clientes` nem em `faturas`.
# MAGIC Levar essas linhas para um join por cliente é shuffle desperdiçado.
# MAGIC
# MAGIC A execução adaptativa divide partições desbalanceadas sozinha, mas não de graça. Tirar do join o que não pode casar evita esse trabalho.
# MAGIC Vale para `NULL`, `-1`, `0`, `'N/A'` e qualquer valor "coringa" de chave.

# COMMAND ----------

com_coringa = spark.sql("""
    SELECT f.status, count(*) AS pares
    FROM chamadas c JOIN faturas f ON f.id_cliente = c.id_cliente
    WHERE c.data_ref >= DATE'2026-11-01' AND f.dt_emissao >= DATE'2026-11-01'
    GROUP BY f.status""")

sem_coringa = spark.sql("""
    SELECT f.status, count(*) AS pares
    FROM chamadas c JOIN faturas f ON f.id_cliente = c.id_cliente
    WHERE c.data_ref >= DATE'2026-11-01' AND f.dt_emissao >= DATE'2026-11-01'
      AND c.id_cliente <> -1
    GROUP BY f.status""")

medir("join levando a chave -1", com_coringa)
medir("join sem a chave -1", sem_coringa)
assert sorted(com_coringa.collect()) == sorted(sem_coringa.collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Deduplicação: última versão de cada chamada
# MAGIC
# MAGIC `chamadas_bruta` tem mais de uma linha para 5% das chamadas. Queremos a mais recente de cada uma.
# MAGIC
# MAGIC Três formas. A primeira lê a tabela duas vezes; as outras duas, uma vez só.
# MAGIC Entre a segunda e a terceira, o ganho depende do tamanho da tabela e do número de colunas: meça no seu dado.

# COMMAND ----------

# Forma 1: self-join com o máximo. Lê a tabela duas vezes e faz dois shuffles.
dedup_selfjoin = spark.sql("""
    SELECT b.id_chamada, b.status, b.tma_seg
    FROM chamadas_bruta b
    JOIN (SELECT id_chamada, max(carregado_em) AS ultima FROM chamadas_bruta GROUP BY id_chamada) u
      ON u.id_chamada = b.id_chamada AND u.ultima = b.carregado_em""")

# Forma 2: ROW_NUMBER. Lê uma vez, mas ordena cada grupo.
dedup_rownumber = spark.sql("""
    SELECT id_chamada, status, tma_seg
    FROM (SELECT id_chamada, status, tma_seg,
                 row_number() OVER (PARTITION BY id_chamada ORDER BY carregado_em DESC) AS rn
          FROM chamadas_bruta)
    WHERE rn = 1""")

# Forma 3: max_by. Uma leitura, uma agregação, sem ordenação.
dedup_maxby = spark.sql("""
    SELECT id_chamada,
           max_by(status, carregado_em)  AS status,
           max_by(tma_seg, carregado_em) AS tma_seg
    FROM chamadas_bruta
    GROUP BY id_chamada""")

medir("self-join com max()", dedup_selfjoin)
medir("row_number() = 1", dedup_rownumber)
medir("max_by()", dedup_maxby)
assert dedup_selfjoin.count() == dedup_rownumber.count() == dedup_maxby.count()

# COMMAND ----------

# MAGIC %md
# MAGIC No Databricks SQL, a forma 2 fica mais curta com `QUALIFY`, que filtra pelo resultado da janela sem subconsulta:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT id_chamada, status, tma_seg
# MAGIC FROM chamadas_bruta
# MAGIC QUALIFY row_number() OVER (PARTITION BY id_chamada ORDER BY carregado_em DESC) = 1
# MAGIC ```
# MAGIC
# MAGIC **Quando usar qual:** `max_by` quando você precisa de poucas colunas; `row_number`/`QUALIFY` quando precisa da linha inteira.
# MAGIC `SELECT DISTINCT *` **não** resolve este caso: as duas versões da chamada têm status diferente, então não são iguais.
# MAGIC
# MAGIC E o mais importante: deduplicar é trabalho da **carga** (módulo 5). Se cada relatório deduplica a bruta por conta própria, o cluster paga esse shuffle dezenas de vezes por dia.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Contagem distinta
# MAGIC
# MAGIC `count(DISTINCT x)` exige juntar todos os valores de `x` por grupo. `approx_count_distinct` estima o número com erro padrão de 5% (ajustável no segundo argumento) guardando só um resumo de tamanho fixo por grupo.
# MAGIC Em tabela pequena os dois empatam. A diferença aparece com muitos valores distintos por grupo ou com vários `count(DISTINCT)` na mesma consulta.
# MAGIC Para exploração, o aproximado basta. Para indicador oficial, use o exato, mas uma vez, numa tabela agregada.

# COMMAND ----------

exato = spark.sql("SELECT data_ref, count(DISTINCT id_cliente) AS clientes FROM chamadas GROUP BY data_ref")
aprox = spark.sql("SELECT data_ref, approx_count_distinct(id_cliente) AS clientes FROM chamadas GROUP BY data_ref")
medir("count(DISTINCT)", exato)
medir("approx_count_distinct", aprox)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. "Existe pelo menos um" não precisa de join
# MAGIC
# MAGIC Pergunta: *quais clientes têm alguma fatura atrasada?*
# MAGIC `JOIN` + `DISTINCT` monta todos os pares e depois joga fora as repetições. `EXISTS` para no primeiro par encontrado.

# COMMAND ----------

com_join = spark.sql("""
    SELECT DISTINCT cl.id_cliente, cl.segmento
    FROM clientes cl JOIN faturas f ON f.id_cliente = cl.id_cliente
    WHERE f.status = 'atrasada'""")

com_exists = spark.sql("""
    SELECT cl.id_cliente, cl.segmento
    FROM clientes cl
    WHERE EXISTS (SELECT 1 FROM faturas f WHERE f.id_cliente = cl.id_cliente AND f.status = 'atrasada')""")

medir("JOIN + DISTINCT", com_join)
medir("EXISTS", com_exists)
assert com_join.count() == com_exists.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Dois hábitos baratos
# MAGIC
# MAGIC - **`UNION ALL` em vez de `UNION`** quando você sabe que não há repetição entre os conjuntos. `UNION` faz um `DISTINCT` escondido sobre tudo.
# MAGIC - **Função de janela em vez de self-join** para "valor anterior", "acumulado", "ranking". `lag()` lê a tabela uma vez:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Recontato: chamadas do mesmo cliente em até 24 h depois da anterior
# MAGIC SELECT fila, count(*) AS chamadas,
# MAGIC        sum(CASE WHEN horas_desde_anterior <= 24 THEN 1 ELSE 0 END) AS recontatos_24h
# MAGIC FROM (
# MAGIC   SELECT fila,
# MAGIC          (unix_timestamp(dt_inicio) - unix_timestamp(lag(dt_inicio) OVER (PARTITION BY id_cliente ORDER BY dt_inicio))) / 3600 AS horas_desde_anterior
# MAGIC   FROM chamadas
# MAGIC   WHERE data_ref >= DATE'2026-11-01' AND id_cliente <> -1
# MAGIC )
# MAGIC GROUP BY fila
# MAGIC ORDER BY chamadas DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Exercício
# MAGIC
# MAGIC Calcule o **custo realizado por chamada**, por área, em outubro de 2026.
# MAGIC
# MAGIC - Custo: `custos` com `tipo = 'realizado'`, somado por centro de custo, ligado à área em `centros_custo`.
# MAGIC - Chamadas: `chamadas` → `atendentes` → `centros_custo`.
# MAGIC
# MAGIC A consulta abaixo roda, mas o custo por chamada sai absurdo. Descubra o motivo e corrija.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT cc.area,
# MAGIC        sum(cu.valor)                          AS custo_realizado,
# MAGIC        count(c.id_chamada)                    AS chamadas,
# MAGIC        round(sum(cu.valor) / count(c.id_chamada), 2) AS custo_por_chamada
# MAGIC FROM centros_custo cc
# MAGIC JOIN custos cu    ON cu.id_centro_custo = cc.id_centro_custo
# MAGIC JOIN atendentes a ON a.id_centro_custo = cc.id_centro_custo
# MAGIC JOIN chamadas c   ON c.id_atendente = a.id_atendente
# MAGIC WHERE cu.tipo = 'realizado' AND cu.competencia = DATE'2026-10-01'
# MAGIC   AND c.data_ref >= DATE'2026-10-01' AND c.data_ref < DATE'2026-11-01'
# MAGIC GROUP BY cc.area
# MAGIC ORDER BY cc.area

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC Fan-out outra vez. Cada centro de custo tem 5 lançamentos de custo no mês (um por categoria) e milhares de chamadas.
# MAGIC O join direto repete cada lançamento para cada chamada: o custo é somado milhares de vezes e a contagem de chamadas sai multiplicada por 5.
# MAGIC
# MAGIC Leve os dois fatos ao grão **área** antes de juntar.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH custo_area AS (
# MAGIC   SELECT cc.area, sum(cu.valor) AS custo_realizado
# MAGIC   FROM custos cu
# MAGIC   JOIN centros_custo cc ON cc.id_centro_custo = cu.id_centro_custo
# MAGIC   WHERE cu.tipo = 'realizado' AND cu.competencia = DATE'2026-10-01'
# MAGIC   GROUP BY cc.area
# MAGIC ),
# MAGIC chamadas_area AS (
# MAGIC   SELECT cc.area, count(*) AS chamadas
# MAGIC   FROM chamadas c
# MAGIC   JOIN atendentes a     ON a.id_atendente = c.id_atendente
# MAGIC   JOIN centros_custo cc ON cc.id_centro_custo = a.id_centro_custo
# MAGIC   WHERE c.data_ref >= DATE'2026-10-01' AND c.data_ref < DATE'2026-11-01'
# MAGIC   GROUP BY cc.area
# MAGIC )
# MAGIC SELECT ca.area, ca.custo_realizado, ch.chamadas,
# MAGIC        round(ca.custo_realizado / ch.chamadas, 2) AS custo_por_chamada
# MAGIC FROM custo_area ca
# MAGIC LEFT JOIN chamadas_area ch ON ch.area = ca.area
# MAGIC ORDER BY ca.area
