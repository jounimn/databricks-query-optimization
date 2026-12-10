# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Power BI sobre Databricks
# MAGIC
# MAGIC [Trilha interativa, módulo 7](https://jounimn.github.io/databricks-query-optimization/#modulo-7) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** fazer o relatório pedir pouco ao warehouse. Quase tudo se resolve **antes** do Power BI, na forma da tabela que ele consome.
# MAGIC
# MAGIC O princípio que a Databricks chama de *move left*: regra de negócio, junção e agregação ficam em tabelas e views do Databricks.
# MAGIC Power Query e DAX ficam com o que é só de apresentação.
# MAGIC
# MAGIC | Onde está a lógica | Quem paga | Quantas vezes |
# MAGIC |---|---|---|
# MAGIC | Tabela gold agregada | a carga | uma vez por dia |
# MAGIC | View SQL | o warehouse | a cada refresh ou visual |
# MAGIC | Power Query que não dobra (sem *query folding*) | o warehouse **e** o gateway/serviço | a cada refresh, trazendo a tabela inteira |
# MAGIC | Coluna calculada DAX | a memória do modelo | a cada refresh |

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Tabela gold no grão do relatório
# MAGIC
# MAGIC Um painel de SAC mostra volume, TMA, abandono e CSAT por dia, fila e canal. Ele não precisa de uma linha por chamada.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_atendimento_diario
# MAGIC CLUSTER BY (data_ref)
# MAGIC AS
# MAGIC SELECT data_ref, fila, canal, status,
# MAGIC        count(*)         AS chamadas,
# MAGIC        sum(tma_seg)     AS tma_total_seg,
# MAGIC        sum(tme_seg)     AS tme_total_seg,
# MAGIC        count(nota_csat) AS csat_respostas,
# MAGIC        sum(nota_csat)   AS csat_soma
# MAGIC FROM chamadas
# MAGIC GROUP BY data_ref, fila, canal, status

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM chamadas)                AS linhas_no_detalhe,
# MAGIC        (SELECT count(*) FROM gold_atendimento_diario) AS linhas_na_gold

# COMMAND ----------

# A mesma pergunta de painel, nas duas tabelas
no_detalhe = spark.sql("""
    SELECT date_trunc('MONTH', data_ref) AS mes, fila,
           count(*) AS chamadas, sum(tma_seg) / count(*) AS tma
    FROM chamadas GROUP BY 1, 2""")

na_gold = spark.sql("""
    SELECT date_trunc('MONTH', data_ref) AS mes, fila,
           sum(chamadas) AS chamadas, sum(tma_total_seg) / sum(chamadas) AS tma
    FROM gold_atendimento_diario GROUP BY 1, 2""")

medir("painel sobre o detalhe", no_detalhe)
medir("painel sobre a gold", na_gold)
assert sorted(no_detalhe.collect()) == sorted(na_gold.collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Guarde somas e contagens, nunca médias
# MAGIC
# MAGIC Média não se soma. Se a gold guardasse `tma_medio` por dia, o TMA do mês calculado no Power BI seria a média das médias, e sairia errado sempre que os dias tivessem volumes diferentes.
# MAGIC
# MAGIC Guarde **numerador e denominador** e deixe a divisão para a medida:
# MAGIC
# MAGIC ```dax
# MAGIC TMA (s) = DIVIDE ( SUM ( atendimento[tma_total_seg] ), SUM ( atendimento[chamadas] ) )
# MAGIC CSAT    = DIVIDE ( SUM ( atendimento[csat_soma] ),     SUM ( atendimento[csat_respostas] ) )
# MAGIC ```

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH diario AS (
# MAGIC   SELECT data_ref, sum(tma_total_seg) / sum(chamadas) AS tma_do_dia,
# MAGIC          sum(tma_total_seg) AS tma_total, sum(chamadas) AS chamadas
# MAGIC   FROM gold_atendimento_diario
# MAGIC   WHERE fila = 'ouvidoria' AND canal = 'email'
# MAGIC   GROUP BY data_ref
# MAGIC )
# MAGIC SELECT round(avg(tma_do_dia), 2)                 AS media_das_medias_errado,
# MAGIC        round(sum(tma_total) / sum(chamadas), 2)  AS soma_sobre_soma_certo
# MAGIC FROM diario

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Modelo estrela: fatos estreitos, dimensões pequenas
# MAGIC
# MAGIC O Power BI trabalha melhor com fatos de poucas colunas numéricas ligados a dimensões. Duas dimensões servem a quase todo relatório daqui:

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_dim_calendario AS
# MAGIC SELECT data,
# MAGIC        year(data)                       AS ano,
# MAGIC        month(data)                      AS mes,
# MAGIC        date_format(data, 'yyyy-MM')     AS ano_mes,
# MAGIC        dayofweek(data)                  AS dia_da_semana,
# MAGIC        dayofweek(data) BETWEEN 2 AND 6  AS dia_util
# MAGIC FROM (SELECT explode(sequence(DATE'2025-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS data)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_custo_mensal
# MAGIC CLUSTER BY (competencia)
# MAGIC AS
# MAGIC SELECT cu.competencia, cc.area, cc.diretoria, cu.categoria,
# MAGIC        sum(CASE WHEN cu.tipo = 'orçado'    THEN cu.valor END) AS valor_orcado,
# MAGIC        sum(CASE WHEN cu.tipo = 'realizado' THEN cu.valor END) AS valor_realizado
# MAGIC FROM custos cu
# MAGIC JOIN centros_custo cc ON cc.id_centro_custo = cu.id_centro_custo
# MAGIC GROUP BY cu.competencia, cc.area, cc.diretoria, cu.categoria

# COMMAND ----------

# MAGIC %md
# MAGIC Dois fatos (`gold_atendimento_diario` e `gold_custo_mensal`) ligados ao mesmo calendário permitem cruzar custo e volume no relatório **sem** juntar um fato ao outro, que é a armadilha de fan-out do módulo 3.
# MAGIC
# MAGIC **Opcional, com Unity Catalog:** declare chaves para o otimizador e para o Power BI. Com a integridade garantida na carga, a opção *Assume referential integrity* do relacionamento gera joins mais baratos em DirectQuery.
# MAGIC
# MAGIC ```sql
# MAGIC ALTER TABLE gold_dim_calendario ALTER COLUMN data SET NOT NULL;
# MAGIC ALTER TABLE gold_dim_calendario ADD CONSTRAINT pk_calendario PRIMARY KEY (data);
# MAGIC ALTER TABLE gold_atendimento_diario
# MAGIC   ADD CONSTRAINT fk_atendimento_calendario FOREIGN KEY (data_ref) REFERENCES gold_dim_calendario (data);
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Quando o relatório precisa do detalhe
# MAGIC
# MAGIC Drill até a chamada? Exponha uma **view estreita e limitada no tempo**. Nunca a tabela inteira com `SELECT *`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_pbi_chamadas_recentes AS
# MAGIC SELECT id_chamada, protocolo, data_ref, dt_inicio, fila, canal, motivo, status, tma_seg, nota_csat
# MAGIC FROM chamadas
# MAGIC WHERE data_ref >= current_date() - INTERVAL 90 DAYS

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Import, DirectQuery ou os dois
# MAGIC
# MAGIC | Modo | Quando o warehouse trabalha | Bom para | Risco |
# MAGIC |---|---|---|---|
# MAGIC | **Import** | só no refresh | modelos pequenos e médios, visuais instantâneos | refresh de muitos modelos no mesmo horário; dado só tão novo quanto o último refresh |
# MAGIC | **DirectQuery** | a cada clique de cada usuário | dado sempre atual, tabela grande demais para importar | relatório lento e warehouse ocupado o dia todo se a tabela não for agregada |
# MAGIC | **Composto** (fato em DirectQuery, dimensões em Dual, agregações em Import) | misto | modelos grandes | mais peças para manter |
# MAGIC
# MAGIC A recomendação geral da Databricks é DirectQuery para fatos e Dual para dimensões, com agregações para acelerar.
# MAGIC Com warehouse **disputado**, pese o outro lado: DirectQuery espalha carga pelo dia inteiro e multiplica pelo número de usuários; Import concentra a carga no refresh, que você controla e agenda.
# MAGIC
# MAGIC Critério prático para decidir, por relatório:
# MAGIC
# MAGIC 1. A gold agregada cabe em Import com folga e o dado de ontem serve? **Import com refresh incremental**, fora do pico.
# MAGIC 2. Precisa do dado do dia, ou a tabela não cabe? **DirectQuery sobre a gold**, nunca sobre o detalhe, com dimensões em Dual.
# MAGIC 3. Em qualquer dos dois: menos visuais por página e botão **Aplicar** nos filtros, para o relatório não disparar uma query por clique.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Refresh incremental e *query folding*
# MAGIC
# MAGIC Refresh incremental reprocessa só os períodos recentes. Ele depende de o filtro de data **chegar ao Databricks como `WHERE`** (o *query folding*). Sem isso, o Power BI baixa a tabela inteira e filtra depois: o pior dos mundos.
# MAGIC
# MAGIC **Passo a passo**
# MAGIC
# MAGIC 1. No Power Query, crie os parâmetros `RangeStart` e `RangeEnd`, tipo **Data/Hora**. Os nomes são reservados e sensíveis a maiúsculas.
# MAGIC 2. Conecte na tabela pelo conector do Databricks e acrescente **logo depois da navegação** o filtro abaixo. Início inclusivo, fim exclusivo.
# MAGIC
# MAGIC    ```powerquery-m
# MAGIC    Filtrado = Table.SelectRows(
# MAGIC        gold_atendimento_diario,
# MAGIC        each [data_ref] >= Date.From(RangeStart) and [data_ref] < Date.From(RangeEnd)
# MAGIC    )
# MAGIC    ```
# MAGIC
# MAGIC 3. Deixe qualquer outra transformação **depois** do filtro. Melhor ainda: não tenha outras, porque a tabela já vem pronta da gold.
# MAGIC 4. Defina a política de refresh incremental na tabela (por exemplo: arquivar 2 anos, atualizar os últimos 7 dias).
# MAGIC
# MAGIC **Confira se dobrou. Não presuma.** Há relatos de filtros que não dobram com o conector do Databricks, dependendo de como a consulta foi montada.
# MAGIC O teste definitivo está do lado do Databricks: rode o refresh, abra **Query History**, filtre pelo usuário ou pela aplicação e leia o SQL recebido.
# MAGIC Tem `WHERE data_ref >= ... AND data_ref < ...`? Dobrou. Chegou um `SELECT` sem filtro de data? Não dobrou, e o incremental está custando um refresh completo por partição.

# MAGIC
# MAGIC Quem tem acesso às tabelas de sistema pode fazer a mesma conferência em SQL (o notebook 08 traz outras consultas desse tipo):
# MAGIC
# MAGIC ```sql
# MAGIC SELECT start_time, executed_by,
# MAGIC        round(total_duration_ms / 1000.0, 1) AS duracao_s,
# MAGIC        read_rows, produced_rows,
# MAGIC        left(statement_text, 300)            AS inicio_do_sql
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 1 DAY
# MAGIC   AND lower(client_application) LIKE '%power bi%'
# MAGIC ORDER BY total_duration_ms DESC
# MAGIC LIMIT 20
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Agendamento
# MAGIC
# MAGIC - Refresh **depois** da carga da gold, não em horário fixo "porque sempre foi 8h".
# MAGIC - Escalone os modelos: dez refreshes às 8h00 em ponto criam a fila que você está tentando evitar.
# MAGIC - Modelo que ninguém abre há meses continua dando refresh. Revise a lista a cada trimestre (o módulo 8 mostra como achar).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Checklist do relatório
# MAGIC
# MAGIC - [ ] A fonte é uma tabela gold ou uma view estreita, não a tabela de detalhe.
# MAGIC - [ ] Só as colunas usadas em visual, filtro ou relacionamento.
# MAGIC - [ ] Medidas calculadas a partir de somas e contagens.
# MAGIC - [ ] Sem coluna calculada DAX que poderia vir pronta da tabela.
# MAGIC - [ ] Refresh incremental configurado e *folding* conferido no Query History.
# MAGIC - [ ] Refresh agendado após a carga e fora do pico.
# MAGIC - [ ] Performance Analyzer do Power BI Desktop rodado na página mais pesada.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Exercício
# MAGIC
# MAGIC O financeiro quer um painel de inadimplência: valor faturado, valor em atraso e percentual em atraso, por mês de emissão e segmento de cliente.
# MAGIC
# MAGIC Crie a tabela `gold_inadimplencia_mensal` no grão certo, guardando só valores somáveis.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC O percentual não é guardado: `valor_atrasado / valor_faturado` vira medida no Power BI.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_inadimplencia_mensal AS
# MAGIC SELECT date_trunc('MONTH', f.dt_emissao)                        AS mes_emissao,
# MAGIC        cl.segmento,
# MAGIC        count(*)                                                 AS faturas,
# MAGIC        sum(f.valor)                                             AS valor_faturado,
# MAGIC        sum(CASE WHEN f.status = 'atrasada' THEN f.valor ELSE 0 END) AS valor_atrasado
# MAGIC FROM faturas f
# MAGIC JOIN clientes cl ON cl.id_cliente = f.id_cliente
# MAGIC GROUP BY date_trunc('MONTH', f.dt_emissao), cl.segmento

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT segmento,
# MAGIC        round(100 * sum(valor_atrasado) / sum(valor_faturado), 2) AS pct_em_atraso
# MAGIC FROM gold_inadimplencia_mensal
# MAGIC GROUP BY segmento
