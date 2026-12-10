# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Rotina de custos
# MAGIC
# MAGIC [Trilha interativa, módulo 8](https://jounimn.github.io/databricks-query-optimization/#modulo-8) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** saber, toda semana, quanto cada tipo de uso custou, quem são os maiores consumidores e onde há desperdício.
# MAGIC
# MAGIC **Como o Databricks cobra.** A unidade é a **DBU**: capacidade de processamento por hora. Cada tipo de compute tem um preço por DBU.
# MAGIC O ponto central: paga-se pelo **tempo que o compute fica ligado**, não pelo número de consultas.
# MAGIC Um cluster all-purpose ligado e ocioso custa o mesmo que trabalhando.
# MAGIC
# MAGIC **Fontes** (tabelas de sistema; um administrador precisa liberar o acesso):
# MAGIC
# MAGIC | Tabela | Responde |
# MAGIC |---|---|
# MAGIC | `system.billing.usage` | quantas DBUs, de qual produto, cluster, warehouse, job, usuário e tag |
# MAGIC | `system.billing.list_prices` | preço de lista de cada SKU ao longo do tempo |
# MAGIC | `system.compute.clusters` | nome, dono e configuração dos clusters |
# MAGIC | `system.compute.node_timeline` | uso de CPU e memória, minuto a minuto |
# MAGIC | `system.query.history` | cada query de SQL warehouse e de compute serverless |
# MAGIC
# MAGIC **Dois limites para ter em mente**
# MAGIC
# MAGIC - O custo calculado aqui é a **preço de lista**, em dólar. Desconto de contrato e custo de nuvem (máquinas, disco) ficam de fora.
# MAGIC - `system.query.history` não registra queries de cluster all-purpose clássico. Para esses, o custo vem por cluster e o detalhe pela Spark UI.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Visão geral: DBUs e custo de lista por produto

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT u.billing_origin_product                                              AS produto,
# MAGIC        round(sum(u.usage_quantity), 1)                                       AS dbus_30d,
# MAGIC        round(sum(u.usage_quantity * p.pricing.effective_list.default), 2)    AS custo_lista_usd_30d
# MAGIC FROM system.billing.usage u
# MAGIC JOIN system.billing.list_prices p
# MAGIC   ON p.sku_name = u.sku_name AND p.cloud = u.cloud AND p.usage_unit = u.usage_unit
# MAGIC  AND u.usage_end_time >= p.price_start_time
# MAGIC  AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
# MAGIC WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
# MAGIC GROUP BY u.billing_origin_product
# MAGIC ORDER BY custo_lista_usd_30d DESC

# COMMAND ----------

# MAGIC %md
# MAGIC `ALL_PURPOSE` no topo é o sinal clássico de rotina rodando em cluster interativo. Compare com `JOBS`: a mesma carga em compute de jobs tem tarifa menor e desliga sozinha.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Tendência diária, para enxergar picos
# MAGIC SELECT usage_date, billing_origin_product AS produto, round(sum(usage_quantity), 1) AS dbus
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_date >= current_date() - INTERVAL 30 DAYS AND usage_unit = 'DBU'
# MAGIC GROUP BY usage_date, billing_origin_product
# MAGIC ORDER BY usage_date, dbus DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Clusters all-purpose: quem são e quanto ficam ociosos

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH clusters AS (
# MAGIC   SELECT workspace_id, cluster_id,
# MAGIC          max_by(cluster_name, change_time)             AS cluster_name,
# MAGIC          max_by(owned_by, change_time)                 AS dono,
# MAGIC          max_by(auto_termination_minutes, change_time) AS auto_encerramento_min
# MAGIC   FROM system.compute.clusters
# MAGIC   GROUP BY workspace_id, cluster_id
# MAGIC )
# MAGIC SELECT c.cluster_name, c.dono, c.auto_encerramento_min,
# MAGIC        round(sum(u.usage_quantity), 1) AS dbus_30d
# MAGIC FROM system.billing.usage u
# MAGIC LEFT JOIN clusters c
# MAGIC        ON c.workspace_id = u.workspace_id AND c.cluster_id = u.usage_metadata.cluster_id
# MAGIC WHERE u.billing_origin_product = 'ALL_PURPOSE'
# MAGIC   AND u.usage_date >= current_date() - INTERVAL 30 DAYS
# MAGIC GROUP BY c.cluster_name, c.dono, c.auto_encerramento_min
# MAGIC ORDER BY dbus_30d DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC `auto_encerramento_min` nulo, zero ou muito alto significa cluster que não desliga sozinho.
# MAGIC
# MAGIC A consulta seguinte cruza com o uso real de CPU. Muita DBU com CPU média baixa é cluster grande demais ou ligado sem uso.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT cluster_id,
# MAGIC        round(avg(cpu_user_percent + cpu_system_percent), 1) AS cpu_media_pct,
# MAGIC        round(avg(mem_used_percent), 1)                      AS memoria_media_pct,
# MAGIC        round(count(*) / 60.0, 1)                            AS horas_de_no_ligado
# MAGIC FROM system.compute.node_timeline
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC GROUP BY cluster_id
# MAGIC ORDER BY horas_de_no_ligado DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Rateio por área
# MAGIC
# MAGIC Só funciona se clusters, warehouses e jobs tiverem uma **tag** de área (por exemplo `area = sac`). Combine o nome da tag com quem administra o workspace.
# MAGIC Para compute serverless, as tags vêm das *serverless usage policies*.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT coalesce(u.custom_tags['area'], '(sem tag)')                          AS area,
# MAGIC        u.billing_origin_product                                              AS produto,
# MAGIC        round(sum(u.usage_quantity * p.pricing.effective_list.default), 2)    AS custo_lista_usd_30d
# MAGIC FROM system.billing.usage u
# MAGIC JOIN system.billing.list_prices p
# MAGIC   ON p.sku_name = u.sku_name AND p.cloud = u.cloud AND p.usage_unit = u.usage_unit
# MAGIC  AND u.usage_end_time >= p.price_start_time
# MAGIC  AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
# MAGIC WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY custo_lista_usd_30d DESC

# COMMAND ----------

# MAGIC %md
# MAGIC O tamanho da linha `(sem tag)` mede o quanto falta de governança. A primeira meta da rotina é diminuí-la.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Jobs e notebooks serverless mais caros

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT usage_metadata.job_id            AS job_id,
# MAGIC        max(usage_metadata.job_name)     AS job,
# MAGIC        max(identity_metadata.run_as)    AS executa_como,
# MAGIC        round(sum(usage_quantity), 1)    AS dbus_30d
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_metadata.job_id IS NOT NULL
# MAGIC   AND usage_date >= current_date() - INTERVAL 30 DAYS AND usage_unit = 'DBU'
# MAGIC GROUP BY usage_metadata.job_id
# MAGIC ORDER BY dbus_30d DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT identity_metadata.run_as         AS usuario,
# MAGIC        usage_metadata.notebook_path     AS notebook,
# MAGIC        round(sum(usage_quantity), 1)    AS dbus_30d
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_metadata.notebook_id IS NOT NULL
# MAGIC   AND product_features.is_serverless
# MAGIC   AND usage_date >= current_date() - INTERVAL 30 DAYS AND usage_unit = 'DBU'
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY dbus_30d DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. SQL warehouses: as queries que mais pesam
# MAGIC
# MAGIC `total_task_duration_ms` soma o tempo de todas as tarefas em todos os núcleos. É a melhor medida de "quanto do warehouse esta query ocupou".
# MAGIC Copie o `statement_id` e procure no **Query History** para abrir o Query Profile.
# MAGIC
# MAGIC O texto do SQL aparece como `<REDACTED>` para quem não é administrador da conta.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT executed_by, client_application,
# MAGIC        round(total_task_duration_ms / 3600000.0, 2) AS horas_de_tarefa,
# MAGIC        round(total_duration_ms / 1000.0)            AS duracao_s,
# MAGIC        read_rows, produced_rows,
# MAGIC        round(read_bytes / 1e9, 2)                   AS gb_lidos,
# MAGIC        left(statement_text, 200)                    AS inicio_do_sql,
# MAGIC        statement_id
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC   AND execution_status = 'FINISHED'
# MAGIC ORDER BY total_task_duration_ms DESC
# MAGIC LIMIT 25

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quem ocupa o warehouse: por aplicação (Power BI, editor SQL, DBeaver...) e por pessoa
# MAGIC SELECT client_application, executed_by,
# MAGIC        count(*)                                          AS queries,
# MAGIC        round(sum(total_task_duration_ms) / 3600000.0, 1) AS horas_de_tarefa,
# MAGIC        round(avg(total_duration_ms) / 1000.0, 1)         AS duracao_media_s
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC GROUP BY client_application, executed_by
# MAGIC ORDER BY horas_de_tarefa DESC
# MAGIC LIMIT 30

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Quando o warehouse está disputado
# MAGIC
# MAGIC `waiting_at_capacity_duration_ms` é o tempo que a query ficou **em fila** esperando capacidade. A consulta mostra em que hora do dia isso acontece.
# MAGIC É o dado que decide entre reescalonar refreshes, separar warehouses ou aumentar o tamanho.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT hour(from_utc_timestamp(start_time, 'America/Sao_Paulo'))              AS hora_do_dia,
# MAGIC        count(*)                                                               AS queries,
# MAGIC        round(avg(waiting_at_capacity_duration_ms) / 1000.0, 1)                AS fila_media_s,
# MAGIC        round(percentile(waiting_at_capacity_duration_ms, 0.95) / 1000.0, 1)   AS fila_p95_s,
# MAGIC        sum(CASE WHEN waiting_at_capacity_duration_ms > 10000 THEN 1 ELSE 0 END) AS queries_com_mais_de_10s_de_fila
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Sinais de desperdício
# MAGIC
# MAGIC **Leu muito, devolveu pouco.** Candidatas a filtro melhor (módulo 2) ou a tabela agregada (módulo 9).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT executed_by, client_application, read_rows, produced_rows,
# MAGIC        round(read_bytes / 1e9, 2)                                              AS gb_lidos,
# MAGIC        round(100.0 * pruned_files / nullif(pruned_files + read_files, 0), 1)   AS pct_arquivos_pulados,
# MAGIC        left(statement_text, 200)                                               AS inicio_do_sql,
# MAGIC        statement_id
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC   AND execution_status = 'FINISHED' AND statement_type = 'SELECT'
# MAGIC   AND read_rows > 10000000 AND produced_rows < 1000
# MAGIC ORDER BY read_bytes DESC
# MAGIC LIMIT 25

# COMMAND ----------

# MAGIC %md
# MAGIC **A mesma query, muitas vezes.** Texto idêntico rodando dezenas de vezes sem vir do cache é candidata a virar tabela agendada.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT left(statement_text, 200)                          AS inicio_do_sql,
# MAGIC        count(*)                                           AS execucoes,
# MAGIC        sum(CASE WHEN from_result_cache THEN 1 ELSE 0 END) AS vindas_do_cache,
# MAGIC        round(sum(total_task_duration_ms) / 3600000.0, 2)  AS horas_de_tarefa,
# MAGIC        count(DISTINCT executed_by)                        AS pessoas
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS AND statement_type = 'SELECT'
# MAGIC GROUP BY statement_text
# MAGIC HAVING count(*) >= 20
# MAGIC ORDER BY horas_de_tarefa DESC
# MAGIC LIMIT 25

# COMMAND ----------

# MAGIC %md
# MAGIC **Trabalho jogado fora.** Queries canceladas ou com erro depois de muito tempo rodando.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT execution_status, executed_by,
# MAGIC        count(*)                                          AS queries,
# MAGIC        round(sum(total_task_duration_ms) / 3600000.0, 2) AS horas_de_tarefa_perdidas
# MAGIC FROM system.query.history
# MAGIC WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC   AND execution_status IN ('FAILED', 'CANCELED')
# MAGIC GROUP BY execution_status, executed_by
# MAGIC ORDER BY horas_de_tarefa_perdidas DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Alerta: gasto do dia fora do padrão
# MAGIC
# MAGIC Salve a consulta abaixo no editor SQL e crie um **Alert** para disparar quando `acima_do_normal` for verdadeiro.
# MAGIC Ela compara o último dia fechado com a média dos 28 dias anteriores.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH diario AS (
# MAGIC   SELECT usage_date, sum(usage_quantity) AS dbus
# MAGIC   FROM system.billing.usage
# MAGIC   WHERE usage_unit = 'DBU' AND usage_date >= current_date() - INTERVAL 29 DAYS AND usage_date < current_date()
# MAGIC   GROUP BY usage_date
# MAGIC )
# MAGIC SELECT max_by(dbus, usage_date)                                               AS dbus_ontem,
# MAGIC        round(avg(dbus), 1)                                                    AS media_28d,
# MAGIC        max_by(dbus, usage_date) > 1.5 * avg(dbus)                             AS acima_do_normal
# MAGIC FROM diario

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. A rotina semanal (30 minutos)
# MAGIC
# MAGIC | Passo | Consulta | Pergunta | Ação típica |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Seção 1 | O total mudou? Qual produto puxou? | investigar o produto que cresceu |
# MAGIC | 2 | Seção 2 | Algum cluster sem auto-encerramento ou ocioso? | ajustar política, reduzir tamanho |
# MAGIC | 3 | Seção 3 | Quanto está sem tag? | cobrar a tag do dono |
# MAGIC | 4 | Seção 5 | As 10 queries mais pesadas são as mesmas da semana passada? | abrir o Query Profile com o autor |
# MAGIC | 5 | Seção 6 | Em que horas houve fila? | reescalonar refreshes e jobs |
# MAGIC | 6 | Seção 7 | Alguma query repetida merece virar tabela? | criar gold (módulo 9) |
# MAGIC
# MAGIC Registre as ações num lugar só. Custo cai com acompanhamento das mesmas dez linhas toda semana, não com uma força-tarefa por semestre.
# MAGIC
# MAGIC **Alternativa em Beta.** A tabela `system.billing.cost` já traz o custo em dólar por registro, com descontos quando aplicável, e dispensa o join com preços. Precisa ser habilitada por um administrador da conta e tem dados a partir de 2026.
