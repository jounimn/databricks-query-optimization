# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Autonomia e manutenção pelas áreas
# MAGIC
# MAGIC [Trilha interativa, módulo 9](https://jounimn.github.io/databricks-query-optimization/#modulo-9) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** a área consegue manter as próprias tabelas e rotinas sem depender do time de dados e sem pesar no cluster.
# MAGIC
# MAGIC Autonomia não é cada analista consultar a tabela bruta do seu jeito. É cada área ter **poucas tabelas prontas, documentadas e atualizadas por rotina**, e todo mundo consumir delas.
# MAGIC
# MAGIC | Camada | Conteúdo | Quem escreve | Quem lê |
# MAGIC |---|---|---|---|
# MAGIC | Bruta (bronze) | dado como chegou da origem | time de dados | só as cargas |
# MAGIC | Limpa (silver) | tipado, deduplicado, uma linha por evento | time de dados | donos de dados das áreas |
# MAGIC | Pronta (gold) | no grão do indicador, com regra de negócio aplicada | **dono de dados da área** | analistas, Power BI |
# MAGIC
# MAGIC Comandos marcados com 🔷 existem só no Databricks.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A rotina como função que pode rodar duas vezes
# MAGIC
# MAGIC Uma rotina de área bem feita tem três propriedades:
# MAGIC
# MAGIC - **Incremental:** reprocessa só uma janela recente.
# MAGIC - **Idempotente:** rodar de novo dá o mesmo resultado, sem duplicar.
# MAGIC - **Parametrizada:** a janela é parâmetro, para reprocessar um período sem editar código.
# MAGIC
# MAGIC A janela de alguns dias cobre chamadas que chegam ou mudam de status com atraso.

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_atendimento_diario
CLUSTER BY (data_ref)
AS
SELECT data_ref, fila, canal, status,
       count(*) AS chamadas, sum(tma_seg) AS tma_total_seg, sum(tme_seg) AS tme_total_seg,
       count(nota_csat) AS csat_respostas, sum(nota_csat) AS csat_soma
FROM chamadas
GROUP BY data_ref, fila, canal, status
""")

# COMMAND ----------

dbutils.widgets.text("dias_reprocessar", "3", "Dias a reprocessar")
dbutils.widgets.text("data_base", "2026-11-30", "Data base (yyyy-MM-dd)")


from datetime import date, timedelta


def atualizar_gold_atendimento(data_base, dias):
    """🔷 Substitui na gold só os últimos `dias` dias até `data_base`, inclusive."""
    fim = date.fromisoformat(data_base)
    inicio = fim - timedelta(days=int(dias) - 1)
    janela = f"data_ref >= DATE'{inicio}' AND data_ref <= DATE'{fim}'"
    spark.sql(f"""
        INSERT INTO gold_atendimento_diario
        REPLACE WHERE {janela}
        SELECT data_ref, fila, canal, status,
               count(*), sum(tma_seg), sum(tme_seg), count(nota_csat), sum(nota_csat)
        FROM chamadas
        WHERE {janela}
        GROUP BY data_ref, fila, canal, status""")
    print(f"Janela reprocessada: {janela}")


atualizar_gold_atendimento(dbutils.widgets.get("data_base"), dbutils.widgets.get("dias_reprocessar"))

# COMMAND ----------

# MAGIC %md
# MAGIC Em produção, `data_base` seria `current_date()`. Aqui é fixa porque a base sintética termina em 30/11/2026.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Conferência automática depois da carga
# MAGIC
# MAGIC Toda rotina termina com uma conferência que **falha** se algo estiver errado. Falha visível é melhor que número errado no painel.

# COMMAND ----------

conferencia = spark.sql("""
    SELECT (SELECT count(*) FROM chamadas)                      AS chamadas_origem,
           (SELECT sum(chamadas) FROM gold_atendimento_diario)  AS chamadas_gold,
           (SELECT max(data_ref) FROM chamadas)                 AS ultima_data_origem,
           (SELECT max(data_ref) FROM gold_atendimento_diario)  AS ultima_data_gold
""").first()

assert conferencia.chamadas_origem == conferencia.chamadas_gold, \
    f"Total divergente: origem {conferencia.chamadas_origem}, gold {conferencia.chamadas_gold}"
assert conferencia.ultima_data_origem == conferencia.ultima_data_gold, "A gold está atrasada em relação à origem"
print("Conferência OK:", conferencia.asDict())

# COMMAND ----------

# MAGIC %md
# MAGIC 🔷 Regras que nunca podem ser violadas viram **restrição da tabela**. A escrita que violar é rejeitada na hora.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE gold_atendimento_diario DROP CONSTRAINT IF EXISTS chamadas_positivas

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE gold_atendimento_diario ADD CONSTRAINT chamadas_positivas CHECK (chamadas > 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 🔷 Documentar na própria tabela
# MAGIC
# MAGIC Comentário de tabela e de coluna aparece no Catalog Explorer, no editor SQL e para o assistente do Databricks. É a documentação que não se perde.

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE gold_atendimento_diario IS
# MAGIC 'Atendimento do SAC por dia, fila, canal e status. Atualizada diariamente pelo job gold_sac (janela de 3 dias). Dono: Planejamento SAC. TMA = tma_total_seg / chamadas.'

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE gold_atendimento_diario ALTER COLUMN tma_total_seg COMMENT 'Soma do tempo de atendimento em segundos. Dividir por chamadas para obter o TMA.'

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 🔷 Rede de segurança: histórico e restauração
# MAGIC
# MAGIC Toda escrita em tabela Delta gera uma versão. Quem mantém tabela precisa saber consultar e voltar.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY gold_atendimento_diario LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC ```sql
# MAGIC -- Como estava antes da última escrita
# MAGIC SELECT sum(chamadas) FROM gold_atendimento_diario VERSION AS OF 1;
# MAGIC
# MAGIC -- Desfazer: voltar a tabela para uma versão anterior
# MAGIC RESTORE TABLE gold_atendimento_diario TO VERSION AS OF 1;
# MAGIC ```
# MAGIC
# MAGIC O histórico não é eterno: o `VACUUM` remove arquivos antigos (por padrão, depois de 7 dias). Para guardar foto de fim de mês, grave uma tabela à parte.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. View, materialized view ou tabela com job?
# MAGIC
# MAGIC | Opção | Como atualiza | Custo de leitura | Use quando |
# MAGIC |---|---|---|---|
# MAGIC | **View** | não guarda dado; recalcula a cada leitura | alto, se a consulta for pesada | lógica leve: renomear, filtrar colunas, restringir período |
# MAGIC | **Materialized view** 🔷 | o Databricks guarda o resultado e atualiza, incrementalmente quando possível | baixo | agregação em SQL puro, com Unity Catalog e warehouse serverless ou pro |
# MAGIC | **Tabela + job** | sua rotina (seção 1) | baixo | regra com vários passos, Python, ou controle fino da janela |
# MAGIC
# MAGIC View em cima de view em cima de view é a forma mais comum de query lenta "que ninguém sabe por quê". Se a view é consultada muitas vezes e demora, materialize.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE MATERIALIZED VIEW mv_atendimento_mensal AS
# MAGIC SELECT date_trunc('MONTH', data_ref) AS mes, fila, sum(chamadas) AS chamadas, sum(tma_total_seg) AS tma_total_seg
# MAGIC FROM gold_atendimento_diario
# MAGIC GROUP BY ALL;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. De notebook para Job
# MAGIC
# MAGIC Rotina que roda todo dia sai do cluster compartilhado.
# MAGIC
# MAGIC 1. Notebook limpo: só `%run ./_comum`, a função da rotina e a conferência. Sem células de exploração.
# MAGIC 2. **Jobs & Pipelines → Create → Job.** Tarefa do tipo *Notebook* apontando para ele.
# MAGIC 3. **Compute:** serverless, ou um job cluster pequeno. Não selecione o cluster all-purpose.
# MAGIC 4. **Parâmetros:** os widgets (`dias_reprocessar`, `data_base`) viram parâmetros do job.
# MAGIC 5. **Agenda:** depois da carga da camada limpa e antes do refresh do Power BI.
# MAGIC 6. **Notificações:** e-mail em falha. **Timeout:** cerca do dobro da duração normal.
# MAGIC 7. **Tag** `area` no job, para aparecer no rateio do módulo 8.
# MAGIC
# MAGIC Teste de maturidade: a rotina roda quando o dono está de férias?

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. 🔷 Manutenção física
# MAGIC
# MAGIC Em tabela gerenciada do Unity Catalog com otimização preditiva (ligada por padrão), o Databricks roda `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinho.
# MAGIC Confira o campo *Predictive Optimization*:

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED gold_atendimento_diario

# COMMAND ----------

# MAGIC %md
# MAGIC Se estiver desligada, ou a tabela for externa, agende semanalmente:
# MAGIC
# MAGIC ```sql
# MAGIC OPTIMIZE gold_atendimento_diario;                    -- compacta arquivos e aplica o clustering
# MAGIC ANALYZE TABLE gold_atendimento_diario COMPUTE STATISTICS FOR ALL COLUMNS;   -- estatísticas para o otimizador
# MAGIC VACUUM gold_atendimento_diario;                      -- remove arquivos fora da retenção
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. 🔷 Permissões que sustentam a autonomia
# MAGIC
# MAGIC ```sql
# MAGIC GRANT SELECT ON TABLE gold_atendimento_diario TO `analistas_sac`;      -- consumo
# MAGIC GRANT MODIFY ON TABLE gold_atendimento_diario TO `donos_de_dados_sac`; -- manutenção
# MAGIC -- A camada limpa fica somente leitura para as áreas; a bruta, sem acesso.
# MAGIC ```
# MAGIC
# MAGIC Dar acesso só à gold é o que impede, na prática, o `SELECT *` na tabela de 500 milhões de linhas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Handover da tabela
# MAGIC
# MAGIC Uma página por tabela gold, guardada junto do notebook da rotina. Preencher leva dez minutos e evita semanas de arqueologia.
# MAGIC
# MAGIC ```markdown
# MAGIC # handover · gold_atendimento_diario
# MAGIC
# MAGIC - **Para que serve:** painel diário do SAC (volume, TMA, abandono, CSAT).
# MAGIC - **Grão:** uma linha por data_ref + fila + canal + status.
# MAGIC - **Origem:** chamadas (camada limpa).
# MAGIC - **Rotina:** job `gold_sac`, diário às 06h30, serverless, janela de 3 dias.
# MAGIC - **Regras de negócio:** TMA = tma_total_seg / chamadas; CSAT = csat_soma / csat_respostas.
# MAGIC - **Conferência:** total de chamadas igual ao da origem; última data igual à da origem.
# MAGIC - **Consumidores:** relatório Power BI "SAC Diário"; análises de planejamento.
# MAGIC - **Se falhar:** rodar o job de novo (é idempotente). Para reprocessar um período, usar os parâmetros data_base e dias_reprocessar.
# MAGIC - **Dono / suplente:** <nome> / <nome>.
# MAGIC - **Última revisão:** <data>.
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Checklists
# MAGIC
# MAGIC **Antes de rodar uma consulta**
# MAGIC
# MAGIC - [ ] Existe tabela gold que já responde isso?
# MAGIC - [ ] Só as colunas que vou usar.
# MAGIC - [ ] Filtro de data direto na coluna, sem função.
# MAGIC - [ ] Estou testando numa fatia pequena.
# MAGIC - [ ] Em join de dois fatos, cada um foi agregado antes.
# MAGIC - [ ] Sem `collect()` ou `toPandas()` em tabela grande.
# MAGIC
# MAGIC **Antes de publicar uma tabela para a área**
# MAGIC
# MAGIC - [ ] Grão definido e escrito no comentário da tabela.
# MAGIC - [ ] Tipos corretos; somas e contagens, não médias.
# MAGIC - [ ] `CLUSTER BY` na coluna de filtro mais usada.
# MAGIC - [ ] Rotina incremental, idempotente, em Job com alerta.
# MAGIC - [ ] Conferência automática no fim da rotina.
# MAGIC - [ ] Handover preenchido, com dono e suplente.
# MAGIC - [ ] Permissão de leitura para o grupo consumidor.
