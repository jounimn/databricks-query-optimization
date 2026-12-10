# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup dos dados sintéticos
# MAGIC
# MAGIC [Trilha interativa](https://jounimn.github.io/databricks-query-optimization/) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC Cria as tabelas usadas em todo o treinamento. Nenhum dado é real.
# MAGIC
# MAGIC | Área | Tabela | O que representa |
# MAGIC |---|---|---|
# MAGIC | SAC | `chamadas` | Fato limpo: uma linha por chamada, organizado por `data_ref` |
# MAGIC | SAC | `chamadas_bruta` | Camada bruta: datas como texto e 5% de linhas duplicadas |
# MAGIC | SAC | `clientes` | Dimensão de clientes |
# MAGIC | Financeiro | `faturas` | Fato de faturas por cliente |
# MAGIC | Custos | `custos`, `centros_custo` | Orçado e realizado por centro de custo e mês |
# MAGIC | RH | `atendentes`, `folha` | Cadastro e folha mensal |
# MAGIC
# MAGIC **Tamanho.** O padrão é 2 milhões de chamadas: suficiente para ver diferença de tempo e leve para um cluster disputado. Aumente o widget `linhas_chamadas` só se o cluster estiver livre.
# MAGIC
# MAGIC **Repare no método.** Os dados são gerados com `range()` e expressões SQL, tudo distribuído. Nenhum loop Python, nenhum `pandas`. É a primeira lição do treinamento.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

dbutils.widgets.text("linhas_chamadas", "2000000", "Linhas de chamadas")

N = int(dbutils.widgets.get("linhas_chamadas"))
N_CLIENTES = max(N // 10, 1000)
N_ATENDENTES = 2000
N_FATURAS = max(N // 2, 1000)
INICIO_EPOCH = 1735700400            # 2025-01-01 00:00 em Brasília
SEGUNDOS = 699 * 86400               # até 30/11/2026

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensões e fatos pequenos (custos e RH)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE centros_custo AS
SELECT CAST(id + 1 AS INT)                                        AS id_centro_custo,
       concat('CC-', lpad(CAST(id + 1 AS STRING), 3, '0'))        AS codigo,
       element_at(array('SAC', 'Retenção', 'Cobrança', 'Vendas', 'Backoffice', 'TI', 'RH', 'Financeiro'),
                  CAST(id % 8 AS INT) + 1)                        AS area,
       element_at(array('Operações', 'Comercial', 'Corporativo'),
                  CAST(id % 3 AS INT) + 1)                        AS diretoria
FROM range(40)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE atendentes AS
SELECT CAST(id + 1 AS INT)                                        AS id_atendente,
       concat('Atendente ', lpad(CAST(id + 1 AS STRING), 4, '0')) AS nome,
       CAST(pmod(hash(id), 40) + 1 AS INT)                        AS id_centro_custo,
       element_at(array('Atendente I', 'Atendente II', 'Atendente III', 'Supervisor'),
                  CAST(pmod(hash(id, 7), 4) AS INT) + 1)          AS cargo,
       element_at(array('manhã', 'tarde', 'noite'),
                  CAST(pmod(hash(id, 3), 3) AS INT) + 1)          AS turno,
       date_add(DATE'2018-01-01', CAST(rand(11) * 2500 AS INT))   AS dt_admissao
FROM range({N_ATENDENTES})
""")

spark.sql("""
CREATE OR REPLACE TABLE folha AS
SELECT a.id_atendente,
       m.competencia,
       CAST(round(2200 + rand(21) * 3800, 2) AS DECIMAL(12, 2))   AS salario_bruto,
       CAST(round(rand(22) * 20, 1) AS DECIMAL(6, 1))             AS horas_extras,
       CAST(rand(23) * rand(24) * 6 AS INT)                       AS dias_ausencia
FROM atendentes a
CROSS JOIN (SELECT explode(sequence(DATE'2025-01-01', DATE'2026-11-01', INTERVAL 1 MONTH)) AS competencia) m
""")

spark.sql("""
CREATE OR REPLACE TABLE custos AS
SELECT monotonically_increasing_id()                              AS id_lancamento,
       c.id_centro_custo,
       m.competencia,
       cat.categoria,
       t.tipo,
       CAST(round(20000 + rand(31) * 180000, 2) AS DECIMAL(18, 2)) AS valor
FROM centros_custo c
CROSS JOIN (SELECT explode(sequence(DATE'2025-01-01', DATE'2026-11-01', INTERVAL 1 MONTH)) AS competencia) m
CROSS JOIN (SELECT explode(array('pessoal', 'telecom', 'licenças', 'infraestrutura', 'terceiros')) AS categoria) cat
CROSS JOIN (SELECT explode(array('orçado', 'realizado')) AS tipo) t
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clientes

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE clientes AS
SELECT id                                                         AS id_cliente,
       CASE WHEN r_seg < 0.85 THEN 'B2C'
            WHEN r_seg < 0.97 THEN 'B2B PME'
            ELSE 'B2B Corporativo' END                            AS segmento,
       element_at(array('SP', 'RJ', 'MG', 'RS', 'PR', 'BA', 'PE', 'CE', 'SC', 'GO', 'DF', 'PA'),
                  CAST(r_uf * r_uf * 12 AS INT) + 1)              AS uf,
       element_at(array('básico', 'intermediário', 'premium'),
                  CAST(r_plano * 3 AS INT) + 1)                   AS plano,
       date_add(DATE'2015-01-01', CAST(r_cad * 4000 AS INT))      AS dt_cadastro
FROM (SELECT id, rand(41) AS r_seg, rand(42) AS r_uf, rand(43) AS r_plano, rand(44) AS r_cad
      FROM range({N_CLIENTES}))
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chamadas (fato principal)
# MAGIC
# MAGIC Três características foram plantadas de propósito, porque rendem exercícios:
# MAGIC
# MAGIC - **Chave desbalanceada:** 15% das chamadas têm `id_cliente = -1` (cliente não identificado) e os demais clientes seguem distribuição concentrada.
# MAGIC - **Coluna pesada:** `observacao` tem 256 caracteres por linha. Quase ninguém precisa dela, e `SELECT *` a traz sempre.
# MAGIC - **Organização física:** a tabela é criada com `CLUSTER BY (data_ref)`, então filtros por data pulam arquivos.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE chamadas
CLUSTER BY (data_ref)
AS
WITH g AS (
  SELECT id,
         rand(1) AS r_cli,  rand(2) AS r_ident, rand(3) AS r_t,     rand(4) AS r_tma,
         rand(5) AS r_canal, rand(6) AS r_status, rand(7) AS r_csat, rand(8) AS r_fila,
         rand(9) AS r_mot,  rand(10) AS r_atd,  rand(12) AS r_tme
  FROM range({N})
),
b AS (
  SELECT id                                                        AS id_chamada,
         concat('PRT', lpad(CAST(id AS STRING), 12, '0'))          AS protocolo,
         CASE WHEN r_ident < 0.15 THEN -1
              ELSE CAST(pow(r_cli, 2) * {N_CLIENTES} AS BIGINT) END AS id_cliente,
         CAST(r_atd * {N_ATENDENTES} AS INT) + 1                   AS id_atendente,
         timestamp_seconds({INICIO_EPOCH} + CAST(r_t * {SEGUNDOS} AS BIGINT)) AS dt_inicio,
         CAST(60 + r_tma * r_tma * 1500 AS INT)                    AS tma_seg,
         CAST(r_tme * 240 AS INT)                                  AS tme_seg,
         CASE WHEN r_canal < 0.55 THEN 'voz' WHEN r_canal < 0.80 THEN 'chat'
              WHEN r_canal < 0.93 THEN 'whatsapp' ELSE 'email' END AS canal,
         element_at(array('suporte', 'retenção', 'financeiro', 'vendas', 'ouvidoria'),
                    CAST(r_fila * r_fila * 5 AS INT) + 1)          AS fila,
         element_at(array('fatura', 'cancelamento', 'falha técnica', 'troca de plano', 'cobrança indevida',
                          'segunda via', 'dúvida de uso', 'reclamação', 'elogio', 'mudança de endereço',
                          'negociação', 'outros'),
                    CAST(r_mot * 12 AS INT) + 1)                   AS motivo,
         CASE WHEN r_status < 0.78 THEN 'resolvida' WHEN r_status < 0.92 THEN 'transferida'
              ELSE 'abandonada' END                                AS status,
         CASE WHEN r_csat < 0.60 THEN NULL ELSE CAST((r_csat - 0.60) / 0.40 * 5 AS INT) + 1 END AS nota_csat,
         concat(sha2(CAST(id AS STRING), 512), sha2(CAST(id + 1 AS STRING), 512)) AS observacao
  FROM g
)
SELECT id_chamada, protocolo, id_cliente, id_atendente,
       dt_inicio,
       timestamp_seconds(unix_timestamp(dt_inicio) + tma_seg)      AS dt_fim,
       to_date(dt_inicio)                                          AS data_ref,
       canal, fila, motivo, status, tma_seg, tme_seg,
       LEAST(nota_csat, 5)                                         AS nota_csat,
       observacao
FROM b
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chamadas bruta
# MAGIC
# MAGIC Simula a camada que chega do sistema de origem: datas como texto, sem organização física e com
# MAGIC 5% das chamadas repetidas (a segunda versão chega depois, com o status atualizado).

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE chamadas_bruta AS
SELECT id_chamada, protocolo, id_cliente, id_atendente,
       date_format(dt_inicio, 'yyyy-MM-dd HH:mm:ss')               AS dt_inicio,
       date_format(dt_fim, 'yyyy-MM-dd HH:mm:ss')                  AS dt_fim,
       canal, fila, motivo, status, tma_seg, tme_seg, nota_csat, observacao,
       dt_fim                                                      AS carregado_em
FROM chamadas
UNION ALL
SELECT id_chamada, protocolo, id_cliente, id_atendente,
       date_format(dt_inicio, 'yyyy-MM-dd HH:mm:ss'),
       date_format(dt_fim, 'yyyy-MM-dd HH:mm:ss'),
       canal, fila, motivo, 'resolvida', tma_seg, tme_seg, nota_csat, observacao,
       dt_fim + INTERVAL 2 HOURS
FROM chamadas
WHERE id_chamada % 20 = 0
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Faturas (financeiro)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE faturas
CLUSTER BY (dt_emissao)
AS
WITH g AS (
  SELECT id, rand(51) AS r_cli, rand(52) AS r_d, rand(53) AS r_v, rand(54) AS r_s, rand(55) AS r_p
  FROM range({N_FATURAS})
)
SELECT id                                                          AS id_fatura,
       CAST(pow(r_cli, 2) * {N_CLIENTES} AS BIGINT)                AS id_cliente,
       date_add(DATE'2025-01-01', CAST(r_d * 699 AS INT))          AS dt_emissao,
       date_add(DATE'2025-01-01', CAST(r_d * 699 AS INT) + 10)     AS dt_vencimento,
       CASE WHEN r_s < 0.82 THEN date_add(DATE'2025-01-01', CAST(r_d * 699 AS INT) + CAST(r_p * 14 AS INT)) END AS dt_pagamento,
       CAST(round(49.9 + r_v * r_v * 900, 2) AS DECIMAL(12, 2))    AS valor,
       CASE WHEN r_s < 0.82 THEN 'paga' WHEN r_s < 0.93 THEN 'aberta' ELSE 'atrasada' END AS status
FROM g
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Arquivos CSV para o módulo de importação
# MAGIC
# MAGIC Formato brasileiro de propósito: separador `;`, vírgula decimal e data `dd/MM/yyyy`.
# MAGIC Um lote inicial e um lote novo, para o exercício de carga incremental.

# COMMAND ----------

from pyspark.sql import functions as F


def exportar_csv(condicao, destino, arquivos):
    (spark.table("faturas")
        .where(condicao)
        .select(
            "id_fatura", "id_cliente",
            F.date_format("dt_emissao", "dd/MM/yyyy").alias("dt_emissao"),
            F.date_format("dt_vencimento", "dd/MM/yyyy").alias("dt_vencimento"),
            F.date_format("dt_pagamento", "dd/MM/yyyy").alias("dt_pagamento"),
            F.regexp_replace(F.col("valor").cast("string"), r"\.", ",").alias("valor"),
            "status")
        .repartition(arquivos)
        .write.mode("overwrite").option("header", True).option("sep", ";")
        .csv(f"{pasta}/faturas_csv/{destino}"))


exportar_csv("dt_emissao < '2026-11-01' AND id_fatura % 5 = 0", "lote_inicial", 8)
exportar_csv("dt_emissao >= '2026-11-01' AND id_fatura % 5 = 0", "lote_novo", 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

tabelas = ["chamadas", "chamadas_bruta", "clientes", "faturas", "custos", "centros_custo", "atendentes", "folha"]
resumo = spark.sql(" UNION ALL ".join(
    f"SELECT '{t}' AS tabela, count(*) AS linhas FROM {t}" for t in tabelas))
display(resumo)
