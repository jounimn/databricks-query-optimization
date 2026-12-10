# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Importação inteligente
# MAGIC
# MAGIC [Trilha interativa, módulo 5](https://jounimn.github.io/databricks-query-optimization/#modulo-5) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** carregar dado novo sem reprocessar o que já está carregado, e entregar a tabela já no formato que as consultas precisam.
# MAGIC
# MAGIC Uma carga bem feita paga uma vez o custo que, mal feita, cada consumidor paga todo dia.
# MAGIC
# MAGIC | Princípio | Na prática |
# MAGIC |---|---|
# MAGIC | Ler arquivo bruto uma vez | CSV, Excel e JSON viram tabela Delta na chegada; ninguém consulta o arquivo |
# MAGIC | Tipar na carga | datas como `DATE`, valores como `DECIMAL`, uma vez só |
# MAGIC | Carregar só o novo | `COPY INTO`, Auto Loader ou `MERGE` por marca d'água |
# MAGIC | Organizar para quem lê | `CLUSTER BY` nas colunas de filtro; arquivos compactados |
# MAGIC
# MAGIC Comandos marcados com 🔷 existem só no Databricks (Delta Lake).

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType

caminho_inicial = f"{pasta}/faturas_csv/lote_inicial"
caminho_novo = f"{pasta}/faturas_csv/lote_novo"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Schema inferido × schema declarado
# MAGIC
# MAGIC `inferSchema` lê os arquivos **duas vezes**: uma para adivinhar os tipos, outra para carregar. E adivinha errado com formato brasileiro.

# COMMAND ----------

inferido = (spark.read.option("header", True).option("sep", ";")
            .option("inferSchema", True).csv(caminho_inicial))
inferido.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC As datas `dd/MM/yyyy` e o valor com vírgula decimal ficaram como texto. A inferência custou uma leitura extra e não entregou os tipos.
# MAGIC
# MAGIC Declare o schema. Na camada bruta, leia tudo como texto: nada se perde, e a conversão fica explícita no passo seguinte.

# COMMAND ----------

schema_bruto = StructType([
    StructField("id_fatura", LongType()),
    StructField("id_cliente", LongType()),
    StructField("dt_emissao", StringType()),
    StructField("dt_vencimento", StringType()),
    StructField("dt_pagamento", StringType()),
    StructField("valor", StringType()),
    StructField("status", StringType()),
])


def ler_csv(caminho, inferir=False):
    leitor = spark.read.option("header", True).option("sep", ";")
    leitor = leitor.option("inferSchema", True) if inferir else leitor.schema(schema_bruto)
    return leitor.csv(caminho)


medir("leitura com inferSchema", ler_csv(caminho_inicial, inferir=True))
medir("leitura com schema declarado", ler_csv(caminho_inicial))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tipar uma vez, com tolerância a erro
# MAGIC
# MAGIC `try_to_timestamp` e `try_cast` devolvem `NULL` quando o valor não converte, em vez de derrubar a carga inteira.
# MAGIC A linha problemática continua na tabela, e uma coluna de controle diz quais são.

# COMMAND ----------

def tipar(df):
    return df.select(
        "id_fatura",
        "id_cliente",
        F.to_date(F.try_to_timestamp("dt_emissao", F.lit("dd/MM/yyyy"))).alias("dt_emissao"),
        F.to_date(F.try_to_timestamp("dt_vencimento", F.lit("dd/MM/yyyy"))).alias("dt_vencimento"),
        F.to_date(F.try_to_timestamp("dt_pagamento", F.lit("dd/MM/yyyy"))).alias("dt_pagamento"),
        F.expr("try_cast(replace(replace(valor, '.', ''), ',', '.') AS DECIMAL(12, 2))").alias("valor"),
        "status",
        F.current_timestamp().alias("carregado_em"),
    )


tipado = tipar(ler_csv(caminho_inicial))
tipado.printSchema()

# COMMAND ----------

# Conferência de qualidade: quantas linhas não converteram?
display(tipado.agg(
    F.count("*").alias("linhas"),
    F.sum(F.col("dt_emissao").isNull().cast("int")).alias("data_invalida"),
    F.sum(F.col("valor").isNull().cast("int")).alias("valor_invalido")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Arquivo bruto vira tabela na chegada
# MAGIC
# MAGIC Consultar CSV direto obriga o motor a ler o arquivo inteiro, linha a linha, em toda consulta: não há colunas separadas nem mínimo/máximo.
# MAGIC Grave uma vez em tabela e consulte a tabela.

# COMMAND ----------

tipado.write.mode("overwrite").saveAsTable("faturas_importadas")

sobre_csv = (tipar(ler_csv(caminho_inicial))
             .where("dt_emissao >= '2026-10-01'").groupBy("status").agg(F.sum("valor").alias("valor")))
sobre_tabela = (spark.table("faturas_importadas")
                .where("dt_emissao >= '2026-10-01'").groupBy("status").agg(F.sum("valor").alias("valor")))

medir("agregação lendo o CSV", sobre_csv)
medir("agregação lendo a tabela", sobre_tabela)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 🔷 Carga incremental de arquivos com `COPY INTO`
# MAGIC
# MAGIC `COPY INTO` lembra quais arquivos já carregou. Rodar de novo não duplica nada; arquivo novo na pasta entra sozinho.
# MAGIC É o substituto do "apaga tudo e recarrega a pasta inteira".

# COMMAND ----------

# Tabela sem colunas: o COPY INTO cria o schema a partir dos arquivos (tudo como texto, que é o que se quer na camada bruta)
spark.sql("CREATE TABLE IF NOT EXISTS faturas_bronze")


def copiar(lote):
    return spark.sql(f"""
        COPY INTO faturas_bronze
        FROM '{pasta}/faturas_csv/{lote}/'
        FILEFORMAT = CSV
        PATTERN = '*.csv'
        FORMAT_OPTIONS ('header' = 'true', 'sep' = ';')
        COPY_OPTIONS ('mergeSchema' = 'true')""")


display(copiar("lote_inicial"))

# COMMAND ----------

# Segunda execução do mesmo lote: nenhum arquivo novo, nenhuma linha carregada
display(copiar("lote_inicial"))

# COMMAND ----------

# Chegou o lote de novembro: só ele entra
display(copiar("lote_novo"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Qual ferramenta para carga de arquivos**
# MAGIC
# MAGIC | Situação | Ferramenta |
# MAGIC |---|---|
# MAGIC | Milhares de arquivos ao longo do tempo, carga agendada em SQL | `COPY INTO` |
# MAGIC | Milhões de arquivos, ou chegada contínua | Auto Loader (`cloudFiles`) |
# MAGIC | Olhar um arquivo uma vez | `read_files(...)` |
# MAGIC
# MAGIC A fronteira entre `COPY INTO` e Auto Loader é a recomendação da documentação da Databricks.
# MAGIC
# MAGIC **Excel.** A partir do runtime 17.1 o Databricks lê `.xlsx` sem biblioteca externa:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT * FROM read_files(
# MAGIC   '/Volumes/main/treino_otimizacao/arquivos/planilha.xlsx',
# MAGIC   format => 'excel', headerRows => 1, dataAddress => 'Plan1!A1:G5000')
# MAGIC ```
# MAGIC
# MAGIC O mesmo formato funciona em `COPY INTO` (`FILEFORMAT = EXCEL`) e no Auto Loader.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 🔷 Carga incremental de tabela com `MERGE` e marca d'água
# MAGIC
# MAGIC Cenário: `chamadas_bruta` recebe linhas novas e versões atualizadas. Queremos manter uma tabela limpa, com uma linha por chamada.
# MAGIC
# MAGIC **Jeito caro:** todo dia, deduplicar a bruta inteira e sobrescrever a limpa.
# MAGIC **Jeito incremental:** processar só o que chegou depois da última carga.

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS chamadas_prata (
  id_chamada BIGINT, id_cliente BIGINT, id_atendente INT,
  dt_inicio TIMESTAMP, data_ref DATE,
  canal STRING, fila STRING, status STRING, tma_seg INT,
  carregado_em TIMESTAMP
)
CLUSTER BY (data_ref)
""")

# COMMAND ----------

def carga_incremental():
    marca = spark.sql("""
        SELECT CAST(coalesce(max(carregado_em), TIMESTAMP'1900-01-01') AS STRING) AS m
        FROM chamadas_prata""").first().m
    novos = spark.sql(f"""
        SELECT id_chamada,
               max_by(id_cliente, carregado_em)   AS id_cliente,
               max_by(id_atendente, carregado_em) AS id_atendente,
               to_timestamp(max_by(dt_inicio, carregado_em)) AS dt_inicio,
               to_date(max_by(dt_inicio, carregado_em))      AS data_ref,
               max_by(canal, carregado_em)        AS canal,
               max_by(fila, carregado_em)         AS fila,
               max_by(status, carregado_em)       AS status,
               max_by(tma_seg, carregado_em)      AS tma_seg,
               max(carregado_em)                  AS carregado_em
        FROM chamadas_bruta
        WHERE carregado_em > TIMESTAMP'{marca}'
        GROUP BY id_chamada""")
    novos.createOrReplaceTempView("lote_chamadas")
    return spark.sql("""
        MERGE INTO chamadas_prata AS destino
        USING lote_chamadas AS origem
        ON destino.id_chamada = origem.id_chamada
        WHEN MATCHED AND origem.carregado_em > destino.carregado_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


display(carga_incremental())

# COMMAND ----------

# Segunda execução: a marca d'água já cobre tudo, o lote vem vazio
display(carga_incremental())

# COMMAND ----------

# MAGIC %md
# MAGIC **Por que funciona.** O filtro `carregado_em > marca` limita a leitura da bruta ao que é novo. O `MERGE` só toca os arquivos da tabela limpa que contêm as chamadas do lote.
# MAGIC
# MAGIC **Cuidados**
# MAGIC
# MAGIC - A coluna de marca d'água precisa ser confiável: data de carga ou de atualização preenchida pelo sistema, não data de negócio.
# MAGIC - Deduplique o lote **antes** do `MERGE`. Duas linhas de origem para a mesma chave fazem o comando falhar.
# MAGIC - A carga precisa poder rodar duas vezes sem duplicar. Teste isso, como acima.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. 🔷 Reprocessar um período sem recarregar tudo
# MAGIC
# MAGIC Corrigiu uma regra e precisa refazer novembro? Substitua só novembro.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO chamadas_prata
# MAGIC REPLACE WHERE data_ref >= DATE'2026-11-01' AND data_ref < DATE'2026-12-01'
# MAGIC SELECT id_chamada, id_cliente, id_atendente, dt_inicio, data_ref, canal, fila, status, tma_seg,
# MAGIC        current_timestamp() AS carregado_em
# MAGIC FROM chamadas
# MAGIC WHERE data_ref >= DATE'2026-11-01' AND data_ref < DATE'2026-12-01'

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. 🔷 Arquivos pequenos
# MAGIC
# MAGIC Cargas frequentes de poucos registros deixam a tabela com milhares de arquivos minúsculos. Cada consulta passa a gastar mais tempo abrindo arquivo do que lendo dado.
# MAGIC
# MAGIC Abaixo, a mesma informação gravada em 200 pedaços e depois compactada.

# COMMAND ----------

(spark.table("chamadas").where("data_ref >= '2026-11-01'")
 .select("id_chamada", "data_ref", "fila", "canal", "status", "tma_seg")
 .repartition(200)
 .write.mode("overwrite").saveAsTable("tmp_fragmentada"))

medir("agregação com 200 arquivos pequenos",
      spark.table("tmp_fragmentada").groupBy("fila").count())

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE tmp_fragmentada

# COMMAND ----------

medir("agregação depois do OPTIMIZE",
      spark.table("tmp_fragmentada").groupBy("fila").count())

# COMMAND ----------

# MAGIC %md
# MAGIC Em tabelas gerenciadas do Unity Catalog, a **otimização preditiva** roda `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinha e vem ligada por padrão.
# MAGIC Confira antes de agendar manutenção manual: `DESCRIBE TABLE EXTENDED nome_da_tabela` mostra o campo *Predictive Optimization*.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. 🔷 Organização física: `CLUSTER BY`
# MAGIC
# MAGIC O *liquid clustering* agrupa fisicamente linhas com valores próximos nas colunas escolhidas. Filtros por essas colunas pulam arquivos (módulo 2).
# MAGIC A Databricks recomenda liquid clustering para todas as tabelas novas, no lugar de particionamento e `ZORDER`.
# MAGIC
# MAGIC **Como escolher as colunas**
# MAGIC
# MAGIC - As que mais aparecem em `WHERE` e em chave de join: quase sempre a data, às vezes mais uma dimensão.
# MAGIC - De uma a quatro. Coluna demais dilui o efeito.
# MAGIC - Tabela gerenciada no Unity Catalog: `CLUSTER BY AUTO` deixa o Databricks escolher pelas consultas reais.
# MAGIC
# MAGIC ```sql
# MAGIC ALTER TABLE chamadas_prata CLUSTER BY (data_ref, fila);   -- escolha manual
# MAGIC ALTER TABLE chamadas_prata CLUSTER BY AUTO;               -- escolha automática
# MAGIC OPTIMIZE chamadas_prata;                                  -- aplica aos dados que já existem
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Importe só o que vai usar
# MAGIC
# MAGIC Vale para qualquer origem:
# MAGIC
# MAGIC - **Banco relacional (JDBC):** mande a consulta, não a tabela. O filtro roda no banco de origem.
# MAGIC
# MAGIC   ```python
# MAGIC   (spark.read.format("jdbc")
# MAGIC       .option("url", url)
# MAGIC       .option("query", "SELECT id, dt, valor FROM pedidos WHERE dt >= '2026-11-01'")
# MAGIC       .load())
# MAGIC   ```
# MAGIC
# MAGIC - **Histórico:** a primeira carga traz tudo, as seguintes só o período novo.
# MAGIC - **Colunas:** não traga para a camada limpa o que nenhum relatório usa. Elas continuam na bruta se um dia fizerem falta.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS tmp_fragmentada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Exercício
# MAGIC
# MAGIC Chegou o lote de novembro em `faturas_csv/lote_novo`. A tabela `faturas_importadas` (seção 3) tem só o lote inicial.
# MAGIC
# MAGIC Escreva a carga do lote novo de forma que **rodar duas vezes não duplique faturas**. Use `tipar()` e um `MERGE` por `id_fatura`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução

# COMMAND ----------

tipar(ler_csv(caminho_novo)).createOrReplaceTempView("lote_faturas")

merge_faturas = """
MERGE INTO faturas_importadas AS destino
USING lote_faturas AS origem
ON destino.id_fatura = origem.id_fatura
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
display(spark.sql(merge_faturas))
display(spark.sql(merge_faturas))   # segunda vez: atualiza as mesmas linhas, não insere nenhuma
display(spark.sql("SELECT count(*) AS linhas, count(DISTINCT id_fatura) AS faturas FROM faturas_importadas"))
