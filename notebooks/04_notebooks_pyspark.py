# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Notebooks PySpark e Pandas sem derrubar o driver
# MAGIC
# MAGIC [Trilha interativa, módulo 4](https://jounimn.github.io/databricks-query-optimization/#modulo-4) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** escrever notebook que usa os executores para o trabalho pesado e o driver só para coordenar.
# MAGIC
# MAGIC Num cluster compartilhado, **o driver é de todos**. Um `toPandas()` numa tabela grande não trava só o seu notebook: trava o de quem estiver no mesmo cluster.
# MAGIC
# MAGIC | Roda nos executores (escala) | Roda no driver (não escala) |
# MAGIC |---|---|
# MAGIC | `spark.sql`, DataFrame API, funções de `pyspark.sql.functions` | `collect()`, `toPandas()`, loops `for` em linhas, pandas puro |

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Avaliação preguiçosa: cada ação recalcula tudo
# MAGIC
# MAGIC Um DataFrame é uma **receita**, não um resultado. `count()`, `display()`, `toPandas()` e `write` são ações: cada uma executa a receita do zero.
# MAGIC
# MAGIC O padrão abaixo aparece em quase todo notebook: montar um DataFrame caro e depois olhar para ele três vezes.

# COMMAND ----------

resumo = (spark.table("chamadas").where("id_cliente <> -1")
          .groupBy("id_cliente")
          .agg(F.count("*").alias("chamadas"),
               F.avg("tma_seg").alias("tma"),
               F.max("dt_inicio").alias("ultima_chamada"))
          .join(spark.table("clientes"), "id_cliente"))

inicio = time.time()
n = resumo.count()                                   # execução 1
top = resumo.orderBy(F.desc("chamadas")).limit(10).collect()   # execução 2
por_seg = resumo.groupBy("segmento").count().collect()         # execução 3
print(f"Três ações sobre a mesma receita: {time.time() - inicio:.1f} s")

# COMMAND ----------

# MAGIC %md
# MAGIC **Correção:** se o resultado intermediário será usado mais de uma vez, **materialize uma vez** numa tabela e leia dela.

# COMMAND ----------

inicio = time.time()
resumo.write.mode("overwrite").saveAsTable("tmp_resumo_cliente")   # execução única
r = spark.table("tmp_resumo_cliente")
n = r.count()
top = r.orderBy(F.desc("chamadas")).limit(10).collect()
por_seg = r.groupBy("segmento").count().collect()
print(f"Materializa uma vez e reutiliza: {time.time() - inicio:.1f} s")

# COMMAND ----------

# MAGIC %md
# MAGIC **E o `cache()`?** Guarda o resultado na memória dos executores, e num cluster compartilhado essa memória é de todos.
# MAGIC Use quando as três condições valem: o resultado cabe com folga, será reutilizado várias vezes **nesta sessão** e você chama `unpersist()` ao terminar.
# MAGIC Fora disso, tabela temporária é mais previsível e não ocupa memória alheia.
# MAGIC
# MAGIC ```python
# MAGIC resumo.cache()
# MAGIC resumo.count()        # primeira ação preenche o cache
# MAGIC ...                   # reutilizações
# MAGIC resumo.unpersist()    # sempre
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `collect()` e `toPandas()`: traga a resposta, não a tabela
# MAGIC
# MAGIC As duas funções copiam **todas as linhas** para a memória do driver. A regra é reduzir no Spark e trazer só o resultado.
# MAGIC
# MAGIC ```python
# MAGIC # NÃO rode num cluster compartilhado: traz a tabela inteira para o driver
# MAGIC pdf = spark.table("chamadas").toPandas()
# MAGIC tma_por_fila = pdf.groupby("fila")["tma_seg"].mean()
# MAGIC ```

# COMMAND ----------

# Agrega nos executores; o driver recebe 5 linhas
tma_por_fila = (spark.table("chamadas")
                .groupBy("fila").agg(F.avg("tma_seg").alias("tma"))
                .toPandas())
tma_por_fila

# COMMAND ----------

# MAGIC %md
# MAGIC Precisa mesmo de pandas para um gráfico ou modelo? Filtre, selecione colunas e limite **antes**:
# MAGIC
# MAGIC ```python
# MAGIC amostra = (spark.table("chamadas")
# MAGIC            .where("data_ref = '2026-11-10'")
# MAGIC            .select("fila", "canal", "tma_seg")
# MAGIC            .limit(50_000)
# MAGIC            .toPandas())
# MAGIC ```
# MAGIC
# MAGIC Para checar se um DataFrame tem linhas, `df.isEmpty()` para na primeira linha. `df.count() > 0` conta todas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. UDF Python × função nativa
# MAGIC
# MAGIC Uma UDF Python obriga o Spark a tirar cada linha do motor, enviar a um processo Python, executar e devolver.
# MAGIC Funções nativas rodam dentro do motor e são otimizadas. A documentação da Databricks coloca as nativas como a opção mais rápida.

# COMMAND ----------

from pyspark.sql.types import StringType


@F.udf(StringType())
def faixa_tma_udf(tma):
    if tma is None:
        return None
    if tma < 180:
        return "curta"
    if tma < 600:
        return "média"
    return "longa"


base = spark.table("chamadas").select("id_chamada", "tma_seg")

com_udf = base.withColumn("faixa", faixa_tma_udf("tma_seg"))

com_nativa = base.withColumn(
    "faixa",
    F.when(F.col("tma_seg") < 180, "curta")
     .when(F.col("tma_seg") < 600, "média")
     .when(F.col("tma_seg").isNotNull(), "longa"))

t_udf = medir("UDF Python linha a linha", com_udf.groupBy("faixa").count())
t_nat = medir("when/otherwise nativo", com_nativa.groupBy("faixa").count())

# COMMAND ----------

# MAGIC %md
# MAGIC **Ordem de preferência**
# MAGIC
# MAGIC 1. Função nativa (`F.when`, `F.regexp_extract`, `F.date_trunc`, `F.transform` e centenas de outras). Quase tudo que se faz com UDF tem equivalente.
# MAGIC 2. UDF vetorizada (`pandas_udf`), que processa lotes em vez de linhas. No runtime 18 existem também as UDFs Arrow nativas.
# MAGIC 3. UDF Python comum, só para lógica que realmente não existe nativa.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Loop em linhas × operação em coluna
# MAGIC
# MAGIC O hábito de planilha é pensar linha a linha. Em dados, pense na coluna inteira.
# MAGIC O exemplo usa no máximo 20 mil linhas de propósito: com a tabela toda, a versão em loop não termina em tempo razoável.

# COMMAND ----------

pdf = (spark.table("chamadas").where("data_ref >= '2026-11-10' AND data_ref < '2026-11-17'")
       .select("tma_seg", "tme_seg").limit(20_000).toPandas())

inicio = time.time()
total = []
for _, linha in pdf.iterrows():
    total.append(linha["tma_seg"] + linha["tme_seg"])
pdf["tempo_total_loop"] = total
t_loop = time.time() - inicio

inicio = time.time()
pdf["tempo_total_vet"] = pdf["tma_seg"] + pdf["tme_seg"]
t_vet = time.time() - inicio

print(f"iterrows: {t_loop:.3f} s | coluna inteira: {t_vet:.4f} s | linhas: {len(pdf)}")
assert (pdf["tempo_total_loop"] == pdf["tempo_total_vet"]).all()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `withColumn` em loop
# MAGIC
# MAGIC Cada `withColumn` acrescenta uma camada ao plano. Dezenas deles em loop deixam a **análise do plano** lenta, antes de qualquer dado ser lido.
# MAGIC Crie todas as colunas de uma vez com `withColumns` ou `select`.

# COMMAND ----------

base = spark.table("chamadas").select("id_chamada", "tma_seg", "tme_seg")

# Evite
df_loop = base
for i in range(1, 31):
    df_loop = df_loop.withColumn(f"tma_x{i}", F.col("tma_seg") * i)

# Prefira
df_unico = base.withColumns({f"tma_x{i}": F.col("tma_seg") * i for i in range(1, 31)})

assert df_loop.columns == df_unico.columns
print(f"{len(df_unico.columns)} colunas criadas em uma única projeção")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Partições: deixe o motor decidir
# MAGIC
# MAGIC - Não fixe `spark.sql.shuffle.partitions` por hábito. A execução adaptativa já junta partições pequenas depois de cada shuffle.
# MAGIC - `repartition(1)` ou `coalesce(1)` em dado grande manda tudo para uma única tarefa. Só para exportar resultado **pequeno e já agregado**.
# MAGIC - Para escrever tabela, não reparticione manualmente: o Databricks ajusta o tamanho dos arquivos na escrita.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Vem do pandas? Duas pontes
# MAGIC
# MAGIC **pandas API on Spark** mantém a sintaxe do pandas e executa distribuído:
# MAGIC
# MAGIC ```python
# MAGIC import pyspark.pandas as ps
# MAGIC psdf = ps.read_table("chamadas")
# MAGIC psdf.groupby("fila")["tma_seg"].mean()
# MAGIC ```
# MAGIC
# MAGIC **SQL dentro do notebook** costuma ser o caminho mais curto para quem já sabe SQL: `spark.sql("...")` devolve um DataFrame.
# MAGIC
# MAGIC O padrão saudável: Spark ou SQL para chegar a um resultado pequeno; pandas só nesse resultado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Etiqueta de cluster compartilhado
# MAGIC
# MAGIC - Terminou? **Desanexe o notebook** (Detach). Variáveis e caches de notebook anexado ocupam memória do driver.
# MAGIC - Apague tabelas temporárias que criou.
# MAGIC - Rotina que roda todo dia não é trabalho de notebook interativo: vira **Job** (módulo 9).
# MAGIC - Célula rodando há muito mais que o esperado: cancele e olhe o plano. Esperar não conserta.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS tmp_resumo_cliente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Exercício
# MAGIC
# MAGIC O trecho abaixo calcula, por atendente, o percentual de chamadas longas (TMA acima de 10 minutos) em novembro.
# MAGIC Ele funciona, e tem quatro problemas deste módulo. Reescreva sem trazer a tabela ao driver.
# MAGIC
# MAGIC ```python
# MAGIC pdf = spark.table("chamadas").toPandas()                          # 1
# MAGIC pdf = pdf[pdf["data_ref"].astype(str).str.startswith("2026-11")]  # 2
# MAGIC resultado = {}
# MAGIC for _, linha in pdf.iterrows():                                   # 3
# MAGIC     atd = linha["id_atendente"]
# MAGIC     longas, total = resultado.get(atd, (0, 0))
# MAGIC     resultado[atd] = (longas + (1 if linha["tma_seg"] > 600 else 0), total + 1)
# MAGIC print(len(resultado))                                             # 4: e o resultado, vai para onde?
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC 1. Sem `toPandas()` da tabela inteira.
# MAGIC 2. Filtro de data como intervalo, aplicado na leitura.
# MAGIC 3. Agregação nos executores em vez de loop.
# MAGIC 4. Resultado gravado em tabela, para ninguém precisar recalcular.

# COMMAND ----------

pct_longas = (spark.table("chamadas")
              .where("data_ref >= '2026-11-01' AND data_ref < '2026-12-01'")
              .groupBy("id_atendente")
              .agg(F.count("*").alias("chamadas"),
                   F.avg((F.col("tma_seg") > 600).cast("int")).alias("pct_longas")))

medir("percentual de chamadas longas por atendente", pct_longas)
display(pct_longas.orderBy(F.desc("pct_longas")).limit(5))
