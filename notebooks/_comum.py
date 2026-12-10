# Databricks notebook source
# MAGIC %md
# MAGIC # _comum · configuração compartilhada
# MAGIC
# MAGIC [Trilha interativa](https://jounimn.github.io/databricks-query-optimization/) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC Todos os notebooks do treinamento começam com `%run ./_comum`. Este notebook:
# MAGIC
# MAGIC 1. cria os widgets **catalogo**, **esquema** e **pasta_arquivos** no topo da tela;
# MAGIC 2. posiciona a sessão no esquema do treinamento (assim os exemplos usam só o nome da tabela);
# MAGIC 3. define a função `medir()`, usada para comparar o antes e o depois.
# MAGIC
# MAGIC **Sem Unity Catalog?** Use `catalogo = hive_metastore` e informe em `pasta_arquivos` um caminho como `dbfs:/tmp/treino_otimizacao`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "main", "Catálogo")
dbutils.widgets.text("esquema", "treino_otimizacao", "Esquema")
dbutils.widgets.text("pasta_arquivos", "", "Pasta de arquivos (vazio = Volume)")

catalogo = dbutils.widgets.get("catalogo").strip()
esquema = dbutils.widgets.get("esquema").strip()
pasta = dbutils.widgets.get("pasta_arquivos").strip().rstrip("/") or f"/Volumes/{catalogo}/{esquema}/arquivos"

spark.sql(f"USE CATALOG {catalogo}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}")
spark.sql(f"USE SCHEMA {esquema}")
if pasta.startswith("/Volumes/"):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.{esquema}.arquivos")

# COMMAND ----------

import time


def medir(nome, df):
    """Executa o DataFrame inteiro, sem trazer linhas ao driver, e mostra o tempo.

    O formato `noop` obriga o Spark a calcular todas as linhas e descarta o resultado.
    Serve para comparar duas versões da mesma consulta em condições iguais.
    """
    inicio = time.time()
    try:
        df.write.format("noop").mode("overwrite").save()
    except Exception:
        # Alguns modos de acesso não liberam o formato noop.
        # Alternativa: calcula todas as colunas de todas as linhas e traz ao driver uma única linha.
        from pyspark.sql import functions as _F
        inicio = time.time()
        df.select(_F.sum(_F.hash(*df.columns))).collect()
    segundos = time.time() - inicio
    print(f"{nome:<52} {segundos:7.1f} s")
    return segundos


print(f"Esquema em uso: {catalogo}.{esquema}")
print(f"Pasta de arquivos: {pasta}")
