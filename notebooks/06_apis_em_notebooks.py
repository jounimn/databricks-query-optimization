# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Chamadas de API em notebooks
# MAGIC
# MAGIC [Trilha interativa, módulo 6](https://jounimn.github.io/databricks-query-optimization/#modulo-6) · [Guia em PDF](https://jounimn.github.io/databricks-query-optimization/guia/guia-otimizacao-queries.pdf) · [Repositório](https://github.com/jounimn/databricks-query-optimization)
# MAGIC
# MAGIC **Objetivo:** extrair dados de API sem segurar o cluster, sem perder o que já foi baixado e sem estourar o limite do fornecedor.
# MAGIC
# MAGIC Chamada de API é trabalho de **espera**, não de processamento. Enquanto o notebook espera a resposta, o cluster inteiro fica ligado e cobrando.
# MAGIC Por isso as regras aqui são diferentes das dos outros módulos:
# MAGIC
# MAGIC | Regra | Motivo |
# MAGIC |---|---|
# MAGIC | Rodar em compute pequeno e dedicado (job de um nó ou serverless) | a espera não usa executores |
# MAGIC | Gravar o bruto a cada lote de páginas | falha na página 180 não perde as 179 anteriores |
# MAGIC | Retentar com espera crescente e respeitar `Retry-After` | erro transitório e limite de requisições são normais |
# MAGIC | Pedir só o que mudou desde a última extração | menos páginas, menos tempo ligado |
# MAGIC | Paralelizar com threads no driver, com teto | o gargalo é a API, não o Spark |
# MAGIC | Nunca chamar API dentro de UDF linha a linha | concorrência sem controle e chamadas repetidas |
# MAGIC
# MAGIC Este notebook usa uma **API simulada** em Python, com latência, limite de requisições e erros. Roda sem rede e sem credencial.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

import json
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

from pyspark.sql import functions as F


class ApiFalsa:
    """Simula uma API REST paginada de pesquisas de satisfação.

    - cada chamada demora `latencia` segundos;
    - mais de `limite_por_seg` chamadas em um segundo devolvem 429 com Retry-After;
    - a primeira tentativa de algumas páginas devolve 503 (erro transitório).
    """

    def __init__(self, total=2000, por_pagina=50, latencia=0.1, limite_por_seg=20):
        self.total, self.por_pagina = total, por_pagina
        self.latencia, self.limite = latencia, limite_por_seg
        self._janela, self._tentativas = [], {}
        self._trava = threading.Lock()
        self.chamadas = 0
        self.recusadas = 0

    def _registro(self, i):
        base = datetime(2026, 11, 1)
        return {"id_pesquisa": i, "id_chamada": i * 7,
                "nota": (i * 37) % 5 + 1,
                "comentario": f"comentário {i}",
                "atualizado_em": (base + timedelta(minutes=i * 20)).strftime("%Y-%m-%d %H:%M:%S")}

    def get(self, pagina, atualizado_desde=None):
        """Devolve (status, cabeçalhos, corpo_em_texto)."""
        agora = time.time()
        with self._trava:
            self.chamadas += 1
            self._janela = [t for t in self._janela if agora - t < 1.0]
            if len(self._janela) >= self.limite:
                self.recusadas += 1
                return 429, {"Retry-After": "0.3"}, ""
            self._janela.append(agora)
            tentativa = self._tentativas.get(pagina, 0) + 1
            self._tentativas[pagina] = tentativa
        time.sleep(self.latencia)
        if pagina % 13 == 0 and tentativa == 1:
            return 503, {}, ""
        ids = range(self.total)
        if atualizado_desde:
            ids = [i for i in ids if self._registro(i)["atualizado_em"] > atualizado_desde]
        ini = (pagina - 1) * self.por_pagina
        itens = [self._registro(i) for i in list(ids)[ini:ini + self.por_pagina]]
        total_paginas = -(-len(ids) // self.por_pagina)
        return 200, {}, json.dumps({"pagina": pagina, "total_paginas": total_paginas, "itens": itens})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. O jeito ingênuo
# MAGIC
# MAGIC Loop simples, tudo acumulado numa lista, tabela criada só no fim. Qualquer erro no meio perde tudo.

# COMMAND ----------

api = ApiFalsa()
acumulado = []
try:
    pagina, total_paginas = 1, 1
    while pagina <= total_paginas:
        status, _, corpo = api.get(pagina)
        if status != 200:
            raise RuntimeError(f"API devolveu {status} na página {pagina}")
        dados = json.loads(corpo)
        total_paginas = dados["total_paginas"]
        acumulado.extend(dados["itens"])
        pagina += 1
except RuntimeError as erro:
    print(f"Falhou: {erro}. {len(acumulado)} registros baixados e nada gravado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cliente com retentativa
# MAGIC
# MAGIC Três comportamentos que toda chamada de API precisa:
# MAGIC
# MAGIC - **Timeout:** sem ele, uma conexão pendurada segura o notebook (e o cluster) indefinidamente.
# MAGIC - **Retentativa com espera crescente** para erros 5xx, com um pouco de aleatoriedade para as threads não baterem juntas.
# MAGIC - **Respeito ao `Retry-After`** quando a API devolve 429.
# MAGIC
# MAGIC E um **prazo total por página**: retentar para sempre também segura o cluster.

# COMMAND ----------

def buscar_pagina(api, pagina, atualizado_desde=None, max_erros=5, prazo_seg=60):
    inicio, erros = time.time(), 0
    while time.time() - inicio < prazo_seg:
        status, cabecalhos, corpo = api.get(pagina, atualizado_desde)
        if status == 200:
            return json.loads(corpo)
        if status == 429:                      # limite de requisições: espera o que a API pediu
            espera = float(cabecalhos.get("Retry-After", 1)) + random.uniform(0, 0.2)
        elif status >= 500:                    # erro transitório: espera crescente, número limitado de vezes
            erros += 1
            if erros > max_erros:
                break
            espera = min(0.2 * 2 ** (erros - 1), 5) + random.uniform(0, 0.1)
        else:                                  # 4xx: pedido errado, retentar não resolve
            raise RuntimeError(f"Erro {status} na página {pagina}")
        time.sleep(espera)
    raise RuntimeError(f"Página {pagina} não respondeu dentro do prazo de {prazo_seg} s")

# COMMAND ----------

# MAGIC %md
# MAGIC Com uma API real, a biblioteca `requests` faz isso com poucas linhas. O `timeout` vai em **toda** chamada.
# MAGIC
# MAGIC ```python
# MAGIC import requests
# MAGIC from requests.adapters import HTTPAdapter
# MAGIC from urllib3.util.retry import Retry
# MAGIC
# MAGIC sessao = requests.Session()
# MAGIC sessao.mount("https://", HTTPAdapter(max_retries=Retry(
# MAGIC     total=5, backoff_factor=0.5,
# MAGIC     status_forcelist=[429, 500, 502, 503, 504],
# MAGIC     respect_retry_after_header=True)))
# MAGIC sessao.headers["Authorization"] = "Bearer " + dbutils.secrets.get("escopo_da_area", "token_api")
# MAGIC
# MAGIC resposta = sessao.get(url, params={"page": 1, "updated_since": marca}, timeout=(5, 30))
# MAGIC resposta.raise_for_status()
# MAGIC ```
# MAGIC
# MAGIC **Credenciais.** Token nunca fica escrito no notebook: use `dbutils.secrets.get(escopo, chave)`. O valor não aparece nem se você der `print`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gravar o bruto a cada lote e conseguir retomar
# MAGIC
# MAGIC O texto da resposta vai para uma tabela bruta, como veio, junto com a página e a hora da extração.
# MAGIC Se a extração cair, a próxima execução consulta a tabela e continua da página seguinte.
# MAGIC
# MAGIC Guardar o JSON bruto tem um segundo ganho: se a regra de leitura mudar, você reprocessa a tabela sem chamar a API de novo.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS api_pesquisas_bronze")
spark.sql("""
CREATE TABLE api_pesquisas_bronze (
  execucao STRING, pagina INT, payload STRING, extraido_em TIMESTAMP
)""")


def gravar_lote(execucao, paginas):
    linhas = [(execucao, p, json.dumps(corpo), datetime.now()) for p, corpo in paginas]
    (spark.createDataFrame(linhas, "execucao STRING, pagina INT, payload STRING, extraido_em TIMESTAMP")
     .write.mode("append").saveAsTable("api_pesquisas_bronze"))


def extrair(api, execucao, atualizado_desde=None, threads=1, paginas_por_lote=10, parar_na_pagina=None):
    """Extrai todas as páginas, gravando a cada lote. Retoma de onde a execução parou."""
    feitas = spark.sql(f"""
        SELECT coalesce(max(pagina), 0) AS p FROM api_pesquisas_bronze WHERE execucao = '{execucao}'""").first().p
    primeira = buscar_pagina(api, 1, atualizado_desde)
    total = primeira["total_paginas"]
    pendentes = list(range(feitas + 1, total + 1))
    if parar_na_pagina:
        pendentes = [p for p in pendentes if p <= parar_na_pagina]
    print(f"[{execucao}] {total} páginas no total, {feitas} já gravadas, {len(pendentes)} a buscar")

    with ThreadPoolExecutor(max_workers=threads) as pool:
        for i in range(0, len(pendentes), paginas_por_lote):
            lote = pendentes[i:i + paginas_por_lote]
            corpos = list(pool.map(lambda p: buscar_pagina(api, p, atualizado_desde), lote))
            gravar_lote(execucao, zip(lote, corpos))
    return len(pendentes)

# COMMAND ----------

# Primeira tentativa: simulamos uma queda na página 20
api = ApiFalsa()
extrair(api, "carga_completa", parar_na_pagina=20)

# COMMAND ----------

# Segunda tentativa: retoma da página 21. Nada é baixado duas vezes.
extrair(api, "carga_completa")
display(spark.sql("SELECT execucao, count(*) AS paginas, max(pagina) AS ultima FROM api_pesquisas_bronze GROUP BY execucao"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Paralelismo: threads no driver, com teto
# MAGIC
# MAGIC Esperar resposta de rede não usa CPU, então threads no driver resolvem. O limite é o da **API**: aqui, 20 requisições por segundo.
# MAGIC
# MAGIC O teste abaixo busca as mesmas 40 páginas com 1, 2 e 8 threads.

# COMMAND ----------

def cronometrar_threads(threads):
    api = ApiFalsa()
    inicio = time.time()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        list(pool.map(lambda p: buscar_pagina(api, p), range(1, 41)))
    print(f"{threads} thread(s): {time.time() - inicio:4.1f} s | chamadas feitas: {api.chamadas:3d} | recusadas por limite: {api.recusadas}")


for n in (1, 2, 8):
    cronometrar_threads(n)

# COMMAND ----------

# MAGIC %md
# MAGIC **Leitura do resultado.** De 1 para 2 threads o tempo cai perto da metade. Com 8, a API começa a recusar chamadas: o tempo quase não melhora e você gasta cota do fornecedor com requisições rejeitadas.
# MAGIC
# MAGIC O tempo mínimo é `páginas ÷ limite por segundo`. Dimensione as threads para ficar logo abaixo do limite.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Ler o JSON com Spark, depois de gravado
# MAGIC
# MAGIC A interpretação do JSON acontece sobre a tabela bruta, com schema declarado. Uma linha por pesquisa, mantendo a versão mais recente de cada uma.

# COMMAND ----------

schema_payload = """
  pagina INT, total_paginas INT,
  itens ARRAY<STRUCT<id_pesquisa BIGINT, id_chamada BIGINT, nota INT, comentario STRING, atualizado_em STRING>>
"""


def atualizar_prata():
    spark.sql(f"""
        CREATE OR REPLACE TABLE api_pesquisas AS
        SELECT id_pesquisa,
               max_by(id_chamada, atualizado_em)  AS id_chamada,
               max_by(nota, atualizado_em)        AS nota,
               max_by(comentario, atualizado_em)  AS comentario,
               max(atualizado_em)                 AS atualizado_em
        FROM (
          SELECT item.id_pesquisa, item.id_chamada, item.nota, item.comentario,
                 to_timestamp(item.atualizado_em) AS atualizado_em
          FROM (SELECT explode(from_json(payload, '{schema_payload}').itens) AS item FROM api_pesquisas_bronze)
        )
        GROUP BY id_pesquisa""")
    return spark.table("api_pesquisas").count()


print(f"{atualizar_prata()} pesquisas na tabela limpa")

# COMMAND ----------

# MAGIC %md
# MAGIC Em tabela grande, troque o `CREATE OR REPLACE` por um `MERGE` só com as páginas da última execução (módulo 5).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Extração incremental
# MAGIC
# MAGIC Quase toda API aceita um parâmetro do tipo `updated_since`. A marca d'água vem da própria tabela limpa.
# MAGIC A execução diária passa a buscar poucas páginas em vez de todas.

# COMMAND ----------

marca = spark.sql("SELECT date_format(max(atualizado_em) - INTERVAL 2 DAYS, 'yyyy-MM-dd HH:mm:ss') AS m FROM api_pesquisas").first().m
print(f"Buscando o que mudou depois de {marca}")

api = ApiFalsa()
extrair(api, "incremental_dia_seguinte", atualizado_desde=marca, threads=2)
print(f"{atualizar_prata()} pesquisas na tabela limpa (as repetidas foram consolidadas)")

# COMMAND ----------

# MAGIC %md
# MAGIC A marca recua dois dias de propósito: uma **janela de sobreposição** cobre registros que a API entregou com atraso. Como a tabela limpa consolida por `id_pesquisa`, buscar de novo não duplica.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. O que não fazer: API dentro de UDF
# MAGIC
# MAGIC ```python
# MAGIC @F.udf("string")
# MAGIC def consultar_cadastro(id_cliente):          # NÃO faça
# MAGIC     return requests.get(f"{url}/clientes/{id_cliente}").text
# MAGIC
# MAGIC chamadas.withColumn("cadastro", consultar_cadastro("id_cliente"))
# MAGIC ```
# MAGIC
# MAGIC Problemas, em ordem de gravidade:
# MAGIC
# MAGIC 1. **Uma requisição por linha**, não por cliente. Veja a diferença abaixo.
# MAGIC 2. **Concorrência sem controle:** cada núcleo de cada executor dispara chamadas ao mesmo tempo. O limite da API estoura.
# MAGIC 3. **Reexecução:** se uma tarefa falha, o Spark a repete e refaz todas as chamadas dela.
# MAGIC 4. **Executores presos** esperando rede, indisponíveis para os outros usuários do cluster.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*)                   AS requisicoes_com_udf_por_linha,
# MAGIC        count(DISTINCT id_cliente) AS requisicoes_necessarias
# MAGIC FROM chamadas
# MAGIC WHERE id_cliente <> -1

# COMMAND ----------

# MAGIC %md
# MAGIC **Padrão correto para enriquecimento:** extraia as chaves distintas, consulte a API uma vez por chave com o cliente das seções 2 a 4, grave o resultado numa tabela e faça `JOIN`.
# MAGIC O enriquecimento vira uma dimensão reutilizável, e a consulta analítica não depende da API estar no ar.
# MAGIC
# MAGIC **`http_request` do Databricks SQL.** Existe a função `http_request`, que usa conexões HTTP do Unity Catalog e guarda a credencial fora do código.
# MAGIC A documentação é explícita: ela tem limite de taxa e serve para uso interativo, não para lote com muitas linhas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Onde e como agendar
# MAGIC
# MAGIC - **Job agendado**, não notebook aberto no cluster compartilhado.
# MAGIC - **Compute de um nó** ou serverless: o trabalho é do driver.
# MAGIC - **Timeout no job** (por exemplo, o dobro da duração normal) e alerta de falha por e-mail.
# MAGIC - **Horário:** fora do pico da API e antes do refresh dos relatórios que dependem dela.
# MAGIC - **Reexecução segura:** como a extração retoma e a tabela limpa consolida, "rodar de novo" é sempre a resposta para falha.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Exercício
# MAGIC
# MAGIC O fornecedor reduziu o limite para **5 requisições por segundo**, e a extração completa tem 40 páginas.
# MAGIC
# MAGIC 1. Qual é o tempo mínimo teórico da extração?
# MAGIC 2. Meça com 1, 2 e 4 threads usando `ApiFalsa(limite_por_seg=5)`. Quantas threads você configuraria?

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solução
# MAGIC
# MAGIC 1. 40 páginas ÷ 5 por segundo = 8 segundos, no mínimo.
# MAGIC 2. Cada chamada leva 0,1 s, então uma única thread já tenta 10 por segundo, acima do limite. Nenhuma quantidade de threads resolve: todas batem no limite.

# COMMAND ----------

for n in (1, 2, 4):
    api = ApiFalsa(limite_por_seg=5)
    inicio = time.time()
    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(lambda p: buscar_pagina(api, p), range(1, 41)))
    print(f"{n} thread(s): {time.time() - inicio:4.1f} s | recusadas por limite: {api.recusadas}")

# COMMAND ----------

# MAGIC %md
# MAGIC Mais threads chegam perto dos 8 segundos, ao custo de várias vezes mais chamadas recusadas. Fornecedores costumam bloquear clientes que insistem assim.
# MAGIC
# MAGIC A resposta certa é **não bater no limite**: controlar o ritmo do lado do cliente, um pouco abaixo do permitido.

# COMMAND ----------

class Ritmo:
    """Garante um intervalo mínimo entre requisições, somando todas as threads."""

    def __init__(self, por_segundo):
        self.intervalo = 1.0 / por_segundo
        self.proxima = 0.0
        self.trava = threading.Lock()

    def aguardar(self):
        with self.trava:
            agora = time.time()
            espera = max(0.0, self.proxima - agora)
            self.proxima = max(agora, self.proxima) + self.intervalo
        time.sleep(espera)


class ApiNoRitmo:
    """Embrulha a API: toda tentativa, inclusive as retentativas, espera a sua vez."""

    def __init__(self, api, ritmo):
        self.api, self.ritmo = api, ritmo

    def get(self, *args, **kwargs):
        self.ritmo.aguardar()
        return self.api.get(*args, **kwargs)


api = ApiFalsa(limite_por_seg=5)
api_no_ritmo = ApiNoRitmo(api, Ritmo(por_segundo=4.5))

inicio = time.time()
with ThreadPoolExecutor(max_workers=2) as pool:
    list(pool.map(lambda p: buscar_pagina(api_no_ritmo, p), range(1, 41)))
print(f"2 threads com ritmo de 4,5/s: {time.time() - inicio:4.1f} s | recusadas por limite: {api.recusadas}")

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS api_pesquisas_bronze")
spark.sql("DROP TABLE IF EXISTS api_pesquisas")
