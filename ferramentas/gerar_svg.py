# Gera os diagramas do treinamento em SVG, com tema claro/escuro embutido.
import html, os
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "img")
STYLE = """
.bg{fill:#ffffff}.pn{fill:#f1f4f3}.ink{fill:#13201e}.mu{fill:#586a66}.ln{stroke:#9fb0ac;fill:none}.lns{stroke:#c9d4d1;fill:none}
.card{fill:#ffffff;stroke:#c9d4d1}.ac{fill:#0c6f63}.acs{fill:#dcefeb;stroke:#0c6f63}.acl{stroke:#0c6f63;fill:none}
.bad{fill:#a8432b}.bads{fill:#f7e6e0;stroke:#a8432b}.badl{stroke:#a8432b;fill:none}
.good{fill:#1d7446}.goods{fill:#e0f1e7;stroke:#1d7446}.goodl{stroke:#1d7446;fill:none}
.off{fill:#e6ebea;stroke:#c9d4d1}.wh{fill:#ffffff}
text{font-family:"IBM Plex Sans","Segoe UI",system-ui,-apple-system,Arial,sans-serif;font-size:13px;fill:#13201e}
.h{font-weight:600;font-size:14px}.s{font-size:11.5px;fill:#586a66}.m{font-family:"IBM Plex Mono",ui-monospace,Consolas,monospace;font-size:12px}
.tac{fill:#0c6f63;font-weight:600}.tbad{fill:#a8432b;font-weight:600}.tgood{fill:#1d7446;font-weight:600}.tw{fill:#ffffff;font-weight:600}
@media (prefers-color-scheme:dark){
.bg{fill:#161f1e}.pn{fill:#0e1413}.ink{fill:#e3ebe8}.mu{fill:#93a6a1}.ln{stroke:#5d706c}.lns{stroke:#2f3f3c}
.card{fill:#1b2625;stroke:#34443f}.ac{fill:#55c4b2}.acs{fill:#17322e;stroke:#55c4b2}.acl{stroke:#55c4b2}
.bad{fill:#ee8f76}.bads{fill:#33201a;stroke:#ee8f76}.badl{stroke:#ee8f76}
.good{fill:#6fcf97}.goods{fill:#17301f;stroke:#6fcf97}.goodl{stroke:#6fcf97}
.off{fill:#222e2c;stroke:#34443f}.wh{fill:#161f1e}
text{fill:#e3ebe8}.s{fill:#93a6a1}.tac{fill:#55c4b2}.tbad{fill:#ee8f76}.tgood{fill:#6fcf97}.tw{fill:#0e1413}}
"""
E = html.escape
def R(x, y, w, h, c="card", rx=8, extra=""): return f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" class="{c}" {extra}/>'
def T(x, y, s, c="", a="start"): return f'<text x="{x}" y="{y}" class="{c}" text-anchor="{a}">{E(s)}</text>'
def L(x1, y1, x2, y2, c="ln", w=1.5, dash=False, arrow=True):
    d = ' stroke-dasharray="5 4"' if dash else ""
    mk = f' marker-end="url(#a-{c})"' if arrow else ""
    return f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" class="{c}" stroke-width="{w}"{d}{mk}/>'
def P(d, c="ln", w=1.5, dash=False, arrow=True):
    ds = ' stroke-dasharray="5 4"' if dash else ""
    mk = f' marker-end="url(#a-{c})"' if arrow else ""
    return f'<path d="{d}" class="{c}" stroke-width="{w}"{ds}{mk}/>'
def B(x, y, w, h, lines, c="card", tc=None, rx=8):
    """Caixa com linhas de texto centralizadas. lines: lista de (texto, classe)."""
    lines = [(l, "h") if isinstance(l, str) else l for l in lines]
    out = [R(x, y, w, h, c, rx)]
    passo = 17
    y0 = y + h / 2 - (len(lines) - 1) * passo / 2 + 4.5
    for i, (s, cl) in enumerate(lines):
        out.append(T(x + w / 2, y0 + i * passo, s, cl if not tc or i else tc, "middle"))
    return "".join(out)
def X(cx, cy, r=7, c="badl"): return L(cx - r, cy - r, cx + r, cy + r, c, 2.2, arrow=False) + L(cx - r, cy + r, cx + r, cy - r, c, 2.2, arrow=False)
def marcadores():
    out = []
    for c, cor in [("ln", "mu"), ("acl", "ac"), ("badl", "bad"), ("goodl", "good")]:
        out.append(f'<marker id="a-{c}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" class="{cor}"/></marker>')
    return "".join(out)
def salvar(nome, w, h, titulo, desc, corpo):
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-labelledby="t d">'
           f'<title id="t">{E(titulo)}</title><desc id="d">{E(desc)}</desc><style>{STYLE}</style><defs>{marcadores()}</defs>'
           f'{R(0.5, 0.5, w - 1, h - 1, "bg", 12)}{R(0.5, 0.5, w - 1, h - 1, "lns", 12)}{"".join(corpo)}</svg>')
    open(os.path.join(OUT, nome + ".svg"), "w", encoding="utf-8").write(svg)

W = 760
# 1 — caminho de uma query e os quatro pontos de custo
c = [T(24, 30, "O caminho de uma query e onde ela gasta recurso", "h")]
xs = [24, 200, 376, 552]
rot = [("Storage", "arquivos da tabela", "card"), ("Executores", "leem e filtram", "acs"), ("Executores", "JOIN, GROUP BY", "acs"), ("Driver", "junta o resultado", "acs")]
for i, (a, b, cl) in enumerate(rot):
    c.append(B(xs[i], 52, 150, 62, [a, (b, "s")], cl))
    if i < 3: c.append(L(xs[i] + 152, 83, xs[i + 1] - 4, 83))
c.append(L(702, 83, 736, 83)); c.append(T(724, 72, "você", "s", "middle"))
for i, (n, nome, d) in enumerate([("1", "Leitura", "bytes e arquivos lidos"), ("2", "Shuffle", "troca entre máquinas"), ("3", "Driver", "dados no nó central")]):
    x = xs[i + 1]
    c.append(f'<circle cx="{x + 12}" cy="141" r="11" class="ac"/>' + T(x + 12, 145.5, n, "tw", "middle"))
    c.append(T(x + 30, 139, nome, "h") + T(x + 30, 155, d, "s"))
c.append(R(24, 176, 712, 50, "bads") + f'<circle cx="48" cy="201" r="11" class="bad"/>' + T(48, 205.5, "4", "tw", "middle"))
c.append(T(68, 198, "Ociosidade", "h") + T(68, 214, "o compute cobra pelo tempo ligado, com ou sem query rodando", "s"))
salvar("custos", W, 246, "Os quatro pontos de custo de uma query", "Storage, leitura nos executores, shuffle, driver e a faixa de ociosidade que cobre o tempo todo.", c)

# 2 — cada carga no seu compute
c = [T(24, 30, "Cada carga no seu compute", "h")]
linhas = [("Exploração em notebook", "all-purpose compartilhado", "ou notebook serverless"), ("Rotina agendada", "Job", "jobs compute ou serverless"), ("Power BI, DBeaver, SQL ad hoc", "SQL warehouse", "de preferência serverless")]
for i, (a, b, s) in enumerate(linhas):
    y = 50 + i * 66
    c.append(B(24, y, 250, 50, [a], "card")); c.append(L(276, y + 25, 452, y + 25, "goodl")); c.append(B(456, y, 280, 50, [b, (s, "s")], "goods"))
c.append(P("M150,116 C150,96 330,104 452,84", "badl", 1.5, True)); c.append(X(318, 99)); c.append(T(24, 262, "✕  evite: rotina agendada rodando no all-purpose compartilhado", "tbad"))
salvar("compute", W, 280, "Cada carga no seu compute", "Exploração em all-purpose, rotina agendada em job, BI em SQL warehouse; rotina em all-purpose é o que evitar.", c)

# 3 — anatomia de um plano
c = [T(24, 30, "Um plano de execução, lido de baixo para cima", "h")]
nos = [("HashAggregate", "soma final por fila", "card"), ("Exchange", "shuffle: linhas trocam de máquina", "bads"), ("HashAggregate", "soma parcial em cada executor", "card"), ("Filter", "canal = 'voz'", "card"), ("Scan chamadas", "lê os arquivos da tabela", "acs")]
for i, (a, b, cl) in enumerate(nos):
    y = 48 + i * 56
    c.append(B(70, y, 300, 44, [a, (b, "s")], cl))
    if i: c.append(L(220, y - 1, 220, y - 11))
c.append(L(40, 316, 40, 56, "acl", 2)); c.append(f'<text x="30" y="200" class="s" text-anchor="middle" transform="rotate(-90 30 200)">ordem de leitura</text>')
c.append(L(372, 294, 420, 294, "acl", 1.2, arrow=False)); c.append(T(428, 284, "ReadSchema", "m") + T(428, 300, "quais colunas saíram do disco", "s"))
c.append(T(428, 320, "PushedFilters", "m") + T(428, 336, "quais filtros valeram já na leitura", "s"))
c.append(L(372, 126, 420, 126, "badl", 1.2, arrow=False)); c.append(T(428, 122, "o ponto caro do plano", "tbad") + T(428, 138, "quanto menos linhas e colunas chegam aqui, melhor", "s"))
c.append(L(372, 70, 420, 70, "ln", 1.2, arrow=False)); c.append(T(428, 74, "resultado: 5 linhas", "s"))
salvar("plano", W, 352, "Anatomia de um plano de execução", "Scan, Filter, HashAggregate parcial, Exchange e HashAggregate final, com ReadSchema e PushedFilters no Scan.", c)

# 4 — armazenamento colunar
c = [T(24, 30, "A tabela é gravada coluna por coluna", "h")]
cols = [("id_chamada", 70, 0), ("data_ref", 64, 0), ("fila", 54, 1), ("canal", 54, 1), ("status", 58, 0), ("tma_seg", 60, 1), ("protocolo", 76, 0), ("observacao · 256 caracteres", 228, 0)]
x = 24
for nome, w, lido in cols:
    c.append(R(x, 50, w, 120, "acs" if lido else "off", 6))
    cx = x + w / 2
    if w > 200: c.append(T(cx, 114, nome, "m", "middle"))
    else: c.append(f'<text x="{cx}" y="116" class="s" text-anchor="middle" transform="rotate(-90 {cx} 112)">{E(nome)}</text>')
    x += w + 6
c.append(T(24, 196, "SELECT fila, canal, avg(tma_seg) ...", "m")); c.append(T(24, 216, "Só as três colunas em destaque saem do disco. SELECT * leria todas, inclusive a mais larga.", "s"))
salvar("colunar", W, 234, "Armazenamento colunar", "Oito colunas gravadas separadas; a consulta lê só fila, canal e tma_seg.", c)

# 5 — data skipping
c = [T(24, 30, "Filtro: data_ref em outubro de 2026", "h")]
def arquivos(y, faixas, lidos, titulo, cls_lido):
    out = [T(24, y - 8, titulo, "s")]
    for i, f in enumerate(faixas):
        x = 24 + i * 120
        lido = i in lidos
        out.append(R(x, y, 110, 62, cls_lido if lido else "off", 6))
        out.append(T(x + 55, y + 20, f"arquivo {i + 1}", "s", "middle")); out.append(T(x + 55, y + 37, f[0], "m", "middle")); out.append(T(x + 55, y + 53, f[1], "m", "middle"))
        out.append(T(x + 55, y + 80, "lido" if lido else "pulado", ("tgood" if cls_lido == "goods" else "tbad") if lido else "s", "middle"))
    return "".join(out)
c.append(arquivos(66, [("jan/25", "abr/25"), ("mai/25", "ago/25"), ("set/25", "dez/25"), ("jan/26", "abr/26"), ("mai/26", "ago/26"), ("set/26", "nov/26")], {5}, "Tabela com CLUSTER BY (data_ref): cada arquivo cobre um intervalo curto (mínimo e máximo abaixo)", "goods"))
c.append(arquivos(196, [("jan/25", "nov/26")] * 6, set(range(6)), "Tabela sem organização: todo arquivo tem datas de todo o período", "bads"))
c.append(T(24, 304, "O motor compara o intervalo pedido com o mínimo e o máximo de cada arquivo. Só funciona com filtro direto na coluna.", "s"))
salvar("data_skipping", W, 322, "Salto de arquivos pelo mínimo e máximo", "Com clustering por data, só um de seis arquivos é lido; sem organização, todos são lidos.", c)

# 6 — fan-out
c = [T(24, 30, "Cliente 42: 3 chamadas e 2 faturas", "h")]
c.append(T(24, 56, "Join direto dos dois fatos", "tbad")); c.append(T(408, 56, "Cada fato agregado antes", "tgood"))
for i in range(3): c.append(B(24, 70 + i * 44, 96, 34, [(f"chamada {i + 1}", "")], "card", rx=6))
for j, v in enumerate(["fatura A · R$ 100", "fatura B · R$ 50"]): c.append(B(226, 92 + j * 44, 140, 34, [(v, "")], "card", rx=6))
for i in range(3):
    for j in range(2): c.append(L(122, 87 + i * 44, 224, 109 + j * 44, "badl", 1.1, arrow=False))
c.append(B(24, 212, 342, 52, [("6 linhas no resultado", "tbad"), ("count = 6 chamadas · sum = R$ 450", "s")], "bads"))
c.append(B(408, 92, 150, 56, ["chamadas", ("1 linha: 3 chamadas", "s")], "card")); c.append(B(586, 92, 150, 56, ["faturas", ("1 linha: R$ 150", "s")], "card"))
c.append(L(560, 120, 584, 120, "goodl", 1.5, arrow=False))
c.append(B(408, 212, 328, 52, [("1 linha no resultado", "tgood"), ("3 chamadas · R$ 150", "s")], "goods"))
c.append(L(572, 150, 572, 208, "goodl")); c.append(L(195, 190, 195, 208, "badl"))
salvar("fanout", W, 284, "Join que multiplica linhas", "Três chamadas e duas faturas viram seis linhas no join direto; agregando antes, uma linha correta.", c)

# 7 — skew
c = [T(24, 30, "Depois do shuffle: tamanho de cada tarefa do join por id_cliente", "h")]
alt = [150, 22, 26, 20, 24, 21, 23]
for i, a in enumerate(alt):
    x = 60 + i * 92
    c.append(R(x, 210 - a, 56, a, "bads" if i == 0 else "acs", 4)); c.append(T(x + 28, 228, f"tarefa {i + 1}", "s", "middle"))
c.append(L(40, 210, 720, 210, "ln", 1, arrow=False))
c.append(T(128, 78, "chave -1: cliente não identificado", "tbad")); c.append(T(128, 96, "15% das linhas numa tarefa só,", "s")); c.append(T(128, 112, "e nenhuma delas casa no join", "s"))
c.append(T(380, 150, "as demais tarefas terminam cedo", "s")); c.append(T(380, 166, "e a query espera a maior", "s"))
salvar("skew", W, 246, "Chave desbalanceada no shuffle", "Uma tarefa concentra a chave -1 e fica várias vezes maior que as outras.", c)

# 8 — driver
c = [T(24, 30, "toPandas() na tabela", "tbad"), T(408, 30, "Agregar nos executores, trazer o resultado", "tgood")]
def painel(x0, ruim):
    out = []
    for i in range(3):
        y = 50 + i * 62
        out.append(B(x0, y, 120, 48, [f"executor {i + 1}", ("milhões de linhas", "s")], "card"))
        out.append(L(x0 + 122, y + 24, x0 + 206, 136, "badl" if ruim else "goodl", 6 if ruim else 1.3, arrow=not ruim))
    out.append(B(x0 + 210, 96, 130, 80, ["driver", ("memória estoura" if ruim else "recebe 5 linhas", "tbad" if ruim else "tgood"), ("trava os notebooks" if ruim else "", "s")], "bads" if ruim else "goods"))
    return "".join(out)
c.append(painel(24, True)); c.append(painel(408, False))
c.append(T(24, 258, "O driver é um nó só, compartilhado por todos os notebooks do cluster.", "s"))
salvar("driver", W, 276, "Driver e executores", "Trazer a tabela ao driver estoura a memória; agregar antes envia poucas linhas.", c)

# 9 — avaliação preguiçosa
c = [T(24, 30, "Cada ação executa a receita inteira", "h")]
c.append(T(24, 56, "Três ações sobre o mesmo DataFrame", "tbad"))
for i, a in enumerate(["count()", "display()", "write"]):
    y = 66 + i * 30
    c.append(T(24, y + 16, a, "m")); c.append(R(110, y, 420, 22, "bads", 4)); c.append(T(320, y + 15.5, "lê · junta · agrega", "s", "middle"))
c.append(T(24, 178, "Materializar uma vez e reutilizar", "tgood"))
c.append(T(24, 204, "saveAsTable", "m")); c.append(R(110, 188, 420, 22, "goods", 4)); c.append(T(320, 203.5, "lê · junta · agrega", "s", "middle"))
for i, a in enumerate(["count()", "display()", "export"]):
    c.append(R(540 + i * 66, 188, 60, 22, "acs", 4)); c.append(T(570 + i * 66, 203.5, a, "s", "middle"))
c.append(L(110, 232, 736, 232, "ln", 1)); c.append(T(736, 248, "tempo de cluster", "s", "end"))
salvar("lazy", W, 262, "Avaliação preguiçosa", "Três ações repetem o trabalho três vezes; materializar faz o trabalho uma vez.", c)

# 10 — incremental
c = [T(24, 30, "O que a carga de hoje processa", "h")]
def dias(y, cls_velho, n_novo, rot, cls_rot):
    out = [T(24, y - 8, rot, cls_rot)]
    for i in range(28):
        novo = i >= 28 - n_novo
        out.append(R(24 + i * 25.5, y, 21, 34, ("acs" if novo else cls_velho), 3))
    return "".join(out)
c.append(dias(66, "bads", 0, "Recarga completa: relê e regrava todo o histórico, todo dia", "tbad"))
c.append(dias(150, "off", 2, "Incremental: só o que chegou depois da marca d'água", "tgood"))
c.append(L(684, 140, 684, 194, "acl", 2, True, False)); c.append(T(678, 212, "marca d'água: max(carregado_em) já processado", "s", "end"))
c.append(T(24, 118, "cada bloco = um dia de dados", "s"))
salvar("incremental", W, 228, "Recarga completa e carga incremental", "A recarga completa reprocessa todos os dias; a incremental só os dias depois da marca d'água.", c)

# 11 — arquivos pequenos
c = [T(24, 30, "Arquivos pequenos e OPTIMIZE", "h")]
for i in range(60): c.append(R(24 + (i % 15) * 19, 50 + (i // 15) * 19, 14, 14, "bads", 2))
c.append(T(24, 146, "cargas frequentes: centenas de arquivos minúsculos", "s")); c.append(T(24, 162, "cada consulta gasta tempo abrindo arquivo", "s"))
c.append(L(330, 84, 440, 84, "acl", 2)); c.append(T(385, 72, "OPTIMIZE", "m", "middle"))
for i in range(3): c.append(R(462 + i * 92, 50, 82, 68, "goods", 6))
c.append(T(462, 146, "poucos arquivos grandes,", "s")); c.append(T(462, 162, "já agrupados pelo clustering", "s"))
salvar("arquivos_pequenos", W, 180, "Arquivos pequenos e OPTIMIZE", "Muitos arquivos pequenos são compactados em poucos arquivos grandes.", c)

# 12 — fluxo de API
c = [T(24, 28, "Extração de API que não perde trabalho", "h")]
et = [("API", "limite de requisições", "card"), ("Cliente", "timeout, retentativa, ritmo", "acs"), ("Tabela bruta", "JSON por lote de páginas", "acs"), ("Tabela limpa", "uma linha por registro", "goods")]
for i, (a, b, cl) in enumerate(et):
    x = 24 + i * 184
    c.append(B(x, 104, 160, 60, [a, (b, "s")], cl))
    if i < 3: c.append(L(x + 162, 134, x + 182, 134))
c.append(P("M472,166 C472,214 288,214 288,168", "acl")); c.append(T(380, 228, "retomada: continua da última página gravada", "tac", "middle"))
c.append(P("M656,102 C656,70 104,70 104,100", "goodl")); c.append(T(380, 58, "incremental: pede só o que mudou desde a última data da tabela limpa", "tgood", "middle"))
c.append(T(24, 258, "A interpretação do JSON acontece depois, com Spark, sobre a tabela bruta. Mudou a regra? Reprocessa sem chamar a API.", "s"))
salvar("api_fluxo", W, 276, "Fluxo de extração de API", "API, cliente com retentativa, tabela bruta por lote e tabela limpa, com setas de retomada e de extração incremental.", c)

# 13 — threads x limite
c = [T(24, 30, "40 páginas, limite de 20 requisições por segundo", "h"), T(24, 48, "medido no notebook 06 com a API simulada; varia um pouco a cada execução", "s")]
dados = [("1 thread", 5.1, 0), ("2 threads", 2.8, 0), ("8 threads", 2.4, 22)]
for i, (n, t, r) in enumerate(dados):
    y = 70 + i * 46
    c.append(T(24, y + 20, n, "")); c.append(R(110, y, t * 90, 30, "acs", 4)); c.append(T(118 + t * 90, y + 20, f"{str(t).replace('.', ',')} s", "h"))
    c.append(T(736, y + 20, f"{r} recusadas" if r else "nenhuma recusada", "tbad" if r else "s", "end"))
c.append(L(110 + 2.0 * 90, 62, 110 + 2.0 * 90, 206, "goodl", 1.5, True, False)); c.append(T(110 + 2.0 * 90, 224, "mínimo teórico: 40 ÷ 20 = 2,0 s", "tgood", "middle"))
salvar("api_threads", W, 240, "Threads e limite da API", "Tempo de extração com 1, 2 e 8 threads: 5,1, 2,8 e 2,4 segundos, com 22 recusas no último caso.", c)

# 14 — estrela
c = [T(24, 30, "Dois fatos, dimensões compartilhadas", "h")]
c.append(B(290, 50, 180, 56, ["gold_dim_calendario", ("uma linha por dia", "s")], "acs"))
c.append(B(60, 170, 250, 64, ["gold_atendimento_diario", ("data_ref · fila · canal · status", "s"), ("somas e contagens", "s")], "card"))
c.append(B(450, 170, 250, 64, ["gold_custo_mensal", ("competencia · área · categoria", "s"), ("orçado e realizado", "s")], "card"))
c.append(L(210, 168, 330, 110, "acl")); c.append(L(550, 168, 430, 110, "acl"))
c.append(L(314, 202, 446, 202, "badl", 1.5, True, False)); c.append(X(380, 202)); c.append(T(380, 258, "não junte fato com fato", "tbad", "middle"))
c.append(T(24, 284, "O relatório cruza custo e volume pelo calendário. Cada fato continua no seu grão.", "s"))
salvar("estrela", W, 302, "Modelo estrela com dois fatos", "Dois fatos ligados à dimensão de calendário, sem relacionamento direto entre eles.", c)

# 15 — folding
c = [T(24, 30, "O filtro de data do refresh incremental", "h")]
def pista(y, ok):
    cl = "goods" if ok else "bads"; ln = "goodl" if ok else "badl"
    out = [T(24, y - 8, "Dobrou: o filtro vira WHERE no Databricks" if ok else "Não dobrou: o filtro roda no Power BI", "tgood" if ok else "tbad")]
    out.append(B(24, y, 130, 54, ["Power BI", ("partição: 7 dias", "s")], "card"))
    out.append(L(156, y + 17, 388, y + 17, ln)); out.append(T(272, y + 11, "... WHERE data_ref >= ..." if ok else "SELECT ... (sem WHERE)", "m", "middle"))
    out.append(B(392, y, 150, 54, ["SQL warehouse", ("lê 7 dias" if ok else "lê a tabela inteira", "s")], cl))
    out.append(L(388, y + 40, 156, y + 40, ln, 1.5 if ok else 7, arrow=ok)); out.append(T(272, y + (58 if ok else 62), "volta só a partição" if ok else "volta tudo; o Power BI filtra depois", "s", "middle"))
    return "".join(out)
c.append(pista(64, True)); c.append(pista(170, False))
c.append(T(566, 84, "Como conferir", "h")); c.append(T(566, 104, "Rode o refresh e leia o SQL", "s")); c.append(T(566, 120, "recebido em Query History.", "s")); c.append(T(566, 144, "Tem o WHERE com as datas?", "s")); c.append(T(566, 160, "Dobrou.", "tgood"))
salvar("folding", W, 250, "Query folding no refresh incremental", "Quando o filtro dobra, o warehouse lê só a partição; quando não dobra, lê a tabela inteira.", c)

# 16 — modos
c = [T(24, 30, "Quando o warehouse trabalha, ao longo de um dia", "h")]
def eixo(y):
    out = [L(110, y, 736, y, "ln", 1, arrow=False)]
    for hh in range(0, 25, 4):
        x = 110 + hh * 26.08; out.append(L(x, y, x, y + 5, "ln", 1, arrow=False)); out.append(T(x, y + 18, f"{hh:02d}h", "s", "middle"))
    return "".join(out)
c.append(T(24, 84, "Import", "h")); c.append(T(24, 100, "só no refresh", "s")); c.append(R(110 + 6 * 26.08, 54, 22, 52, "acs", 3)); c.append(eixo(106))
c.append(T(24, 176, "DirectQuery", "h")); c.append(T(24, 192, "a cada clique", "s"))
import random; random.seed(4)
for i in range(40):
    hh = 8 + i * 0.25; a = 10 + random.random() * 34
    c.append(R(110 + hh * 26.08, 198 - a, 4.6, a, "bads", 1))
c.append(eixo(198))
c.append(T(110 + 7.2 * 26.08, 70, "um pico curto, em horário que você escolhe", "s")); c.append(T(110 + 18.6 * 26.08, 170, "carga espalhada pelo expediente,", "s", "start") if False else T(736, 148, "espalhada pelo expediente, × usuários", "s", "end"))
salvar("modos", W, 236, "Import e DirectQuery ao longo do dia", "Import concentra a carga no refresh; DirectQuery espalha consultas pelo expediente.", c)

# 17 — custo no tempo
c = [T(24, 30, "Um cluster all-purpose num dia de trabalho", "h")]
def linha(y, blocos, rot):
    out = [T(24, y + 20, rot, "s")]
    for ini, fim, cl in blocos: out.append(R(190 + (ini - 8) * 44, y, (fim - ini) * 44 - 2, 30, cl, 3))
    return "".join(out)
c.append(linha(56, [(8, 9.5, "acs"), (9.5, 11, "bads"), (11, 12, "acs"), (12, 14.5, "bads"), (14.5, 15.5, "acs"), (15.5, 20, "bads")], "sem auto-encerramento"))
c.append(linha(110, [(8, 9.5, "acs"), (9.5, 10, "bads"), (11, 12, "acs"), (12, 12.5, "bads"), (14.5, 15.5, "acs"), (15.5, 16, "bads")], "encerra após 30 min ocioso"))
for hh in range(8, 21, 2): c.append(T(190 + (hh - 8) * 44, 162, f"{hh:02d}h", "s", "middle"))
c.append(R(190, 180, 14, 14, "acs", 3) + T(210, 192, "rodando query", "s") + R(320, 180, 14, 14, "bads", 3) + T(340, 192, "ligado e ocioso: cobrado do mesmo jeito", "s"))
salvar("custo_tempo", W, 212, "Tempo ligado e tempo ocioso", "Sem auto-encerramento o cluster fica ocioso e cobrando por horas; com ele, o tempo ocioso cai.", c)

# 18 — camadas
c = [T(24, 30, "Camadas, quem escreve e quem lê", "h")]
cam = [("Bruta (bronze)", "como chegou da origem", "time de dados escreve", "off"), ("Limpa (silver)", "tipada, sem duplicatas", "time de dados escreve", "card"), ("Pronta (gold)", "no grão do indicador", "a área escreve", "goods")]
for i, (a, b, d, cl) in enumerate(cam):
    x = 24 + i * 200
    c.append(B(x, 56, 170, 78, [a, (b, "s"), (d, "s")], cl))
    if i < 2: c.append(L(x + 172, 95, x + 198, 95))
c.append(B(624, 56, 112, 78, ["Consumo", ("analistas", "s"), ("Power BI", "s")], "acs")); c.append(L(596, 95, 620, 95, "goodl"))
c.append(P("M680,136 C680,200 110,200 110,138", "badl", 1.5, True)); c.append(X(395, 184)); c.append(T(395, 216, "consulta direta à tabela bruta: é o que a camada gold existe para evitar", "tbad", "middle"))
salvar("camadas", W, 236, "Camadas bronze, silver e gold", "Bronze e silver escritas pelo time de dados, gold pelo dono de dados da área; o consumo lê só a gold.", c)

# 19 — agenda
c = [T(24, 30, "A ordem das rotinas na madrugada", "h")]
ev = [("05h00", "carga da camada limpa", "time de dados"), ("06h30", "job da gold da área", "idempotente, com conferência"), ("07h30", "refresh do Power BI", "incremental, escalonado"), ("08h00", "pessoas abrem o relatório", "nenhuma query pesada")]
c.append(L(60, 84, 720, 84, "ln", 1.5))
for i, (hh, a, b) in enumerate(ev):
    x = 90 + i * 190
    c.append(f'<circle cx="{x}" cy="84" r="8" class="ac"/>'); c.append(T(x, 66, hh, "m", "middle")); c.append(T(x, 112, a, "h", "middle")); c.append(T(x, 130, b, "s", "middle"))
salvar("agenda", W, 150, "Ordem das rotinas", "Carga limpa às 5h, job da gold às 6h30, refresh do Power BI às 7h30, uso a partir das 8h.", c)
print(len(os.listdir(OUT)), "SVGs")
