# handover · databricks-query-optimization

- **Para que serve:** treinamento de otimização de queries (Databricks, Spark, Power BI) para áreas consumidoras de dados. Três peças com a mesma numeração de módulos: trilha HTML, guia em PDF e notebooks.
- **Onde está publicado:** trilha em https://jounimn.github.io/databricks-query-optimization/ (GitHub Pages, branch `main`, raiz). O arquivo `.nojekyll` existe para o Pages servir os arquivos como estão.
- **Dados:** todos sintéticos, gerados por `notebooks/00_setup_dados.py`. Nada de empresa real.

## Mapa dos arquivos

| Arquivo | Conteúdo | Como alterar |
|---|---|---|
| `index.html` | Trilha inteira num arquivo: estilos, conteúdo e lógica | O conteúdo fica em quatro objetos JavaScript: `MODULOS` (lições e quiz), `EXTRAS` (conceitos, passo a passo, exercícios), `TRILHAS` (roteiros por perfil) e `GLOSSARIO`. Edite o objeto; a tela se monta sozinha. |
| `img/*.svg` | Diagramas, com tema claro e escuro embutidos | Edite `ferramentas/gerar_svg.py` e rode `python3 ferramentas/gerar_svg.py`. Não edite os SVG à mão. |
| `guia/guia-otimizacao-queries.pdf` | Guia escrito | Exportado de um documento do Claude Docs. Para mudar, edite o documento e exporte de novo. |
| `notebooks/*.py` | Notebooks no formato-fonte do Databricks | Cada célula é separada por `# COMMAND ----------`; markdown e SQL usam `# MAGIC`. |

## Vínculos entre as peças

- `index.html` aponta para o PDF por caminho relativo (`guia/...`) e para os notebooks pela URL do GitHub. As constantes `REPO` e `SITE` ficam no início do bloco `EXTRAS`.
- Cada notebook tem, na primeira célula, os links para o seu módulo na trilha, para o PDF e para o repositório.
- O PDF aponta para a trilha e para a pasta `notebooks/`.
- Se o repositório mudar de nome ou de dono, troque a URL em: `index.html` (`REPO`, `SITE`), primeira célula de cada notebook, `README.md`, `notebooks/LEIA-ME.md` e o documento de origem do PDF.

## Regras de conteúdo

- A numeração dos módulos (0 a 9) é a mesma nas três peças. Módulo novo entra nas três.
- Todo número citado (tempos, contagens) veio de uma execução real e diz de qual. Não arredonde para cima nem generalize.
- Recurso do Databricks com requisito de versão ou de Unity Catalog leva o requisito ao lado.
- Antes de afirmar algo sobre produto (preço, padrão, disponibilidade), confira na documentação: isso muda.

## Pendências conhecidas

- Os comandos exclusivos do Databricks nos notebooks 05, 07 e 09 não foram executados na plataforma. A primeira execução real deve ser acompanhada.
- O notebook 08 foi validado só contra tabelas de teste.
- O repositório não tem licença definida.

## Como conferir depois de alterar

1. Abra `index.html` localmente e percorra `#inicio`, `#trilha`, um módulo, `#cola` e `#glossario`.
2. Confira que as imagens carregam e que os links de notebook e PDF abrem.
3. Se mexeu em notebook, rode-o no Databricks do início ao fim.
