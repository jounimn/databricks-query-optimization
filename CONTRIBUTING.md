# Como manter e contribuir

## Fluxo de mudanças

A branch `main` é protegida pelo ruleset `secure-main`: não aceita force-push, exige pull request e exige commits com assinatura verificada.

1. Crie uma branch e faça a mudança. Commits feitos pelo site do GitHub já saem assinados; commits locais precisam de assinatura configurada (GPG ou SSH).
2. Abra o pull request.
3. Faça o merge com **Squash and merge**. O commit resultante é criado e assinado pelo GitHub, em nome de quem abriu o pull request.
4. O GitHub Pages republica a trilha sozinho depois do merge.

O histórico da `main` não pode ser reescrito com a proteção ligada. Por isso o commit inicial mantém o autor original.

## Onde mexer

O mapa dos arquivos, os vínculos entre trilha, guia e notebooks e as regras de conteúdo estão em [handover.md](handover.md).

## Autoria

Conteúdo e manutenção: [nilsn_jr](https://github.com/jounimn).
