#!/usr/bin/env bash
# Mantém o worker rodando. Faz rollback se uma versão nova cair antes de ser confirmada.
# MW_RUN_ONCE=1 executa uma única volta (usado nos testes).
cd "$(dirname "$0")" || exit 1
mkdir -p data logs
while true; do
  python3 worker.py >> logs/worker.log 2>&1
  code=$?
  if [ "$code" -ne 42 ] && [ -f data/prev-commit ]; then
    prev="$(cat data/prev-commit)"
    echo "$(date -Is) versão nova falhou (exit $code): rollback para $prev" >> logs/worker.log
    GIT_TERMINAL_PROMPT=0 git checkout --quiet --detach "$prev" && rm -f data/prev-commit
  fi
  [ -n "${MW_RUN_ONCE:-}" ] && exit "$code"
  sleep 5
done
