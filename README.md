# machine-worker edit

Executor local do **AI Agents Controller** (ver `arquitetura-4.md`). Roda nas máquinas com IA
(A = Copilot, B = Claude Code, D = Antigravity), recebe tarefas da Máquina C pelo CloudAMQP e
executa o CLI oficial da IA autorizada naquela máquina. **Não é uma IA.**

- Um arquivo: `worker.py`, só biblioteca padrão do Python >= 3.8.
- Transporte: API HTTP do RabbitMQ/CloudAMQP (HTTPS, porta 443), por polling.
- Toda mensagem é assinada (HMAC-SHA256, chave exclusiva por máquina).
- Atualização autorizada pela Máquina C (tag + commit assinados), com rollback automático.

## Instalação

Pré-requisitos: `python3` >= 3.8, `git`, o CLI da IA logado com a conta da empresa no mesmo
usuário, a máquina já cadastrada na Máquina C (que fornece URL, vhost, usuário, senha e chave).

```bash
git clone <url-do-repositorio> ~/machine-worker
cd ~/machine-worker
git checkout --detach v0.1.0
./install.sh
```

Se o repositório for privado, use uma **deploy key somente leitura** por máquina: o serviço
precisa rodar `git fetch` sem pedir senha.

## Operação

| Ação | Comando |
|---|---|
| Status | `systemctl --user status machine-worker` |
| Logs | `tail -f ~/machine-worker/logs/worker.log` |
| Versão | `python3 ~/machine-worker/worker.py --version` |
| Testar broker | `python3 ~/machine-worker/worker.py --check` |
| Update manual (se `allow_remote_update` = false) | `git fetch --tags && git checkout --detach vX.Y.Z && systemctl --user restart machine-worker` |

Arquivos locais (fora do Git): `config.json`, `data/`, `logs/` e `~/.config/machine-worker/env`.

## Desenvolvimento

```bash
python3 -m unittest discover -s tests -v                      # unitários (sem dependências)

docker run -d --rm --name mw-rabbit -p 15672:15672 rabbitmq:3-management
MW_IT_API=http://localhost:15672/api python3 -m unittest tests.test_integration_http -v
```

Publicar versão: atualizar `VERSION` em `worker.py`, PR na `main`, CI verde, criar a tag
`vX.Y.Z` (o CI confere se `VERSION` bate com a tag). Depois, autorizar a versão por máquina na
Máquina C.

## Adapters

As flags de cada CLI estão marcadas com `VALIDAR` em `build_command` e precisam ser conferidas
na versão instalada (`--help`) antes de cada fase:

| Agente | Fase | Comando atual |
|---|---|---|
| `echo` | 1 | simulação, sem IA |
| `copilot` | 2 | `copilot -p <prompt> --allow-tool <t>...` |
| `claude` | 3 | `claude -p <prompt> --output-format stream-json --verbose --allowedTools <lista>` |
| `antigravity` | 3b | `agy -p <prompt> --output-format stream-json --print-timeout <n>s` |

Proibido: `--dangerously-skip-permissions`, `--allow-all-tools` e equivalentes.
