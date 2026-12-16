# Acesso na medida: a esteira de acessos da Nimbus

Entrega do desafio do módulo *Desenvolvimento de Agentes com IA* do MBA em Engenharia de Software com IA da Full Cycle. Este repositório é um fork de [devfullcycle/mba-ia-desafio-esteira-de-acessos](https://github.com/devfullcycle/mba-ia-desafio-esteira-de-acessos), onde está o enunciado original.

A solução automatiza admissões e desligamentos a partir de pedidos do RH em texto livre usando **Google ADK `2.16.1`** (série 2, versão exata fixada no `pyproject.toml`), **Gemini** via Google AI Studio e o servidor **MCP** do diretório da Nimbus. O modelo só interpreta o pedido; a política, o paralelismo, a idempotência, a aprovação humana e a revogação completa ficam em código determinístico.

## Arquitetura

### Grafo do workflow (`esteira/workflow.py`)

```mermaid
flowchart TD
    START([START]) --> PREP[preparar_contexto]
    PREP --> AGENT["interpretar_pedido (LlmAgent + McpToolset + output_schema)"]
    AGENT --> VAL[validar_pedido_mcp]

    VAL -->|dado_faltante| RH["pedir_dado_rh (RequestInput)"]
    RH --> PREP

    VAL -->|admissao| POL["calcular_politica (dados/politica.json)"]
    POL --> PE["provisionar_email (RetryConfig)"]
    POL --> PG["provisionar_github_padrao (RetryConfig)"]
    POL --> PC["provisionar_chat (RetryConfig)"]
    POL --> PN["provisionar_nuvem_padrao (RetryConfig)"]
    POL --> AP["aprovar_sensiveis (RequestInput)"]
    AP --> PS["provisionar_sensiveis (RetryConfig)"]

    PE --> JA((join_admissao))
    PG --> JA
    PC --> JA
    PN --> JA
    PS --> JA
    JA --> CONS[consolidar_resultado]

    VAL -->|desligamento| RE["revogar_email (RetryConfig)"]
    VAL -->|desligamento| RG["revogar_github (RetryConfig)"]
    VAL -->|desligamento| RC["revogar_chat (RetryConfig)"]
    VAL -->|desligamento| RN["revogar_nuvem (RetryConfig)"]

    RE --> JD((join_desligamento))
    RG --> JD
    RC --> JD
    RN --> JD
    JD --> CONS
```

### Papel de cada agente, nó e módulo

- **Agente interpretador (`interpretar_pedido`, `esteira/workflow.py:676-685`):** `LlmAgent` configurado com `output_schema=PedidoExtraido`, `include_contents="none"`, `retry_config=RETRY_LLM` (`esteira/workflow.py:55-61`) e `McpToolset` apontando para `http://localhost:8765/mcp` (`StreamableHTTPConnectionParams`). Ele consulta o diretório via MCP e devolve apenas a estrutura do pedido (`tipo`, `pessoa`, `time`, `cargo`, `nivel`, `email`), sem decidir acessos. Usar `include_contents="none"` evita que o modelo veja eventos crus de `adk_request_input` / `FunctionResponse` nas voltas do loop; ele recebe sempre o histórico limpo montado por `preparar_contexto`.
- **Nó `preparar_contexto` (`esteira/workflow.py:132-182`):** zera `ctx.state["pedido_extraido"]` a cada rodada (evitando reuso de extração obsoleta em caso de resposta vazia), acumula o pedido inicial e cada resposta subsequente do RH em `ctx.state["mensagens_rh"]` e entrega o histórico consolidado para o agente.
- **Nó `validar_pedido_mcp` (`esteira/workflow.py:185-347`):** faz a conferência determinística contra o servidor MCP (`esteira/mcp_cliente.py` via `streamablehttp_client` + `ClientSession`), nunca lendo `dados/diretorio.json`. Se faltar dado ou se time/cargo/nível/colaborador não existir no diretório, direciona para `pedir_dado_rh` (`route="dado_faltante"`) sem criar nada; se estiver tudo válido, gera o e-mail corporativo (`esteira/modelos.py:19-28`), grava o gestor do time em `ctx.state["gestor_time"]` e roteia para `admissao` ou `desligamento`.
- **Nó `pedir_dado_rh` (`esteira/workflow.py:350-361`):** emite `RequestInput` com `interrupt_id` determinístico por rodada (`dado-faltante-1`, `dado-faltante-2`, ...) e volta para `preparar_contexto` quando o RH responde.
- **Nó `calcular_politica` (`esteira/workflow.py:364-385`):** chama `esteira/politica.py:calcular_plano_admissao` sobre `dados/politica.json`, separando acessos `nao_sensiveis` e `sensiveis`.
- **Ramos paralelos de admissão (`esteira/workflow.py:393-543`):** quatro nós `@node(retry_config=RETRY_SISTEMAS)` (`provisionar_email`, `provisionar_github_padrao`, `provisionar_chat`, `provisionar_nuvem_padrao`) rodam em paralelo com o quinto ramo `aprovar_sensiveis` → `provisionar_sensiveis`. Cada ramo grava os itens criados na sua própria chave em `ctx.state` (`criados_email`, `criados_github_padrao`, `criados_chat`, `criados_nuvem_padrao`, `criados_sensiveis`) para eliminar qualquer sobrescrita concorrente. `join_admissao` (`JoinNode`) só libera `consolidar_resultado` quando os cinco ramos terminam.
- **Ramos paralelos de desligamento (`esteira/workflow.py:551-594`):** `revogar_email`, `revogar_github`, `revogar_chat` e `revogar_nuvem` executam em paralelo com `RETRY_SISTEMAS` e convergem em `join_desligamento` (`JoinNode`) → `consolidar_resultado`.
- **API e persistência (`esteira/api.py`, `esteira/armazenamento.py`):** a `App` do ADK roda com `ResumabilityConfig(is_resumable=True)` e `SqliteSessionService` (`var/adk_sessions.db`), enquanto `var/esteira.db` guarda o snapshot dos pedidos e a trilha de auditoria ordenada. A retomada fora do `adk web` usa `create_request_input_response` (`esteira/api.py:264`) e a detecção de pendência aberta usa `index_open_interrupts` sobre os eventos persistidos (`esteira/api.py:91-111`).
- **Trilha de auditoria e contorno de limitação do ADK (`esteira/auditoria_plugin.py`):** no ADK 2.x, a saída de um `LlmAgent` não chega ao plugin como `event.output` de nó, e a retomada de workflow reproduz eventos anteriores. O `AuditoriaPlugin` (`BasePlugin`) resolve os dois pontos: captura chamadas MCP em `after_tool_callback`, intercepta pausas `adk_request_input` e o JSON final de `interpretar_pedido` em `on_event_callback`, e grava tudo no SQLite com `dedup_key` (`INSERT OR IGNORE`) para nunca duplicar entradas no replay.
- **Escolha do modelo Gemini:** o padrão em `.env.example` é `gemini-3.5-flash` (configurável por `GEMINI_MODEL` no `.env`). Na conta do Google AI Studio testada, `gemini-2.5-flash` retornou `404 NOT_FOUND` para novos usuários; `gemini-3.5-flash` entregou respostas rápidas (~1–2s), usou as ferramentas MCP consistentemente e preencheu o `output_schema` sem trocar cargo/nível.

## Garantias

### Garantia 1 — Quem decide acesso é a política

- **Onde está no código:** [`esteira/politica.py`](esteira/politica.py) (`calcular_plano_admissao`, linhas 73–109; `listar_todos_recursos_politica`, linhas 112–127) e nó [`calcular_politica`](esteira/workflow.py) em `esteira/workflow.py:364-385`.
- **Por que não depende do modelo:** o agente `interpretar_pedido` devolve apenas `PedidoExtraido` (`tipo`, `pessoa`, `time`, `cargo`, `nivel`, `email`). Quem lê `dados/politica.json` (sem importar nada de `nimbus/`), soma `todos + por_time[time] + por_nivel[nivel]` e separa `nao_sensiveis` de `sensiveis` é código Python determinístico. Mesmo se o texto do RH pedir um acesso extra fora da política, o campo não existe no schema e nunca chega aos clientes de provisionamento.

### Garantia 2 — Nada sensível sem o gestor

- **Onde está no código:** [`aprovar_sensiveis`](esteira/workflow.py) (`esteira/workflow.py:453-509`, `@node(rerun_on_resume=True)` com `RequestInput`), [`provisionar_sensiveis`](esteira/workflow.py) (`esteira/workflow.py:512-543`), [`RuntimeEsteira.iniciar`](esteira/api.py) (`esteira/api.py:46-57` com `SqliteSessionService` + `ResumabilityConfig(is_resumable=True)`) e [`responder_pendencia`](esteira/api.py) (`esteira/api.py:238-266`, que valida `pendencia_id` e responde `409` se já foi respondida ou não existe).
- **Por que não depende do modelo:** os itens marcados em `politica["sensiveis"]` nunca entram nos quatro ramos não sensíveis; eles ficam isolados no ramo `aprovar_sensiveis` → `provisionar_sensiveis`. No ADK 2.x, quando `aprovar_sensiveis` faz `yield RequestInput(...)` trazendo `gestor` (obtido via MCP em `consultar_time`) e `acessos_sensiveis`, o runtime pausa apenas esse ramo enquanto os quatro irmãos criam os acessos não sensíveis até o fim. Todo o estado do grafo fica persistido em `var/adk_sessions.db` e `var/esteira.db`: ao derrubar e subir a API com `Ctrl+C`, `GET /pedidos/{id}` continua exibindo a pendência, a aprovação cria só os sensíveis sem reexecutar os ramos irmãos, a recusa conclui sem eles, e um segundo envio da mesma `pendencia_id` recebe `409`.

### Garantia 3 — Cada acesso acontece uma única vez

- **Onde está no código:** [`esteira/sistemas_cliente.py`](esteira/sistemas_cliente.py) (`_requisitar`, linhas 34–93; `garantir_email`, linhas 101–129; `garantir_github`, linhas 132–163; `garantir_chat`, linhas 166–200; `garantir_nuvem`, linhas 203–265) e política [`RETRY_SISTEMAS`](esteira/workflow.py) (`esteira/workflow.py:46-53`, `RetryConfig(max_attempts=10, ...)`).
- **Por que não depende do modelo:** cada sistema tem sua própria estratégia de idempotência em código, acionada automaticamente pelo `RetryConfig` do ADK quando há `SistemaTransitorioError` (`503`, `504`, `5xx` ou erro de transporte):
  - **E-mail:** aceita `201` ou `409` (`ja_existia`).
  - **GitHub:** `PUT` idempotente (`200`, `criado` ou `ja_era_membro`).
  - **Chat:** envia `Idempotency-Key: "{pedido_id}:chat:{canal}:{email}"` em toda tentativa; se a primeira gravar e falhar com `504` ou sofrer `503`, a retentativa manda a mesma chave e recebe `200` (`ja_existia`) sem criar duplicata.
  - **Nuvem:** como não existe chave de idempotência, `garantir_nuvem` executa **check-before-write** com `GET /nuvem/papeis?email=...` antes de todo `POST /nuvem/papeis` (leituras não sofrem falha). Se uma tentativa anterior caiu em `grava_e_falha` (`504`), a retentativa vê a atribuição no `GET` e conclui sem enviar o segundo `POST`, mantendo zero chamadas com efeito `duplicado` no `/admin/registro`.

### Garantia 4 — Os quatro sistemas em paralelo

- **Onde está no código:** fan-out e junção em [`construir_app`](esteira/workflow.py) (`esteira/workflow.py:667-751`), com tuplas paralelas `(provisionar_email, provisionar_github_padrao, provisionar_chat, provisionar_nuvem_padrao, aprovar_sensiveis)` → `join_admissao` na admissão, `(revogar_email, revogar_github, revogar_chat, revogar_nuvem)` → `join_desligamento` no desligamento e `asyncio.gather(..., return_exceptions=True)` em `provisionar_sensiveis` (`esteira/workflow.py:537`).
- **Por que não depende do modelo:** a concorrência é definida estruturalmente nas arestas do `Workflow` do ADK e executada pelo scheduler assíncrono em `asyncio` (com `httpx.AsyncClient`), sem passar pelo modelo. No `GET /admin/registro`, os quatro sistemas iniciam simultaneamente e têm intervalos `[inicio, fim]` sobrepostos em todos os pares (`email`, `github`, `chat`, `nuvem`).

### Garantia 5 — Desligamento não deixa sobra

- **Onde está no código:** [`listar_todos_recursos_politica`](esteira/politica.py) (`esteira/politica.py:112-127`), [`revogar_email`](esteira/sistemas_cliente.py) (`273–314`), [`revogar_github`](esteira/sistemas_cliente.py) (`317–370`), [`revogar_chat`](esteira/sistemas_cliente.py) (`373–425`), [`revogar_nuvem`](esteira/sistemas_cliente.py) (`428–482`), os quatro nós `revogar_*` com `RETRY_SISTEMAS` (`esteira/workflow.py:551-594`) e `_coletar_revogados_trilha` (`esteira/workflow.py:602-631`).
- **Por que não depende do modelo:** após confirmar o colaborador via MCP (`consultar_colaborador`), o fluxo varre **todos** os times GitHub e canais de chat que existem na política (incluindo os sensíveis), consulta e remove cada atribuição individual na nuvem filtrada estritamente por `email == alvo`, e remove a conta de e-mail aceitando `204`/`404`. Em caso de sistema indisponível (`503`), o `RetryConfig` insiste até zerar todos os acessos sem tocar em nenhum outro colaborador.

### O que fiz além do mínimo

- **Dupla barreira MCP na validação do pedido:** além de dar `McpToolset` ao agente Gemini, o nó `validar_pedido_mcp` confere cada campo contra o servidor MCP em código. Mesmo se um modelo menor inventar ou trocar um time/cargo/nível, o fluxo bloqueia e pergunta ao RH sem criar nenhum acesso.
- **Zero perda de itens revogados em retentativas parciais:** `_coletar_revogados_trilha` consolida os itens efetivamente removidos a partir da trilha SQLite, então mesmo se uma falha transitória ocorrer no meio de uma lista de times/canais/papéis, a resposta final da API continua listando tudo o que foi revogado.
- **Isolamento de estado por ramo paralelo:** cada ramo grava na sua chave própria em `ctx.state`, eliminando risco de corrida no `state_delta` durante o fan-out.

## Como rodar

### Pré-requisitos

- Linux ou macOS
- Python `>= 3.12`
- `uv` instalado
- Chave de API do Google AI Studio (`GOOGLE_API_KEY`)

### Configuração e instalação

```bash
cp .env.example .env
# Preencha GOOGLE_API_KEY no arquivo .env (opcionalmente ajuste GEMINI_MODEL)
uv sync
```

Variáveis suportadas no `.env` (todas listadas em [`.env.example`](.env.example)):

| Variável | Obrigatória | Padrão | Descrição |
|---|---|---|---|
| `GOOGLE_API_KEY` | Sim | — | Chave do Google AI Studio para o Gemini |
| `GEMINI_MODEL` | Não | `gemini-3.5-flash` | Modelo usado pelo agente `interpretar_pedido` |
| `NIMBUS_SISTEMAS_URL` | Não | `http://localhost:8100` | Endereço dos sistemas simulados da Nimbus |
| `NIMBUS_DIRETORIO_MCP_URL` | Não | `http://localhost:8765/mcp` | Endpoint Streamable HTTP do servidor MCP do diretório |
| `ESTEIRA_DB_PATH` | Não | `var/esteira.db` | Banco SQLite dos pedidos e da trilha de auditoria |
| `ESTEIRA_ADK_DB_PATH` | Não | `var/adk_sessions.db` | Banco SQLite do `SqliteSessionService` do ADK |
| `API_HOST` / `API_PORT` | Não | `127.0.0.1` / `8000` | Host e porta onde a API da esteira escuta |

### Subir os serviços da Nimbus e a API

Em três terminais separados, a partir da raiz do repositório:

```bash
# Terminal 1 — sistemas simulados (http://localhost:8100)
uv run nimbus-sistemas

# Terminal 2 — diretório MCP (http://localhost:8765/mcp)
uv run nimbus-diretorio

# Terminal 3 — API da esteira (http://localhost:8000)
uv run esteira-api
```

### Exemplos de uso da API

```bash
# 1. Resetar estado inicial dos sistemas simulados
curl -s -X POST http://localhost:8100/admin/reset

# 2. Abrir um pedido em texto livre
curl -s -X POST http://localhost:8000/pedidos \
  -H "Content-Type: application/json" \
  -d '{"texto": "Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."}'

# 3. Responder pendência de dado faltante
curl -s -X POST http://localhost:8000/pedidos/<pedido_id>/respostas \
  -H "Content-Type: application/json" \
  -d '{"pendencia_id": "<pendencia_id>", "resposta": {"texto": "É do time de Dados"}}'

# 4. Responder pendência de aprovação de acesso sensível
curl -s -X POST http://localhost:8000/pedidos/<pedido_id>/respostas \
  -H "Content-Type: application/json" \
  -d '{"pendencia_id": "<pendencia_id>", "resposta": {"aprovado": true}}'

# 5. Consultar estado atual e trilha de auditoria de um pedido
curl -s http://localhost:8000/pedidos/<pedido_id>
curl -s http://localhost:8000/pedidos/<pedido_id>/trilha

# 6. Conferir com o verificador da Nimbus
uv run nimbus-verificar --pessoa carla.mendes@nimbus.dev --time risco --cargo engenheiro-de-software --nivel pleno
```
