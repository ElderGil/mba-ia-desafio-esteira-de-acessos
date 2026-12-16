# Acesso na medida: a esteira de acessos da Nimbus

Desafio do módulo *Desenvolvimento de Agentes com IA* do MBA em Engenharia de Software com IA da Full Cycle. Este repositório é um fork de [devfullcycle/mba-ia-desafio-esteira-de-acessos](https://github.com/devfullcycle/mba-ia-desafio-esteira-de-acessos), onde está o enunciado original.

Recebi só o mundo externo da Nimbus (os quatro sistemas simulados, o diretório MCP, a política em JSON e o verificador) e montei a esteira do zero em `esteira/` com **Google ADK `2.16.1`** (versão exata fixada no `pyproject.toml`), **Gemini** via Google AI Studio e FastAPI em `http://localhost:8000`. A regra de ouro que guiou o desenho foi a do próprio desafio: o modelo lê o texto livre do RH, a política em código decide os acessos e os clientes HTTP garantem que cada operação aconteça uma única vez.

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

### Como cada peça entra no fluxo

- **Agente `interpretar_pedido` (`esteira/workflow.py:676-685`):** `LlmAgent` com `output_schema=PedidoExtraido`, `include_contents="none"`, `retry_config=RETRY_LLM` (`esteira/workflow.py:55-61`) e `McpToolset` conectado ao diretório em `http://localhost:8765/mcp` (`StreamableHTTPConnectionParams`). Ele consulta o diretório pelo MCP e devolve só o pedido estruturado (`tipo`, `pessoa`, `time`, `cargo`, `nivel`, `email`), sem nunca escolher acessos. O `include_contents="none"` evita que o modelo veja eventos internos de `adk_request_input` / `FunctionResponse` nas voltas do loop — ele recebe sempre o histórico limpo montado por `preparar_contexto`.
- **Nó `preparar_contexto` (`esteira/workflow.py:132-182`):** zera `ctx.state["pedido_extraido"]` antes de cada rodada, acumula o pedido inicial e cada resposta do RH em `ctx.state["mensagens_rh"]` e entrega esse histórico consolidado ao agente.
- **Nó `validar_pedido_mcp` (`esteira/workflow.py:185-347`):** confere o que o modelo extraiu direto contra o servidor MCP via `esteira/mcp_cliente.py` (`streamablehttp_client` + `ClientSession`), sem nunca tocar em `dados/diretorio.json`. Se faltar dado ou vier time, cargo, nível ou colaborador inexistente, desvia para `pedir_dado_rh` (`route="dado_faltante"`) sem criar nada; se estiver válido, calcula o e-mail corporativo (`esteira/modelos.py:19-28`), guarda o gestor do time em `ctx.state["gestor_time"]` e roteia para `admissao` ou `desligamento`.
- **Nó `pedir_dado_rh` (`esteira/workflow.py:350-361`):** pausa o fluxo com `RequestInput` usando `interrupt_id` sequencial por rodada (`dado-faltante-1`, `dado-faltante-2`, ...) e volta para `preparar_contexto` assim que o RH responde.
- **Nó `calcular_politica` (`esteira/workflow.py:364-385`):** aplica `esteira/politica.py:calcular_plano_admissao` sobre `dados/politica.json` e divide o resultado em `nao_sensiveis` e `sensiveis`.
- **Ramos paralelos de admissão (`esteira/workflow.py:393-543`):** quatro nós com `RETRY_SISTEMAS` (`provisionar_email`, `provisionar_github_padrao`, `provisionar_chat`, `provisionar_nuvem_padrao`) rodam em paralelo com o ramo `aprovar_sensiveis` → `provisionar_sensiveis`. Cada ramo grava os itens criados numa chave própria de `ctx.state` (`criados_email`, `criados_github_padrao`, `criados_chat`, `criados_nuvem_padrao`, `criados_sensiveis`) para não haver corrida no `state_delta`. `join_admissao` (`JoinNode`) só libera `consolidar_resultado` depois que os cinco ramos encerram.
- **Ramos paralelos de desligamento (`esteira/workflow.py:551-594`):** `revogar_email`, `revogar_github`, `revogar_chat` e `revogar_nuvem` rodam em paralelo com `RETRY_SISTEMAS` e se juntam em `join_desligamento` (`JoinNode`) → `consolidar_resultado`.
- **API, persistência e trilha (`esteira/api.py`, `esteira/armazenamento.py`, `esteira/auditoria_plugin.py`):** a `App` do ADK sobe com `ResumabilityConfig(is_resumable=True)` (`esteira/workflow.py:749`) e `SqliteSessionService` (`var/adk_sessions.db`, em `esteira/api.py:46-57`). Os snapshots dos pedidos e a trilha de auditoria ordenada ficam em `var/esteira.db`.
- **Modelo Gemini:** deixei `gemini-3.5-flash` como padrão no `.env.example` (trocável via `GEMINI_MODEL`). Na conta do Google AI Studio usada nos testes, `gemini-2.5-flash` retornou `404 NOT_FOUND` para novos usuários; o `gemini-3.5-flash` respondeu rápido (~1–2s), chamou as ferramentas MCP direito e não confundiu cargo com nível.

### Limitações do ADK encontradas e como contornei

- **Retomada de `RequestInput` fora do `adk web` sem export público:** no `google-adk==2.16.1`, `create_request_input_response` (`google.adk.workflow.utils._workflow_hitl_utils`) e `index_open_interrupts` (`google.adk.events._interrupts`) não são reexportados na raiz pública do pacote. Importei os dois helpers internos em `esteira/api.py:19,22` (usados em `esteira/api.py:93,265`) e travei a versão exata `google-adk==2.16.1` no `pyproject.toml` e no `uv.lock` para não quebrar em atualização silenciosa.
- **Saída de `LlmAgent` e replay no plugin de auditoria:** a saída de um `LlmAgent` não chega ao plugin como `event.output` de nó, e a retomada de um workflow reproduz eventos anteriores. No [`AuditoriaPlugin`](esteira/auditoria_plugin.py) (`esteira/auditoria_plugin.py:23-107`), capturei o JSON final de `interpretar_pedido` e as pausas `adk_request_input` em `on_event_callback`, separei a ferramenta interna `set_model_response` das chamadas MCP em `after_tool_callback`, e gravei tudo no SQLite com `dedup_key` (`INSERT OR IGNORE`) para o replay nunca duplicar a trilha.
- **Resposta vazia do modelo na volta do loop:** quando um modelo devolve vazio após chamar uma ferramenta MCP, o ADK não sobrescreve `ctx.state["pedido_extraido"]`. Para não reaproveitar um time inválido da rodada anterior, `preparar_contexto` limpa `ctx.state["pedido_extraido"] = None` no começo de cada rodada (`esteira/workflow.py:176`) e `interpretar_pedido` usa `RETRY_LLM` (`esteira/workflow.py:683`).

## Garantias

### Garantia 1 — Quem decide acesso é a política

- **Código:** [`esteira/politica.py`](esteira/politica.py) (`calcular_plano_admissao`, linhas 73–109; `listar_todos_recursos_politica`, linhas 112–127) e nó [`calcular_politica`](esteira/workflow.py) em `esteira/workflow.py:364-385`.
- **Por que não depende do modelo:** o agente devolve só `PedidoExtraido` (`tipo`, `pessoa`, `time`, `cargo`, `nivel`, `email`). Quem lê `dados/politica.json` (sem importar nada de `nimbus/`), soma `todos + por_time[time] + por_nivel[nivel]` e separa o que é sensível do que não é é código Python puro. Mesmo se o texto do RH pedir um acesso fora da política, ele nem entra no schema.

### Garantia 2 — Nada sensível sem o gestor

- **Código:** [`aprovar_sensiveis`](esteira/workflow.py) (`esteira/workflow.py:453-509`, `@node(rerun_on_resume=True)` com `RequestInput`), [`provisionar_sensiveis`](esteira/workflow.py) (`esteira/workflow.py:512-543`), `ResumabilityConfig(is_resumable=True)` em `esteira/workflow.py:749`, `SqliteSessionService` em `esteira/api.py:46-57` e [`responder_pendencia`](esteira/api.py) (`esteira/api.py:239-267`, devolvendo `409` para pendência já respondida ou inexistente).
- **Por que não depende do modelo:** tudo que está em `politica["sensiveis"]` vai exclusivamente para o ramo `aprovar_sensiveis` → `provisionar_sensiveis`. Quando `aprovar_sensiveis` dá `yield RequestInput(...)` com o gestor vindo do MCP (`consultar_time`) e a lista de acessos sensíveis, o ADK pausa só esse ramo e deixa os quatro irmãos não sensíveis terminarem. Como sessão e snapshot ficam em SQLite (`var/adk_sessions.db` e `var/esteira.db`), derrubar a API com `Ctrl+C` e subir de novo mantém a pendência viva, a aprovação cria só os sensíveis sem refazer os irmãos, a recusa encerra sem eles e qualquer reenvio da mesma `pendencia_id` recebe `409`.

### Garantia 3 — Cada acesso acontece uma única vez

- **Código:** [`esteira/sistemas_cliente.py`](esteira/sistemas_cliente.py) (`_requisitar`, linhas 34–93; `garantir_email`, linhas 101–129; `garantir_github`, linhas 132–163; `garantir_chat`, linhas 166–200; `garantir_nuvem`, linhas 203–265) e [`RETRY_SISTEMAS`](esteira/workflow.py) (`esteira/workflow.py:46-53`, `RetryConfig(max_attempts=10, ...)`).
- **Por que não depende do modelo:** em qualquer `503`, `504`, `5xx` ou erro de transporte, o cliente levanta `SistemaTransitorioError` e o `RetryConfig` do ADK repete o nó aplicando a idempotência certa para cada sistema:
  - **E-mail:** aceita `201` ou `409` (`ja_existia`).
  - **GitHub:** `PUT` idempotente (`200`, `criado` ou `ja_era_membro`).
  - **Chat:** manda sempre `Idempotency-Key: "{pedido_id}:chat:{canal}:{email}"`; na retentativa após `503` ou `504`, o sistema reconhece a chave e responde `200` (`ja_existia`).
  - **Nuvem:** como não existe chave de idempotência, `garantir_nuvem` faz **check-before-write** com `GET /nuvem/papeis?email=...` antes de todo `POST /nuvem/papeis` (leituras não falham). Se a tentativa anterior caiu em `grava_e_falha` (`504`), a retentativa enxerga o papel no `GET` e termina sem mandar o segundo `POST` — zero chamadas com efeito `duplicado` no `/admin/registro`.

### Garantia 4 — Os quatro sistemas em paralelo

- **Código:** fan-out e junção em [`construir_app`](esteira/workflow.py) (`esteira/workflow.py:667-751`) — tuplas `(provisionar_email, provisionar_github_padrao, provisionar_chat, provisionar_nuvem_padrao, aprovar_sensiveis)` → `join_admissao` na admissão e `(revogar_email, revogar_github, revogar_chat, revogar_nuvem)` → `join_desligamento` no desligamento — além de `asyncio.gather(..., return_exceptions=True)` em `provisionar_sensiveis` (`esteira/workflow.py:537`).
- **Por que não depende do modelo:** o paralelismo é estrutura do grafo do `Workflow` executada em `asyncio` com `httpx.AsyncClient`. Em `GET /admin/registro`, os quatro sistemas disparam ao mesmo tempo e aparecem com intervalos `[inicio, fim]` sobrepostos em todos os pares.

### Garantia 5 — Desligamento não deixa sobra

- **Código:** [`listar_todos_recursos_politica`](esteira/politica.py) (`esteira/politica.py:112-127`), [`revogar_email`](esteira/sistemas_cliente.py) (`273–314`), [`revogar_github`](esteira/sistemas_cliente.py) (`317–370`), [`revogar_chat`](esteira/sistemas_cliente.py) (`373–425`), [`revogar_nuvem`](esteira/sistemas_cliente.py) (`428–482`), os quatro nós `revogar_*` com `RETRY_SISTEMAS` (`esteira/workflow.py:551-594`) e [`_coletar_revogados_trilha`](esteira/workflow.py) (`esteira/workflow.py:602-631`).
- **Por que não depende do modelo:** depois de confirmar a pessoa via MCP (`consultar_colaborador`), o código varre **todos** os times GitHub e canais de chat presentes na política (inclusive sensíveis), lista e remove cada atribuição da nuvem filtrada estritamente por `email == alvo`, e remove a conta de e-mail aceitando `204`/`404`. Com sistema fora do ar (`503`), o `RetryConfig` insiste até zerar tudo sem encostar em outro colaborador.

### O que fiz além do mínimo

- **Validação dupla via MCP:** além do `McpToolset` no agente Gemini, `validar_pedido_mcp` confere cada campo direto no servidor MCP em código. Mesmo se o modelo inventar um time, trocar cargo/nível ou devolver vazio, o fluxo segura e pergunta ao RH antes de criar qualquer acesso.
- **Sem perda de itens revogados sob `grava_e_falha` (`504`):** `_coletar_revogados_trilha` consolida o que foi removido a partir da trilha SQLite (inclusive remoções que deram `504` e depois sumiram na confirmação do retry), garantindo que `acessos.revogados` não omite nada mesmo em falhas parciais.
- **Estado parcial preservado em falha:** se algum ramo estourar o limite de retentativas, `_executar_turno` (`esteira/api.py:160-221`) lê o estado já persistido no ADK em vez de sobrescrever o pedido com listas vazias.
- **Isolamento de estado por ramo e drenagem segura:** cada ramo grava na própria chave de `ctx.state`, e `provisionar_sensiveis` usa `asyncio.gather(..., return_exceptions=True)` com `jitter=0.1` no `RETRY_SISTEMAS` para não deixar coroutines órfãs nem disparar retry imediato em `0s`.
- **Detalhes de contrato e bordas:** header `Location: /pedidos/{pedido_id}` no `201` de `POST /pedidos` (`esteira/api.py:227`), validação contra texto só com espaços (`422`), desligamento aceitando apenas e-mail sem precisar do nome completo, e `GEMINI_MODEL` parametrizado no `.env`.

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

Variáveis do `.env` (listadas em [`.env.example`](.env.example)):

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

Em três terminais separados, a partir da raiz do projeto:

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

## Observação: revisão em par com o agent-revisor

Esta entrega passou pelo processo de revisão em par que uso nos meus projetos com o [agent-revisor](https://github.com/ElderGil/agent-revisor): quem constrói não dá veredito sobre o próprio trabalho. O Antigravity (`Gemini 4 Neon`, `high`) construiu, o Claude Code (`Opus 5.5`, `high`) auditou de forma independente em clone limpo e eu decidi no portão.

| Rodada | Commit | Veredito do auditor (Claude Code — Opus 5.5 high) | Resultado |
|---|---|---|---|
| 1 | `23fce58` | aprovado sem bloqueadores (6 observações) | 12/12 passos do Fluxo do Avaliador aprovados em clone limpo (61/61 checagens ao vivo com `gemini-3.5-flash` em 82,9s, 0 falhas estáticas, 0 duplicados e Mermaid conferido no GitHub). Após a aprovação, poli as observações: referência exata de `ResumabilityConfig` (`esteira/workflow.py:749`), seção explícita das limitações do ADK no README, separação de `set_model_response` na trilha (`esteira/auditoria_plugin.py`) e header `Location` no `201` de `POST /pedidos`. |
