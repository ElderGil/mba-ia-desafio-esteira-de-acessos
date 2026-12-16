"""Grafo do workflow Google ADK 2.x para admissão e desligamento na Nimbus.

Arquitetura do grafo:
- START -> preparar_contexto -> interpretar_pedido (LlmAgent + McpToolset + output_schema)
        -> validar_pedido_mcp (validação determinística via MCP; se faltar/inválido -> pedir_dado_rh -> loop)
- Admissão (route='admissao'):
  calcular_politica (código puro lendo dados/politica.json)
    ├── provisionar_email         (@node com RetryConfig)
    ├── provisionar_github_padrao (@node com RetryConfig)
    ├── provisionar_chat          (@node com RetryConfig)
    ├── provisionar_nuvem_padrao  (@node com RetryConfig)
    └── aprovar_sensiveis (RequestInput; pausa só este ramo enquanto os 4 irmãos concluem)
            └── provisionar_sensiveis (@node com RetryConfig)
  -> join_admissao (JoinNode) -> consolidar_resultado
- Desligamento (route='desligamento'):
    ├── revogar_email   (@node com RetryConfig)
    ├── revogar_github  (@node com RetryConfig)
    ├── revogar_chat    (@node com RetryConfig)
    └── revogar_nuvem   (@node com RetryConfig)
  -> join_desligamento (JoinNode) -> consolidar_resultado
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncGenerator

from google.adk import Agent, Context, Event, Workflow
from google.adk.apps import App, ResumabilityConfig
from google.adk.events import EventActions, RequestInput
from google.adk.tools.mcp_tool import McpToolset, StreamableHTTPConnectionParams
from google.adk.workflow import JoinNode, RetryConfig, START, node

from esteira import armazenamento, mcp_cliente, politica, sistemas_cliente
from esteira.auditoria_plugin import AuditoriaPlugin
from esteira.config import gemini_model, nimbus_diretorio_mcp_url
from esteira.modelos import (
    PedidoExtraido,
    RespostaAprovacao,
    RespostaDadoFaltante,
    gerar_email_corporativo,
    normalizar_texto,
)

RETRY_SISTEMAS = RetryConfig(
    max_attempts=10,
    initial_delay=0.3,
    max_delay=2.0,
    backoff_factor=1.5,
    jitter=0.1,
    exceptions=[sistemas_cliente.SistemaTransitorioError],
)

RETRY_LLM = RetryConfig(
    max_attempts=3,
    initial_delay=1.0,
    max_delay=4.0,
    backoff_factor=2.0,
    jitter=0.2,
)

INSTRUCAO_AGENTE_EXTRATOR = """
Você é o agente interpretador de pedidos de RH da empresa Nimbus.
Sua única tarefa é ler o histórico do pedido do RH em português, consultar o diretório
da empresa usando as ferramentas MCP disponíveis (`listar_times`, `consultar_time`,
`listar_cargos`, `consultar_colaborador`) e preencher o JSON de saída exatamente no
schema `PedidoExtraido`.

Regras obrigatórias:
1. Você NUNCA decide, escolhe, adiciona ou remove acessos. Apenas extrai e normaliza o pedido.
2. Consulte o diretório via MCP antes de responder:
   - Na admissão: use `listar_times` / `consultar_time` e `listar_cargos` para conferir
     os IDs canônicos de `time`, `cargo` e `nivel`.
   - No desligamento: use `consultar_colaborador` com o nome ou e-mail citado.
3. NUNCA invente valores que o RH não informou. Se o RH não disse o time, cargo, nível
   ou pessoa, deixe o campo como `null`.
4. Se o RH informou um time, cargo ou nível que NÃO existe no diretório (por exemplo,
   "Jurídico"), devolva exatamente o texto informado pelo RH naquele campo (ex.: `"Jurídico"`),
   NÃO substitua por outro time válido e NÃO invente um valor do diretório.
5. Quando existir no diretório, normalize para o ID canônico:
   - `time`: id do time (ex.: `"risco"`, `"dados"`, `"pagamentos"`, `"plataforma"`).
   - `cargo`: id do cargo (ex.: `"engenheiro-de-software"`, `"engenheiro-de-dados"`, `"analista-de-produto"`).
     Note gênero: "engenheira de software" -> `"engenheiro-de-software"`, "analista de produto" -> `"analista-de-produto"`.
   - `nivel`: `"junior"`, `"pleno"` ou `"senior"` (ex.: "plena" -> `"pleno"`, "sênior" -> `"senior"`, "júnior" -> `"junior"`).
6. Quando houver respostas subsequentes do RH no histórico, considere a informação mais recente
   para preencher ou corrigir o campo solicitado, mantendo os demais campos já informados.
""".strip()


def _parse_pedido_extraido(bruto: Any) -> PedidoExtraido:
    if isinstance(bruto, PedidoExtraido):
        return bruto
    if isinstance(bruto, dict):
        return PedidoExtraido.model_validate(bruto)
    if isinstance(bruto, str):
        texto = bruto.strip()
        if texto.startswith("```"):
            linhas = texto.splitlines()
            texto = "\n".join(linhas[1:-1] if linhas[-1].startswith("```") else linhas[1:]).strip()
        return PedidoExtraido.model_validate(json.loads(texto))
    return PedidoExtraido()


def _casar_cargo(valor: str, cargos: list[dict[str, Any]]) -> str | None:
    norm = normalizar_texto(valor)
    # Normaliza variações comuns de gênero em português ("engenheira" -> "engenheiro")
    norm_masc = norm.replace("engenheira", "engenheiro")
    for c in cargos:
        cid = c["id"]
        cnome = normalizar_texto(c["nome"])
        if norm in (normalizar_texto(cid), cnome) or norm_masc in (normalizar_texto(cid), cnome):
            return cid
    return None


def _casar_nivel(valor: str, niveis: list[str]) -> str | None:
    norm = normalizar_texto(valor)
    mapa = {
        "junior": "junior",
        "jr": "junior",
        "pleno": "pleno",
        "plena": "pleno",
        "pl": "pleno",
        "senior": "senior",
        "sr": "senior",
    }
    candidato = mapa.get(norm, norm)
    return candidato if candidato in niveis else None


@node
async def preparar_contexto(ctx: Context, node_input: Any) -> str:
    """Acumula o pedido inicial e respostas do RH em um prompt limpo para o agente."""
    pedido_id = ctx.session.id
    historico = list(ctx.state.get("mensagens_rh") or [])

    texto_novo: str | None = None
    origem = "pedido_inicial"
    if isinstance(node_input, str) and node_input.strip():
        texto_novo = node_input.strip()
        origem = "pedido_inicial" if not historico else "resposta_rh"
    elif isinstance(node_input, dict) and "texto" in node_input:
        texto_novo = str(node_input["texto"]).strip()
        origem = "resposta_rh"
    elif hasattr(node_input, "parts") and getattr(node_input, "parts", None):
        partes = [getattr(p, "text", "") for p in node_input.parts if getattr(p, "text", None)]
        if partes:
            texto_novo = " ".join(partes).strip()
            origem = "pedido_inicial" if not historico else "resposta_rh"
    elif not historico and getattr(ctx, "user_content", None) and getattr(ctx.user_content, "parts", None):
        partes = [getattr(p, "text", "") for p in ctx.user_content.parts if getattr(p, "text", None)]
        if partes:
            texto_novo = " ".join(partes).strip()
            origem = "pedido_inicial"

    if texto_novo:
        if origem == "pedido_inicial":
            historico.append({"origem": "pedido_inicial", "texto": texto_novo})
            armazenamento.registrar_trilha(
                pedido_id,
                "pedido.recebido",
                {"texto": texto_novo},
                dedup_key=f"{pedido_id}:pedido_inicial",
            )
        else:
            rodada = len(historico)
            historico.append({"origem": "resposta_rh", "texto": texto_novo})
            armazenamento.registrar_trilha(
                pedido_id,
                "pendencia.resposta_rh",
                {"rodada": rodada, "texto": texto_novo},
                dedup_key=f"{pedido_id}:resp_rh:{rodada}",
            )

    ctx.state["pedido_extraido"] = None
    ctx.state["mensagens_rh"] = historico
    linhas = ["Histórico da solicitação do RH:"]
    for idx, item in enumerate(historico, start=1):
        rotulo = "Pedido inicial" if item["origem"] == "pedido_inicial" else "Resposta do RH"
        linhas.append(f"{idx}. {rotulo}: {item['texto']}")
    return "\n".join(linhas)


@node
async def validar_pedido_mcp(ctx: Context, node_input: Any) -> AsyncGenerator[Any, None]:
    """Valida determinísticamente o pedido extraído consultando o diretório via MCP."""
    pedido_id = ctx.session.id
    fonte = node_input if node_input is not None else ctx.state.get("pedido_extraido")
    extraido = _parse_pedido_extraido(fonte)

    armazenamento.registrar_trilha(
        pedido_id,
        "validacao.pedido_extraido",
        extraido.model_dump(),
    )

    # 1. Tipo obrigatório
    if extraido.tipo not in ("admissao", "desligamento"):
        ctx.state["pendencia_dado_mensagem"] = (
            "Não ficou claro se o pedido é de admissão ou desligamento. Pode informar o tipo do pedido?"
        )
        yield Event(actions=EventActions(route="dado_faltante"), output={"motivo": "tipo_ausente"})
        return

    # 2. Fluxo de desligamento: aceita identificação por nome completo ou e-mail via MCP
    if extraido.tipo == "desligamento":
        identificador = (extraido.email or extraido.pessoa or "").strip()
        if not identificador:
            ctx.state["pendencia_dado_mensagem"] = (
                "Qual é o nome completo ou o e-mail corporativo da pessoa a ser desligada?"
            )
            yield Event(actions=EventActions(route="dado_faltante"), output={"motivo": "pessoa_ausente"})
            return

        consulta = await mcp_cliente.consultar_colaborador(identificador)
        if not consulta.get("encontrado") and extraido.pessoa and extraido.email:
            consulta = await mcp_cliente.consultar_colaborador(extraido.pessoa.strip())
        if not consulta.get("encontrado"):
            ctx.state["pendencia_dado_mensagem"] = (
                f"Não encontrei '{identificador}' no diretório da Nimbus. "
                "Pode confirmar o nome completo ou o e-mail corporativo?"
            )
            yield Event(
                actions=EventActions(route="dado_faltante"),
                output={"motivo": "colaborador_nao_encontrado", "pessoa": identificador},
            )
            return

        pedido_validado = {
            "tipo": "desligamento",
            "pessoa": consulta["nome"],
            "email": consulta["email"],
            "time": consulta["time"],
            "cargo": consulta["cargo"],
            "nivel": consulta["nivel"],
        }
        ctx.state["pedido_validado"] = pedido_validado
        ctx.state["email_alvo"] = consulta["email"]
        armazenamento.registrar_trilha(
            pedido_id,
            "validacao.desligamento_confirmado",
            pedido_validado,
            dedup_key=f"{pedido_id}:validado_desligamento",
        )
        yield Event(actions=EventActions(route="desligamento"), output=pedido_validado)
        return

    # 3. Pessoa obrigatória na admissão (nome e sobrenome válidos para gerar e-mail corporativo)
    if not extraido.pessoa:
        ctx.state["pendencia_dado_mensagem"] = (
            "Qual é o nome completo (nome e sobrenome) da pessoa deste pedido?"
        )
        yield Event(actions=EventActions(route="dado_faltante"), output={"motivo": "pessoa_ausente"})
        return

    pessoa = extraido.pessoa.strip()
    try:
        email_corporativo = gerar_email_corporativo(pessoa)
    except ValueError:
        ctx.state["pendencia_dado_mensagem"] = (
            f"O nome '{pessoa}' está incompleto para gerar o e-mail corporativo. "
            "Informe o nome e sobrenome da pessoa."
        )
        yield Event(actions=EventActions(route="dado_faltante"), output={"motivo": "pessoa_invalida"})
        return

    # 4. Fluxo de admissão: valida time, cargo e nível EXCLUSIVAMENTE via servidor MCP
    cargos_info = await mcp_cliente.listar_cargos()
    times_info = await mcp_cliente.listar_times()
    times_validos = [t["nome"] for t in times_info.get("times", [])]
    cargos_validos = [c["nome"] for c in cargos_info.get("cargos", [])]
    niveis_validos = list(cargos_info.get("niveis", []))

    faltando_ou_invalido: list[str] = []
    time_validado: dict[str, Any] | None = None
    cargo_id: str | None = None
    nivel_id: str | None = None

    if not extraido.time:
        faltando_ou_invalido.append(
            f"Qual é o time de {pessoa}? Times disponíveis: {', '.join(times_validos)}."
        )
    else:
        res_time = await mcp_cliente.consultar_time(extraido.time)
        if not res_time.get("encontrado"):
            faltando_ou_invalido.append(
                f"O time '{extraido.time}' não existe no diretório da Nimbus. "
                f"Informe um time válido ({', '.join(times_validos)})."
            )
        else:
            time_validado = res_time

    if not extraido.cargo:
        faltando_ou_invalido.append(
            f"Qual é o cargo de {pessoa}? Cargos disponíveis: {', '.join(cargos_validos)}."
        )
    else:
        cargo_id = _casar_cargo(extraido.cargo, cargos_info.get("cargos", []))
        if cargo_id is None:
            faltando_ou_invalido.append(
                f"O cargo '{extraido.cargo}' não existe no diretório da Nimbus. "
                f"Informe um cargo válido ({', '.join(cargos_validos)})."
            )

    if not extraido.nivel:
        faltando_ou_invalido.append(
            f"Qual é o nível de {pessoa}? Níveis disponíveis: {', '.join(niveis_validos)}."
        )
    else:
        nivel_id = _casar_nivel(extraido.nivel, niveis_validos)
        if nivel_id is None:
            faltando_ou_invalido.append(
                f"O nível '{extraido.nivel}' não existe no diretório da Nimbus. "
                f"Informe um nível válido ({', '.join(niveis_validos)})."
            )

    if faltando_ou_invalido:
        ctx.state["pendencia_dado_mensagem"] = " ".join(faltando_ou_invalido)
        yield Event(
            actions=EventActions(route="dado_faltante"),
            output={"motivo": "dados_incompletos_ou_invalidos", "erros": faltando_ou_invalido},
        )
        return

    assert time_validado is not None and cargo_id is not None and nivel_id is not None
    pedido_validado = {
        "tipo": "admissao",
        "pessoa": pessoa,
        "time": time_validado["id"],
        "cargo": cargo_id,
        "nivel": nivel_id,
    }
    ctx.state["pedido_validado"] = pedido_validado
    ctx.state["gestor_time"] = time_validado["gestor"]
    ctx.state["email_alvo"] = email_corporativo
    armazenamento.registrar_trilha(
        pedido_id,
        "validacao.admissao_confirmada",
        {
            "pedido": pedido_validado,
            "email": email_corporativo,
            "gestor": time_validado["gestor"],
        },
        dedup_key=f"{pedido_id}:validado_admissao",
    )
    yield Event(actions=EventActions(route="admissao"), output=pedido_validado)


@node
async def pedir_dado_rh(ctx: Context) -> AsyncGenerator[Any, None]:
    """Pausa o workflow aguardando informação faltante ou correção do RH."""
    rodada = int(ctx.state.get("rodada_dado_faltante", 0)) + 1
    ctx.state["rodada_dado_faltante"] = rodada
    mensagem = str(ctx.state.get("pendencia_dado_mensagem") or "Informe os dados faltantes do pedido.")
    yield RequestInput(
        interrupt_id=f"dado-faltante-{rodada}",
        message=mensagem,
        payload={"tipo": "dado_faltante"},
        response_schema=RespostaDadoFaltante,
    )


@node
async def calcular_politica(ctx: Context) -> dict[str, Any]:
    """Garantia 1: aplica dados/politica.json em código puro a partir do time e do nível."""
    pedido_id = ctx.session.id
    pedido = ctx.state["pedido_validado"]
    email = ctx.state["email_alvo"]

    plano = politica.calcular_plano_admissao(pedido["time"], pedido["nivel"])
    plano_dict = plano.to_dict()
    ctx.state["plano_admissao"] = plano_dict

    armazenamento.registrar_trilha(
        pedido_id,
        "politica.calculada",
        {
            "email": email,
            "nao_sensiveis": plano.nao_sensiveis.listar_itens(email),
            "sensiveis": plano.sensiveis.listar_itens(email),
        },
        dedup_key=f"{pedido_id}:politica_calculada",
    )
    return plano_dict


# ---------------------------------------------------------------------------
# Ramos paralelos de admissão (Garantias 3 e 4)
# ---------------------------------------------------------------------------


@node(retry_config=RETRY_SISTEMAS)
async def provisionar_email(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    bloco = ctx.state["plano_admissao"]["nao_sensiveis"]
    criados: list[dict[str, str]] = []
    if bloco.get("email"):
        item = await sistemas_cliente.garantir_email(
            pedido_id, email, tentativa=getattr(ctx, "attempt_count", 1)
        )
        criados.append(item)
    ctx.state["criados_email"] = criados
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def provisionar_github_padrao(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    times = ctx.state["plano_admissao"]["nao_sensiveis"].get("times_github", [])
    criados: list[dict[str, str]] = []
    for time_gh in times:
        item = await sistemas_cliente.garantir_github(
            pedido_id, time_gh, email, tentativa=getattr(ctx, "attempt_count", 1)
        )
        criados.append(item)
    ctx.state["criados_github_padrao"] = criados
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def provisionar_chat(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    canais = ctx.state["plano_admissao"]["nao_sensiveis"].get("canais", [])
    criados: list[dict[str, str]] = []
    for canal in canais:
        item = await sistemas_cliente.garantir_chat(
            pedido_id, canal, email, tentativa=getattr(ctx, "attempt_count", 1)
        )
        criados.append(item)
    ctx.state["criados_chat"] = criados
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def provisionar_nuvem_padrao(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    papeis = ctx.state["plano_admissao"]["nao_sensiveis"].get("papeis_nuvem", [])
    criados: list[dict[str, str]] = []
    for papel in papeis:
        item = await sistemas_cliente.garantir_nuvem(
            pedido_id, email, papel, tentativa=getattr(ctx, "attempt_count", 1)
        )
        criados.append(item)
    ctx.state["criados_nuvem_padrao"] = criados
    return criados


@node(rerun_on_resume=True)
async def aprovar_sensiveis(ctx: Context) -> AsyncGenerator[Any, None]:
    """Garantia 2: pausa apenas este ramo quando há acessos sensíveis, deixando os 4 irmãos concluírem."""
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    pedido = ctx.state["pedido_validado"]
    gestor = ctx.state["gestor_time"]
    sensiveis = ctx.state["plano_admissao"]["sensiveis"]

    itens_sensiveis: list[dict[str, str]] = []
    if sensiveis.get("email"):
        itens_sensiveis.append({"sistema": "email", "recurso": email})
    for t in sensiveis.get("times_github", []):
        itens_sensiveis.append({"sistema": "github", "recurso": t})
    for c in sensiveis.get("canais", []):
        itens_sensiveis.append({"sistema": "chat", "recurso": c})
    for p in sensiveis.get("papeis_nuvem", []):
        itens_sensiveis.append({"sistema": "nuvem", "recurso": p})

    if not itens_sensiveis:
        ctx.state["decisao_gestor"] = None
        yield {"aprovado": False, "sem_sensiveis": True}
        return

    interrupt_id = f"aprovacao-{pedido_id}"
    resposta = ctx.resume_inputs.get(interrupt_id)
    if resposta is None:
        resumo = ", ".join(f"{i['sistema']}:{i['recurso']}" for i in itens_sensiveis)
        yield RequestInput(
            interrupt_id=interrupt_id,
            message=(
                f"Aprovação necessária de {gestor['nome']} ({gestor['email']}) "
                f"para liberar os acessos sensíveis de {pedido['pessoa']}: {resumo}."
            ),
            payload={
                "tipo": "aprovacao",
                "gestor": gestor,
                "acessos_sensiveis": itens_sensiveis,
            },
            response_schema=RespostaAprovacao,
        )
        return

    aprovado = bool(resposta.get("aprovado")) if isinstance(resposta, dict) else bool(resposta)
    decisao = {
        "gestor": gestor,
        "aprovado": aprovado,
        "acessos_sensiveis": itens_sensiveis,
    }
    ctx.state["decisao_gestor"] = decisao
    armazenamento.registrar_trilha(
        pedido_id,
        "aprovacao.decisao_gestor",
        decisao,
        dedup_key=f"{pedido_id}:decisao_gestor",
    )
    yield {"aprovado": aprovado, "sem_sensiveis": False}


@node(retry_config=RETRY_SISTEMAS)
async def provisionar_sensiveis(ctx: Context, node_input: Any) -> list[dict[str, str]]:
    """Provisiona os acessos sensíveis em paralelo somente após aprovação do gestor."""
    aprovado = isinstance(node_input, dict) and bool(node_input.get("aprovado"))
    if not aprovado:
        ctx.state["criados_sensiveis"] = []
        return []

    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    sensiveis = ctx.state["plano_admissao"]["sensiveis"]
    tentativa = getattr(ctx, "attempt_count", 1)

    tarefas = []
    if sensiveis.get("email"):
        tarefas.append(sistemas_cliente.garantir_email(pedido_id, email, tentativa=tentativa))
    for t in sensiveis.get("times_github", []):
        tarefas.append(sistemas_cliente.garantir_github(pedido_id, t, email, tentativa=tentativa))
    for c in sensiveis.get("canais", []):
        tarefas.append(sistemas_cliente.garantir_chat(pedido_id, c, email, tentativa=tentativa))
    for p in sensiveis.get("papeis_nuvem", []):
        tarefas.append(sistemas_cliente.garantir_nuvem(pedido_id, email, p, tentativa=tentativa))

    criados: list[dict[str, str]] = []
    if tarefas:
        resultados = await asyncio.gather(*tarefas, return_exceptions=True)
        erros = [r for r in resultados if isinstance(r, BaseException)]
        if erros:
            raise erros[0]
        criados = [r for r in resultados if isinstance(r, dict)]
    ctx.state["criados_sensiveis"] = criados
    return criados


# ---------------------------------------------------------------------------
# Ramos paralelos de desligamento (Garantias 4 e 5)
# ---------------------------------------------------------------------------


@node(retry_config=RETRY_SISTEMAS)
async def revogar_email(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    revogados = await sistemas_cliente.revogar_email(
        pedido_id, email, tentativa=getattr(ctx, "attempt_count", 1)
    )
    ctx.state["revogados_email"] = revogados
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def revogar_github(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    todos = politica.listar_todos_recursos_politica()["times_github"]
    revogados = await sistemas_cliente.revogar_github(
        pedido_id, todos, email, tentativa=getattr(ctx, "attempt_count", 1)
    )
    ctx.state["revogados_github"] = revogados
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def revogar_chat(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    todos = politica.listar_todos_recursos_politica()["canais"]
    revogados = await sistemas_cliente.revogar_chat(
        pedido_id, todos, email, tentativa=getattr(ctx, "attempt_count", 1)
    )
    ctx.state["revogados_chat"] = revogados
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def revogar_nuvem(ctx: Context) -> list[dict[str, str]]:
    pedido_id = ctx.session.id
    email = ctx.state["email_alvo"]
    revogados = await sistemas_cliente.revogar_nuvem(
        pedido_id, email, tentativa=getattr(ctx, "attempt_count", 1)
    )
    ctx.state["revogados_nuvem"] = revogados
    return revogados


# ---------------------------------------------------------------------------
# Consolidação final
# ---------------------------------------------------------------------------


def _coletar_revogados_trilha(pedido_id: str) -> list[dict[str, str]]:
    """Reconstrói todos os itens efetivamente removidos da trilha (inclusive após grava_e_falha 504)."""
    vistos: set[tuple[str, str]] = set()
    itens: list[dict[str, str]] = []
    for ev in armazenamento.obter_trilha(pedido_id):
        if not ev["etapa"].startswith("sistema."):
            continue
        det = ev["detalhe"]
        if not isinstance(det, dict):
            continue
        operacao = str(det.get("operacao") or "")
        if not operacao.startswith("remover_"):
            continue
        # Inclui remoções confirmadas (204 -> "removido") e remoções sob grava_e_falha (504)
        # cujo nó de revogação completou em seguida confirmando ausência no sistema.
        if det.get("resultado") != "removido" and det.get("status") != 504:
            continue
        sistema = str(det.get("sistema") or "")
        alvo = str(det.get("alvo") or "")
        if sistema in ("github", "chat") and ":" in alvo:
            recurso = alvo.split(":", 1)[0]
        elif sistema == "nuvem" and "(" in alvo and alvo.endswith(")"):
            recurso = alvo.rsplit("(", 1)[1][:-1]
        else:
            recurso = alvo
        chave = (sistema, recurso)
        if sistema and recurso and chave not in vistos:
            vistos.add(chave)
            itens.append({"sistema": sistema, "recurso": recurso})
    return itens


@node
async def consolidar_resultado(ctx: Context, node_input: Any) -> dict[str, Any]:
    pedido_id = ctx.session.id
    criados = (
        list(ctx.state.get("criados_email") or [])
        + list(ctx.state.get("criados_github_padrao") or [])
        + list(ctx.state.get("criados_chat") or [])
        + list(ctx.state.get("criados_nuvem_padrao") or [])
        + list(ctx.state.get("criados_sensiveis") or [])
    )
    revogados_estado = (
        list(ctx.state.get("revogados_email") or [])
        + list(ctx.state.get("revogados_github") or [])
        + list(ctx.state.get("revogados_chat") or [])
        + list(ctx.state.get("revogados_nuvem") or [])
    )
    revogados = _coletar_revogados_trilha(pedido_id) or revogados_estado
    ctx.state["revogados_consolidados"] = revogados
    resumo = {
        "situacao": "concluido",
        "pedido": ctx.state.get("pedido_validado"),
        "acessos": {"criados": criados, "revogados": revogados},
    }
    ctx.state["concluido"] = True
    armazenamento.registrar_trilha(
        pedido_id,
        "pedido.concluido",
        resumo,
        dedup_key=f"{pedido_id}:concluido",
    )
    return resumo


def construir_app() -> tuple[App, McpToolset]:
    """Monta a App ADK 2.x completa (Agent + McpToolset + Workflow + Plugin + Resumability)."""
    mcp_toolset = McpToolset(
        connection_params=StreamableHTTPConnectionParams(
            url=nimbus_diretorio_mcp_url(),
            timeout=10.0,
        )
    )

    agente_extrator = Agent(
        name="interpretar_pedido",
        model=gemini_model(),
        instruction=INSTRUCAO_AGENTE_EXTRATOR,
        output_schema=PedidoExtraido,
        output_key="pedido_extraido",
        include_contents="none",
        retry_config=RETRY_LLM,
        tools=[mcp_toolset],
    )

    join_admissao = JoinNode(name="join_admissao")
    join_desligamento = JoinNode(name="join_desligamento")

    workflow = Workflow(
        name="esteira_acessos_nimbus",
        edges=[
            (
                START,
                preparar_contexto,
                agente_extrator,
                validar_pedido_mcp,
                {
                    "dado_faltante": pedir_dado_rh,
                    "admissao": calcular_politica,
                    "desligamento": (
                        revogar_email,
                        revogar_github,
                        revogar_chat,
                        revogar_nuvem,
                    ),
                },
            ),
            (pedir_dado_rh, preparar_contexto),
            (
                calcular_politica,
                (
                    provisionar_email,
                    provisionar_github_padrao,
                    provisionar_chat,
                    provisionar_nuvem_padrao,
                    aprovar_sensiveis,
                ),
            ),
            (aprovar_sensiveis, provisionar_sensiveis),
            (
                (
                    provisionar_email,
                    provisionar_github_padrao,
                    provisionar_chat,
                    provisionar_nuvem_padrao,
                    provisionar_sensiveis,
                ),
                join_admissao,
                consolidar_resultado,
            ),
            (
                (
                    revogar_email,
                    revogar_github,
                    revogar_chat,
                    revogar_nuvem,
                ),
                join_desligamento,
                consolidar_resultado,
            ),
        ],
    )

    app_adk = App(
        name="esteira_nimbus",
        root_agent=workflow,
        plugins=[AuditoriaPlugin()],
        resumability_config=ResumabilityConfig(is_resumable=True),
    )
    return app_adk, mcp_toolset
