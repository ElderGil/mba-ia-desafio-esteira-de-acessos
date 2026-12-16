"""API REST da esteira de acessos da Nimbus em http://localhost:8000.

Segue estritamente o contrato do desafio:
- POST /pedidos                        -> 201 (mesmo objeto de 5 campos)
- POST /pedidos/{pedido_id}/respostas  -> 200 | 404 | 409 | 422
- GET  /pedidos/{pedido_id}            -> 200 | 404
- GET  /pedidos/{pedido_id}/trilha     -> 200 | 404
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Response
from pydantic import ValidationError
from google.adk.events._interrupts import index_open_interrupts
from google.adk.runners import Runner
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.adk.workflow.utils._workflow_hitl_utils import create_request_input_response
from google.genai import types

from esteira import armazenamento
from esteira.config import adk_db_path, api_host, api_port
from esteira.modelos import (
    CriarPedidoRequest,
    PedidoResponse,
    ResponderPendenciaRequest,
    RespostaAprovacao,
    RespostaDadoFaltante,
)
from esteira.workflow import construir_app

APP_NAME = "esteira_nimbus"
USER_ID = "rh"


class RuntimeEsteira:
    def __init__(self) -> None:
        self.session_service: SqliteSessionService | None = None
        self.runner: Runner | None = None
        self.mcp_toolset: Any = None

    async def iniciar(self) -> None:
        armazenamento.inicializar_banco()
        caminho_adk = adk_db_path()
        caminho_adk.parent.mkdir(parents=True, exist_ok=True)
        self.session_service = SqliteSessionService(str(caminho_adk))
        app_adk, mcp_toolset = construir_app()
        self.mcp_toolset = mcp_toolset
        self.runner = Runner(
            app=app_adk,
            session_service=self.session_service,
            auto_create_session=True,
        )

    async def encerrar(self) -> None:
        if self.mcp_toolset is not None:
            try:
                await self.mcp_toolset.close()
            except Exception:
                pass
        if self.runner is not None:
            try:
                await self.runner.close()
            except Exception:
                pass


runtime = RuntimeEsteira()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await runtime.iniciar()
    try:
        yield
    finally:
        await runtime.encerrar()


app = FastAPI(
    title="Esteira de Acessos da Nimbus",
    description="API de admissão e desligamento com Google ADK 2.x, MCP e aprovação humana.",
    lifespan=lifespan,
)


def _extrair_pendencia_aberta(events: list[Any]) -> dict[str, Any] | None:
    """Lê dos eventos persistidos do ADK qual RequestInput continua aberto (sem FunctionResponse)."""
    abertas = index_open_interrupts(events)
    if not abertas:
        return None
    for event in reversed(events):
        for fc in event.get_function_calls():
            if fc.name == "adk_request_input" and fc.id in abertas:
                args = dict(fc.args or {})
                payload = dict(args.get("payload") or {})
                pendencia: dict[str, Any] = {
                    "id": fc.id,
                    "tipo": payload.get("tipo", "dado_faltante"),
                    "mensagem": args.get("message") or "",
                }
                if "gestor" in payload:
                    pendencia["gestor"] = payload["gestor"]
                if "acessos_sensiveis" in payload:
                    pendencia["acessos_sensiveis"] = payload["acessos_sensiveis"]
                return pendencia
    return None


def _consolidar_estado_sessao(pedido_id: str, session: Any) -> dict[str, Any]:
    state = session.state or {}
    pendencia = _extrair_pendencia_aberta(session.events)

    criados = (
        list(state.get("criados_email") or [])
        + list(state.get("criados_github_padrao") or [])
        + list(state.get("criados_chat") or [])
        + list(state.get("criados_nuvem_padrao") or [])
        + list(state.get("criados_sensiveis") or [])
    )
    revogados = (
        list(state.get("revogados_consolidados") or [])
        or (
            list(state.get("revogados_email") or [])
            + list(state.get("revogados_github") or [])
            + list(state.get("revogados_chat") or [])
            + list(state.get("revogados_nuvem") or [])
        )
    )
    acessos = {"criados": criados, "revogados": revogados}
    pedido = state.get("pedido_validado")

    if pendencia is not None:
        situacao = "aguardando_resposta"
    elif state.get("concluido"):
        situacao = "concluido"
    else:
        situacao = "falhou"

    armazenamento.salvar_pedido(
        pedido_id=pedido_id,
        situacao=situacao,
        pendencia=pendencia,
        pedido=pedido,
        acessos=acessos,
    )
    return {
        "pedido_id": pedido_id,
        "situacao": situacao,
        "pendencia": pendencia,
        "pedido": pedido,
        "acessos": acessos,
    }


async def _executar_turno(pedido_id: str, mensagem: types.Content) -> dict[str, Any]:
    assert runtime.runner is not None and runtime.session_service is not None
    try:
        async for _ in runtime.runner.run_async(
            user_id=USER_ID,
            session_id=pedido_id,
            new_message=mensagem,
        ):
            pass
    except Exception as exc:
        armazenamento.registrar_trilha(
            pedido_id,
            "erro.execucao",
            {"erro": str(exc)},
        )
        session_parcial = await runtime.session_service.get_session(
            app_name=APP_NAME,
            user_id=USER_ID,
            session_id=pedido_id,
        )
        if session_parcial is not None:
            state = session_parcial.state or {}
            criados = (
                list(state.get("criados_email") or [])
                + list(state.get("criados_github_padrao") or [])
                + list(state.get("criados_chat") or [])
                + list(state.get("criados_nuvem_padrao") or [])
                + list(state.get("criados_sensiveis") or [])
            )
            revogados = (
                list(state.get("revogados_consolidados") or [])
                or (
                    list(state.get("revogados_email") or [])
                    + list(state.get("revogados_github") or [])
                    + list(state.get("revogados_chat") or [])
                    + list(state.get("revogados_nuvem") or [])
                )
            )
            pedido_val = state.get("pedido_validado")
            acessos_val = {"criados": criados, "revogados": revogados}
        else:
            existente = armazenamento.obter_pedido(pedido_id) or {}
            pedido_val = existente.get("pedido")
            acessos_val = existente.get("acessos") or {"criados": [], "revogados": []}

        armazenamento.salvar_pedido(
            pedido_id=pedido_id,
            situacao="falhou",
            pendencia=None,
            pedido=pedido_val,
            acessos=acessos_val,
        )
        return armazenamento.obter_pedido(pedido_id)  # type: ignore[return-value]

    session = await runtime.session_service.get_session(
        app_name=APP_NAME,
        user_id=USER_ID,
        session_id=pedido_id,
    )
    if session is None:
        raise RuntimeError(f"Sessão ADK não encontrada após execução: {pedido_id}")
    return _consolidar_estado_sessao(pedido_id, session)


@app.post("/pedidos", status_code=201, response_model=PedidoResponse)
async def criar_pedido(corpo: CriarPedidoRequest, response: Response) -> dict[str, Any]:
    pedido_id = uuid.uuid4().hex[:12]
    response.headers["Location"] = f"/pedidos/{pedido_id}"
    armazenamento.salvar_pedido(
        pedido_id=pedido_id,
        situacao="aguardando_resposta",
        pendencia=None,
        pedido=None,
        acessos={"criados": [], "revogados": []},
    )
    mensagem = types.Content(role="user", parts=[types.Part(text=corpo.texto)])
    return await _executar_turno(pedido_id, mensagem)


@app.post("/pedidos/{pedido_id}/respostas", status_code=200, response_model=PedidoResponse)
async def responder_pendencia(
    pedido_id: str, corpo: ResponderPendenciaRequest
) -> dict[str, Any]:
    existente = armazenamento.obter_pedido(pedido_id)
    if existente is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")

    pendencia = existente.get("pendencia")
    if pendencia is None or pendencia.get("id") != corpo.pendencia_id:
        raise HTTPException(
            status_code=409,
            detail=f"Não existe pendência aberta com id '{corpo.pendencia_id}' neste pedido",
        )

    tipo = pendencia.get("tipo")
    try:
        if tipo == "dado_faltante":
            validada = RespostaDadoFaltante.model_validate(corpo.resposta).model_dump()
        elif tipo == "aprovacao":
            validada = RespostaAprovacao.model_validate(corpo.resposta).model_dump()
        else:
            validada = dict(corpo.resposta)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc

    parte = create_request_input_response(corpo.pendencia_id, validada)
    mensagem = types.Content(role="user", parts=[parte])
    return await _executar_turno(pedido_id, mensagem)


@app.get("/pedidos/{pedido_id}", status_code=200, response_model=PedidoResponse)
async def consultar_pedido(pedido_id: str) -> dict[str, Any]:
    existente = armazenamento.obter_pedido(pedido_id)
    if existente is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")
    return existente


@app.get("/pedidos/{pedido_id}/trilha", status_code=200)
async def consultar_trilha(pedido_id: str) -> list[dict[str, Any]]:
    existente = armazenamento.obter_pedido(pedido_id)
    if existente is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")
    return armazenamento.obter_trilha(pedido_id)


def main() -> None:
    host = api_host()
    port = api_port()
    print(f"API da esteira da Nimbus em http://{host}:{port}")
    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    main()
