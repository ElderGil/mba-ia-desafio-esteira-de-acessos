"""Plugin ADK para trilha de auditoria (BasePlugin + hooks de ferramentas e eventos).

Supera a limitação conhecida do ADK 2.x em que a saída de um LlmAgent não chega como
`event.output` de nó: intercepta `on_event_callback` para capturar o JSON final emitido
pelo agente interpretador, as pausas `adk_request_input` e as chamadas MCP em
`after_tool_callback`, deduplicando por `event.id` para evitar duplicatas na retomada.
"""

from __future__ import annotations

import json
from typing import Any

from google.adk.agents.invocation_context import InvocationContext
from google.adk.events import Event
from google.adk.plugins.base_plugin import BasePlugin
from google.adk.tools.base_tool import BaseTool
from google.adk.tools.tool_context import ToolContext

from esteira import armazenamento


class AuditoriaPlugin(BasePlugin):
    """Registra na trilha SQLite as chamadas de ferramentas MCP, extrações do agente e pausas HITL."""

    def __init__(self) -> None:
        super().__init__(name="auditoria_esteira")

    async def after_tool_callback(
        self,
        *,
        tool: BaseTool,
        tool_args: dict[str, Any],
        tool_context: ToolContext,
        result: dict[str, Any],
    ) -> dict[str, Any] | None:
        pedido_id = tool_context.session.id
        fc_id = getattr(tool_context, "function_call_id", None)
        etapa = (
            "agente.set_model_response"
            if tool.name == "set_model_response"
            else "mcp.ferramenta_agente"
        )
        armazenamento.registrar_trilha(
            pedido_id,
            etapa,
            {
                "ferramenta": tool.name,
                "argumentos": tool_args,
                "resultado": result,
            },
            dedup_key=f"{pedido_id}:tool:{fc_id}" if fc_id else None,
        )
        return None

    async def on_event_callback(
        self,
        *,
        invocation_context: InvocationContext,
        event: Event,
    ) -> Event | None:
        pedido_id = invocation_context.session.id

        # 1. Captura pausas humanas (RequestInput -> adk_request_input)
        for fc in event.get_function_calls():
            if fc.name == "adk_request_input":
                args = dict(fc.args or {})
                payload = args.get("payload") or {}
                tipo = payload.get("tipo", "pendencia")
                etapa = (
                    "pendencia.pergunta_rh"
                    if tipo == "dado_faltante"
                    else "pendencia.aprovacao_gestor"
                )
                armazenamento.registrar_trilha(
                    pedido_id,
                    etapa,
                    {
                        "pendencia_id": fc.id,
                        "tipo": tipo,
                        "mensagem": args.get("message"),
                        **{k: v for k, v in payload.items() if k != "tipo"},
                    },
                    dedup_key=f"{pedido_id}:req:{fc.id}",
                )

        # 2. Captura saída estruturada do agente interpretador (não chega como event.output de nó)
        if event.author == "interpretar_pedido" and event.content and event.content.parts:
            textos = [
                p.text
                for p in event.content.parts
                if getattr(p, "text", None) and not getattr(p, "thought", False)
            ]
            bruto = "".join(textos).strip()
            if bruto:
                try:
                    extraido = json.loads(bruto)
                except ValueError:
                    extraido = {"texto_bruto": bruto}
                armazenamento.registrar_trilha(
                    pedido_id,
                    "agente.pedido_extraido",
                    extraido,
                    dedup_key=f"{pedido_id}:agente:{event.id}",
                )

        return None
