"""Cliente MCP para consulta exclusiva ao servidor de diretório da Nimbus.

Toda leitura de times, gestores, cargos, níveis e colaboradores passa por
http://localhost:8765/mcp (Streamable HTTP) — nunca lendo dados/diretorio.json direto.
"""

from __future__ import annotations

import json
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from esteira.config import nimbus_diretorio_mcp_url


async def _chamar_ferramenta(nome: str, argumentos: dict[str, Any]) -> dict[str, Any]:
    url = nimbus_diretorio_mcp_url()
    async with streamablehttp_client(url) as (read_stream, write_stream, _):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            resultado = await session.call_tool(nome, argumentos)

    if resultado.structuredContent is not None:
        return dict(resultado.structuredContent)

    for bloco in resultado.content:
        texto = getattr(bloco, "text", None)
        if texto:
            return json.loads(texto)
    return {}


async def listar_times() -> dict[str, Any]:
    return await _chamar_ferramenta("listar_times", {})


async def consultar_time(nome_ou_id: str) -> dict[str, Any]:
    return await _chamar_ferramenta("consultar_time", {"nome_ou_id": nome_ou_id})


async def listar_cargos() -> dict[str, Any]:
    return await _chamar_ferramenta("listar_cargos", {})


async def consultar_colaborador(nome_ou_email: str) -> dict[str, Any]:
    return await _chamar_ferramenta("consultar_colaborador", {"nome_ou_email": nome_ou_email})
