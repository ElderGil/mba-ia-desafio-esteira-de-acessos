"""Modelos Pydantic, normalização e geração determinística de e-mail corporativo."""

from __future__ import annotations

import re
import unicodedata
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator


def normalizar_texto(texto: str) -> str:
    """Remove acentos e normaliza espaços/caixa para comparações seguras."""
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    sem_acentos = "".join(c for c in decomposto if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", sem_acentos)


def gerar_email_corporativo(nome_completo: str) -> str:
    """Regra de negócio: primeiro nome + último sobrenome, minúsculas, sem acentos, @nimbus.dev."""
    tokens = [
        re.sub(r"[^a-z0-9]", "", normalizar_texto(parte))
        for parte in nome_completo.strip().split()
    ]
    tokens = [t for t in tokens if t]
    if len(tokens) < 2:
        raise ValueError(f"Nome completo inválido para gerar e-mail corporativo: {nome_completo!r}")
    return f"{tokens[0]}.{tokens[-1]}@nimbus.dev"


class PedidoExtraido(BaseModel):
    """Schema estruturado devolvido pelo agente Gemini ao interpretar o pedido do RH."""

    tipo: Literal["admissao", "desligamento"] | None = Field(
        default=None,
        description="Tipo da solicitação: 'admissao' ou 'desligamento'. Null se não estiver claro.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo da pessoa (ex.: 'Carla Mendes'). Null se não informado.",
    )
    time: str | None = Field(
        default=None,
        description=(
            "Time informado pelo RH (preferencialmente o id do diretório quando existir, "
            "ou o texto exato citado pelo RH se não existir no diretório). Null se omitido. Nunca invente."
        ),
    )
    cargo: str | None = Field(
        default=None,
        description=(
            "Cargo informado pelo RH (preferencialmente o id do diretório quando existir, "
            "ou o texto exato citado pelo RH se não existir no diretório). Null se omitido. Nunca invente."
        ),
    )
    nivel: str | None = Field(
        default=None,
        description=(
            "Nível informado pelo RH ('junior', 'pleno', 'senior', ou o texto exato citado se inválido). "
            "Null se omitido. Nunca invente."
        ),
    )
    email: str | None = Field(
        default=None,
        description="E-mail da pessoa quando citado no texto ou encontrado no diretório no desligamento.",
    )


class CriarPedidoRequest(BaseModel):
    texto: str = Field(min_length=1)

    @field_validator("texto")
    @classmethod
    def _texto_nao_vazio(cls, v: str) -> str:
        limpo = v.strip()
        if not limpo:
            raise ValueError("texto não pode ser vazio")
        return limpo


class ResponderPendenciaRequest(BaseModel):
    pendencia_id: str = Field(min_length=1)
    resposta: dict[str, Any]


class RespostaDadoFaltante(BaseModel):
    texto: str = Field(min_length=1)

    @field_validator("texto")
    @classmethod
    def _texto_nao_vazio(cls, v: str) -> str:
        limpo = v.strip()
        if not limpo:
            raise ValueError("texto não pode ser vazio")
        return limpo


class RespostaAprovacao(BaseModel):
    aprovado: bool


class AcessosResumo(BaseModel):
    criados: list[dict[str, str]] = Field(default_factory=list)
    revogados: list[dict[str, str]] = Field(default_factory=list)


class PedidoResponse(BaseModel):
    pedido_id: str
    situacao: Literal["aguardando_resposta", "concluido", "falhou"]
    pendencia: dict[str, Any] | None = None
    pedido: dict[str, Any] | None = None
    acessos: AcessosResumo = Field(default_factory=AcessosResumo)


class ItemTrilha(BaseModel):
    horario: str
    etapa: str
    detalhe: Any
