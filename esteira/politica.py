"""Garantia 1: cálculo 100% determinístico de acessos a partir de dados/politica.json.

O modelo nunca decide, acrescenta ou remove acessos. Este módulo lê dados/politica.json
diretamente (sem importar nada de nimbus/) e separa acessos não sensíveis de sensíveis.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from esteira.config import caminho_politica


def _sem_repetir(itens: list[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def carregar_politica() -> dict[str, Any]:
    with caminho_politica().open(encoding="utf-8") as arq:
        return json.load(arq)


@dataclass(frozen=True)
class BlocoAcessos:
    email: bool
    times_github: list[str]
    canais: list[str]
    papeis_nuvem: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "email": self.email,
            "times_github": list(self.times_github),
            "canais": list(self.canais),
            "papeis_nuvem": list(self.papeis_nuvem),
        }

    def listar_itens(self, email_endereco: str) -> list[dict[str, str]]:
        itens: list[dict[str, str]] = []
        if self.email:
            itens.append({"sistema": "email", "recurso": email_endereco})
        for t in self.times_github:
            itens.append({"sistema": "github", "recurso": t})
        for c in self.canais:
            itens.append({"sistema": "chat", "recurso": c})
        for p in self.papeis_nuvem:
            itens.append({"sistema": "nuvem", "recurso": p})
        return itens

    def vazio(self) -> bool:
        return (
            not self.email
            and not self.times_github
            and not self.canais
            and not self.papeis_nuvem
        )


@dataclass(frozen=True)
class PlanoAdmissao:
    nao_sensiveis: BlocoAcessos
    sensiveis: BlocoAcessos

    def to_dict(self) -> dict[str, Any]:
        return {
            "nao_sensiveis": self.nao_sensiveis.to_dict(),
            "sensiveis": self.sensiveis.to_dict(),
        }


def calcular_plano_admissao(time_id: str, nivel: str) -> PlanoAdmissao:
    """Soma todos + por_time[time_id] + por_nivel[nivel] e separa sensíveis de não sensíveis."""
    politica = carregar_politica()
    if time_id not in politica.get("por_time", {}):
        raise ValueError(f"Time não encontrado na política: {time_id!r}")
    if nivel not in politica.get("por_nivel", {}):
        raise ValueError(f"Nível não encontrado na política: {nivel!r}")

    camadas = (
        politica.get("todos", {}),
        politica["por_time"][time_id],
        politica["por_nivel"][nivel],
    )
    email = any(bool(c.get("email", False)) for c in camadas)
    times_github = _sem_repetir([t for c in camadas for t in c.get("times_github", [])])
    canais = _sem_repetir([ch for c in camadas for ch in c.get("canais", [])])
    papeis_nuvem = _sem_repetir([p for c in camadas for p in c.get("papeis_nuvem", [])])

    sensiveis_cfg = politica.get("sensiveis", {})
    sens_github_set = set(sensiveis_cfg.get("times_github", []))
    sens_canais_set = set(sensiveis_cfg.get("canais", []))
    sens_nuvem_set = set(sensiveis_cfg.get("papeis_nuvem", []))
    sens_email = bool(sensiveis_cfg.get("email", False))

    nao_sensiveis = BlocoAcessos(
        email=email and not sens_email,
        times_github=[t for t in times_github if t not in sens_github_set],
        canais=[ch for ch in canais if ch not in sens_canais_set],
        papeis_nuvem=[p for p in papeis_nuvem if p not in sens_nuvem_set],
    )
    sensiveis = BlocoAcessos(
        email=email and sens_email,
        times_github=[t for t in times_github if t in sens_github_set],
        canais=[ch for ch in canais if ch in sens_canais_set],
        papeis_nuvem=[p for p in papeis_nuvem if p in sens_nuvem_set],
    )
    return PlanoAdmissao(nao_sensiveis=nao_sensiveis, sensiveis=sensiveis)


def listar_todos_recursos_politica() -> dict[str, list[str]]:
    """Lista todos os times GitHub e canais de chat que aparecem em dados/politica.json.

    Usado no desligamento (Garantia 5) para garantir que nenhum acesso — inclusive sensível
    ou de outro time — fique para trás.
    """
    politica = carregar_politica()
    blocos: list[dict[str, Any]] = [
        politica.get("todos", {}),
        politica.get("sensiveis", {}),
        *politica.get("por_time", {}).values(),
        *politica.get("por_nivel", {}).values(),
    ]
    times_github = _sem_repetir([t for b in blocos for t in b.get("times_github", [])])
    canais = _sem_repetir([c for b in blocos for c in b.get("canais", [])])
    return {"times_github": times_github, "canais": canais}
