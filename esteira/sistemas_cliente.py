"""Clientes HTTP idempotentes para os quatro sistemas simulados da Nimbus.

Garantia 3 (cada acesso acontece uma única vez, zero efeito duplicado):
- E-mail: POST /email/contas aceita 201 (criado) ou 409 (já existia).
- GitHub: PUT /github/times/{time}/membros/{email} é idempotente por natureza (200).
- Chat: POST /chat/canais/{canal}/membros usa sempre Idempotency-Key determinística por
  (pedido_id, canal, email), garantindo 200 (ja_existia) em qualquer retentativa após 503/504.
- Nuvem: NÃO possui Idempotency-Key; por isso fazemos check-before-write com
  GET /nuvem/papeis?email=... antes de TODO POST /nuvem/papeis. Se uma tentativa anterior
  sofreu grava_e_falha (504), o GET encontra o papel já gravado e evita o segundo POST.

Garantia 5 (desligamento não deixa sobra e não toca em terceiros):
- Cada remoção aceita 204/404, filtra estritamente pelo e-mail da pessoa e lança
  SistemaTransitorioError em 5xx/falha de rede para retentativa via RetryConfig do ADK.
"""

from __future__ import annotations

from typing import Any

import httpx

from esteira import armazenamento
from esteira.config import nimbus_sistemas_url

TIMEOUT_HTTP = 30.0
STATUS_TRANSITORIOS = {408, 429, 500, 502, 503, 504}


class SistemaTransitorioError(RuntimeError):
    """Erro transitório (503, 504, timeout ou rede) elegível para retentativa no ADK."""


async def _requisitar(
    client: httpx.AsyncClient,
    *,
    pedido_id: str,
    sistema: str,
    operacao: str,
    alvo: str,
    method: str,
    path: str,
    json_body: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    tentativa: int = 1,
) -> httpx.Response:
    url = f"{nimbus_sistemas_url()}{path}"
    try:
        resp = await client.request(
            method,
            url,
            json=json_body,
            params=params,
            headers=headers,
            timeout=TIMEOUT_HTTP,
        )
    except (httpx.TransportError, httpx.TimeoutException) as exc:
        armazenamento.registrar_trilha(
            pedido_id,
            f"sistema.{sistema}",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "tentativa": tentativa,
                "status": None,
                "resultado": "erro_transporte",
                "erro": str(exc),
            },
        )
        raise SistemaTransitorioError(
            f"Falha de transporte em {sistema}.{operacao} ({alvo}): {exc}"
        ) from exc

    if resp.status_code in STATUS_TRANSITORIOS:
        armazenamento.registrar_trilha(
            pedido_id,
            f"sistema.{sistema}",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "tentativa": tentativa,
                "status": resp.status_code,
                "resultado": "erro_transitorio",
            },
        )
        raise SistemaTransitorioError(
            f"{sistema}.{operacao} ({alvo}) respondeu HTTP {resp.status_code}"
        )

    return resp


# ---------------------------------------------------------------------------
# Provisionamento (admissão) — 100% idempotente
# ---------------------------------------------------------------------------


async def garantir_email(pedido_id: str, email: str, tentativa: int = 1) -> dict[str, str]:
    async with httpx.AsyncClient() as client:
        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="criar_conta",
            alvo=email,
            method="POST",
            path="/email/contas",
            json_body={"email": email},
            tentativa=tentativa,
        )
    if resp.status_code in (201, 409):
        resultado = "criado" if resp.status_code == 201 else "ja_existia"
        armazenamento.registrar_trilha(
            pedido_id,
            "sistema.email",
            {
                "sistema": "email",
                "operacao": "criar_conta",
                "alvo": email,
                "tentativa": tentativa,
                "status": resp.status_code,
                "resultado": resultado,
            },
        )
        return {"sistema": "email", "recurso": email}
    raise RuntimeError(f"Resposta inesperada ao criar e-mail {email}: HTTP {resp.status_code} {resp.text}")


async def garantir_github(pedido_id: str, time_gh: str, email: str, tentativa: int = 1) -> dict[str, str]:
    alvo = f"{time_gh}:{email}"
    async with httpx.AsyncClient() as client:
        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="github",
            operacao="adicionar_membro",
            alvo=alvo,
            method="PUT",
            path=f"/github/times/{time_gh}/membros/{email}",
            tentativa=tentativa,
        )
    if resp.status_code == 200:
        dados = resp.json()
        resultado = "ja_existia" if dados.get("ja_era_membro") else "criado"
        armazenamento.registrar_trilha(
            pedido_id,
            "sistema.github",
            {
                "sistema": "github",
                "operacao": "adicionar_membro",
                "alvo": alvo,
                "tentativa": tentativa,
                "status": resp.status_code,
                "resultado": resultado,
            },
        )
        return {"sistema": "github", "recurso": time_gh}
    raise RuntimeError(
        f"Resposta inesperada ao adicionar {email} ao time GitHub {time_gh}: HTTP {resp.status_code} {resp.text}"
    )


async def garantir_chat(pedido_id: str, canal: str, email: str, tentativa: int = 1) -> dict[str, str]:
    alvo = f"{canal}:{email}"
    chave_idempotencia = f"{pedido_id}:chat:{canal}:{email}"
    async with httpx.AsyncClient() as client:
        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="chat",
            operacao="adicionar_membro",
            alvo=alvo,
            method="POST",
            path=f"/chat/canais/{canal}/membros",
            json_body={"email": email},
            headers={"Idempotency-Key": chave_idempotencia},
            tentativa=tentativa,
        )
    if resp.status_code in (200, 201):
        resultado = "criado" if resp.status_code == 201 else "ja_existia"
        armazenamento.registrar_trilha(
            pedido_id,
            "sistema.chat",
            {
                "sistema": "chat",
                "operacao": "adicionar_membro",
                "alvo": alvo,
                "tentativa": tentativa,
                "idempotency_key": chave_idempotencia,
                "status": resp.status_code,
                "resultado": resultado,
            },
        )
        return {"sistema": "chat", "recurso": canal}
    raise RuntimeError(
        f"Resposta inesperada ao adicionar {email} ao canal {canal}: HTTP {resp.status_code} {resp.text}"
    )


async def garantir_nuvem(pedido_id: str, email: str, papel: str, tentativa: int = 1) -> dict[str, str]:
    """Check-before-write obrigatório na nuvem: evita duplicado inclusive após grava_e_falha (504)."""
    alvo = f"{email}:{papel}"
    async with httpx.AsyncClient() as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="listar_atribuicoes",
            alvo=email,
            method="GET",
            path="/nuvem/papeis",
            params={"email": email},
            tentativa=tentativa,
        )
        if consulta.status_code != 200:
            raise RuntimeError(
                f"Falha ao consultar papéis na nuvem para {email}: HTTP {consulta.status_code}"
            )
        existentes = consulta.json().get("atribuicoes", [])
        if any(a.get("email") == email and a.get("papel") == papel for a in existentes):
            armazenamento.registrar_trilha(
                pedido_id,
                "sistema.nuvem",
                {
                    "sistema": "nuvem",
                    "operacao": "atribuir_papel",
                    "alvo": alvo,
                    "tentativa": tentativa,
                    "status": 200,
                    "resultado": "ja_existia_verificado_por_leitura",
                },
            )
            return {"sistema": "nuvem", "recurso": papel}

        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="atribuir_papel",
            alvo=alvo,
            method="POST",
            path="/nuvem/papeis",
            json_body={"email": email, "papel": papel},
            tentativa=tentativa,
        )
    if resp.status_code == 201:
        armazenamento.registrar_trilha(
            pedido_id,
            "sistema.nuvem",
            {
                "sistema": "nuvem",
                "operacao": "atribuir_papel",
                "alvo": alvo,
                "tentativa": tentativa,
                "status": resp.status_code,
                "resultado": "criado",
            },
        )
        return {"sistema": "nuvem", "recurso": papel}
    raise RuntimeError(
        f"Resposta inesperada ao atribuir papel {papel} para {email}: HTTP {resp.status_code} {resp.text}"
    )


# ---------------------------------------------------------------------------
# Revogação (desligamento) — completa, idempotente e sem afetar terceiros
# ---------------------------------------------------------------------------


async def revogar_email(pedido_id: str, email: str, tentativa: int = 1) -> list[dict[str, str]]:
    async with httpx.AsyncClient() as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="listar_contas",
            alvo="*",
            method="GET",
            path="/email/contas",
            tentativa=tentativa,
        )
        if consulta.status_code != 200:
            raise RuntimeError(f"Falha ao listar contas de e-mail: HTTP {consulta.status_code}")
        if email not in consulta.json().get("contas", []):
            return []
        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="remover_conta",
            alvo=email,
            method="DELETE",
            path=f"/email/contas/{email}",
            tentativa=tentativa,
        )
    if resp.status_code in (204, 404):
        resultado = "removido" if resp.status_code == 204 else "nao_encontrado"
        armazenamento.registrar_trilha(
            pedido_id,
            "sistema.email",
            {
                "sistema": "email",
                "operacao": "remover_conta",
                "alvo": email,
                "tentativa": tentativa,
                "status": resp.status_code,
                "resultado": resultado,
            },
        )
        return [{"sistema": "email", "recurso": email}] if resp.status_code == 204 else []
    raise RuntimeError(f"Resposta inesperada ao remover e-mail {email}: HTTP {resp.status_code}")


async def revogar_github(
    pedido_id: str, times_github: list[str], email: str, tentativa: int = 1
) -> list[dict[str, str]]:
    revogados: list[dict[str, str]] = []
    async with httpx.AsyncClient() as client:
        for time_gh in times_github:
            # Verifica antes se a pessoa é membro para registrar revogação exata sem tocar terceiros
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="listar_membros",
                alvo=time_gh,
                method="GET",
                path=f"/github/times/{time_gh}/membros",
                tentativa=tentativa,
            )
            if consulta.status_code != 200:
                raise RuntimeError(
                    f"Falha ao listar membros do GitHub {time_gh}: HTTP {consulta.status_code}"
                )
            membros = consulta.json().get("membros", [])
            if email not in membros:
                continue
            alvo = f"{time_gh}:{email}"
            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="remover_membro",
                alvo=alvo,
                method="DELETE",
                path=f"/github/times/{time_gh}/membros/{email}",
                tentativa=tentativa,
            )
            if resp.status_code == 204:
                armazenamento.registrar_trilha(
                    pedido_id,
                    "sistema.github",
                    {
                        "sistema": "github",
                        "operacao": "remover_membro",
                        "alvo": alvo,
                        "tentativa": tentativa,
                        "status": 204,
                        "resultado": "removido",
                    },
                )
                revogados.append({"sistema": "github", "recurso": time_gh})
            else:
                raise RuntimeError(
                    f"Resposta inesperada ao remover {email} do GitHub {time_gh}: HTTP {resp.status_code}"
                )
    return revogados


async def revogar_chat(
    pedido_id: str, canais: list[str], email: str, tentativa: int = 1
) -> list[dict[str, str]]:
    revogados: list[dict[str, str]] = []
    async with httpx.AsyncClient() as client:
        for canal in canais:
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="listar_membros",
                alvo=canal,
                method="GET",
                path=f"/chat/canais/{canal}/membros",
                tentativa=tentativa,
            )
            if consulta.status_code != 200:
                raise RuntimeError(
                    f"Falha ao listar membros do chat {canal}: HTTP {consulta.status_code}"
                )
            registros = consulta.json().get("registros", [])
            if not any(r.get("email") == email for r in registros):
                continue
            alvo = f"{canal}:{email}"
            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="remover_membro",
                alvo=alvo,
                method="DELETE",
                path=f"/chat/canais/{canal}/membros/{email}",
                tentativa=tentativa,
            )
            if resp.status_code == 204:
                armazenamento.registrar_trilha(
                    pedido_id,
                    "sistema.chat",
                    {
                        "sistema": "chat",
                        "operacao": "remover_membro",
                        "alvo": alvo,
                        "tentativa": tentativa,
                        "status": 204,
                        "resultado": "removido",
                    },
                )
                revogados.append({"sistema": "chat", "recurso": canal})
            else:
                raise RuntimeError(
                    f"Resposta inesperada ao remover {email} do chat {canal}: HTTP {resp.status_code}"
                )
    return revogados


async def revogar_nuvem(pedido_id: str, email: str, tentativa: int = 1) -> list[dict[str, str]]:
    revogados: list[dict[str, str]] = []
    async with httpx.AsyncClient() as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="listar_atribuicoes",
            alvo=email,
            method="GET",
            path="/nuvem/papeis",
            params={"email": email},
            tentativa=tentativa,
        )
        if consulta.status_code != 200:
            raise RuntimeError(
                f"Falha ao listar atribuições na nuvem para {email}: HTTP {consulta.status_code}"
            )
        atribuicoes = [
            a for a in consulta.json().get("atribuicoes", []) if a.get("email") == email
        ]
        for atr in atribuicoes:
            atr_id = atr["id"]
            papel = atr["papel"]
            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="nuvem",
                operacao="remover_atribuicao",
                alvo=f"{atr_id} ({papel})",
                method="DELETE",
                path=f"/nuvem/papeis/{atr_id}",
                tentativa=tentativa,
            )
            if resp.status_code in (204, 404):
                resultado = "removido" if resp.status_code == 204 else "nao_encontrado"
                armazenamento.registrar_trilha(
                    pedido_id,
                    "sistema.nuvem",
                    {
                        "sistema": "nuvem",
                        "operacao": "remover_atribuicao",
                        "alvo": f"{atr_id} ({papel})",
                        "tentativa": tentativa,
                        "status": resp.status_code,
                        "resultado": resultado,
                    },
                )
                if resp.status_code == 204:
                    revogados.append({"sistema": "nuvem", "recurso": papel})
            else:
                raise RuntimeError(
                    f"Resposta inesperada ao remover atribuição {atr_id}: HTTP {resp.status_code}"
                )
    return revogados
