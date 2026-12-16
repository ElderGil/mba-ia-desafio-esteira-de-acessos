"""Persistência SQLite dos pedidos e da trilha de auditoria (sobrevive a reinício da API)."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

from esteira.config import esteira_db_path


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _conectar() -> sqlite3.Connection:
    caminho = esteira_db_path()
    caminho.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(caminho), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def inicializar_banco() -> None:
    with _conectar() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS pedidos (
                pedido_id TEXT PRIMARY KEY,
                situacao TEXT NOT NULL,
                pendencia_json TEXT,
                pedido_json TEXT,
                acessos_json TEXT NOT NULL,
                criado_em TEXT NOT NULL,
                atualizado_em TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS trilha (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pedido_id TEXT NOT NULL,
                horario TEXT NOT NULL,
                etapa TEXT NOT NULL,
                detalhe_json TEXT NOT NULL,
                dedup_key TEXT UNIQUE
            );

            CREATE INDEX IF NOT EXISTS idx_trilha_pedido ON trilha(pedido_id, id);
            """
        )


def salvar_pedido(
    *,
    pedido_id: str,
    situacao: str,
    pendencia: dict[str, Any] | None,
    pedido: dict[str, Any] | None,
    acessos: dict[str, list[dict[str, str]]],
) -> None:
    agora = agora_iso()
    with _conectar() as conn:
        conn.execute(
            """
            INSERT INTO pedidos (pedido_id, situacao, pendencia_json, pedido_json, acessos_json, criado_em, atualizado_em)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(pedido_id) DO UPDATE SET
                situacao = excluded.situacao,
                pendencia_json = excluded.pendencia_json,
                pedido_json = excluded.pedido_json,
                acessos_json = excluded.acessos_json,
                atualizado_em = excluded.atualizado_em
            """,
            (
                pedido_id,
                situacao,
                json.dumps(pendencia, ensure_ascii=False) if pendencia is not None else None,
                json.dumps(pedido, ensure_ascii=False) if pedido is not None else None,
                json.dumps(acessos, ensure_ascii=False),
                agora,
                agora,
            ),
        )


def obter_pedido(pedido_id: str) -> dict[str, Any] | None:
    with _conectar() as conn:
        row = conn.execute(
            "SELECT pedido_id, situacao, pendencia_json, pedido_json, acessos_json FROM pedidos WHERE pedido_id = ?",
            (pedido_id,),
        ).fetchone()
    if row is None:
        return None
    return {
        "pedido_id": row["pedido_id"],
        "situacao": row["situacao"],
        "pendencia": json.loads(row["pendencia_json"]) if row["pendencia_json"] else None,
        "pedido": json.loads(row["pedido_json"]) if row["pedido_json"] else None,
        "acessos": json.loads(row["acessos_json"]),
    }


def registrar_trilha(
    pedido_id: str,
    etapa: str,
    detalhe: Any,
    *,
    dedup_key: str | None = None,
) -> None:
    with _conectar() as conn:
        conn.execute(
            """
            INSERT OR IGNORE INTO trilha (pedido_id, horario, etapa, detalhe_json, dedup_key)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                pedido_id,
                agora_iso(),
                etapa,
                json.dumps(detalhe, ensure_ascii=False),
                dedup_key,
            ),
        )


def obter_trilha(pedido_id: str) -> list[dict[str, Any]]:
    with _conectar() as conn:
        rows = conn.execute(
            "SELECT horario, etapa, detalhe_json FROM trilha WHERE pedido_id = ? ORDER BY id ASC",
            (pedido_id,),
        ).fetchall()
    return [
        {
            "horario": row["horario"],
            "etapa": row["etapa"],
            "detalhe": json.loads(row["detalhe_json"]),
        }
        for row in rows
    ]
