"""Configurações da esteira de acessos da Nimbus (via .env / variáveis de ambiente)."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent
load_dotenv(RAIZ / ".env")


def caminho_politica() -> Path:
    return Path(os.environ.get("NIMBUS_POLITICA_PATH", str(RAIZ / "dados" / "politica.json")))


def gemini_model() -> str:
    return os.environ.get("GEMINI_MODEL", "gemini-3.5-flash").strip() or "gemini-3.5-flash"


def nimbus_sistemas_url() -> str:
    return os.environ.get("NIMBUS_SISTEMAS_URL", "http://localhost:8100").rstrip("/")


def nimbus_diretorio_mcp_url() -> str:
    return os.environ.get("NIMBUS_DIRETORIO_MCP_URL", "http://localhost:8765/mcp").strip()


def esteira_db_path() -> Path:
    raw = os.environ.get("ESTEIRA_DB_PATH", "var/esteira.db")
    p = Path(raw)
    return p if p.is_absolute() else RAIZ / p


def adk_db_path() -> Path:
    raw = os.environ.get("ESTEIRA_ADK_DB_PATH", "var/adk_sessions.db")
    p = Path(raw)
    return p if p.is_absolute() else RAIZ / p


def api_host() -> str:
    return os.environ.get("API_HOST", "127.0.0.1")


def api_port() -> int:
    return int(os.environ.get("API_PORT", "8000"))
