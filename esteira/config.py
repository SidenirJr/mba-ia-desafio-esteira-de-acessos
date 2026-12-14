"""Configuracoes da esteira de acessos da Nimbus.

Carrega variaveis do arquivo `.env` (sem versionar segredos) e fornece
funcoes auxiliares para obter enderecos dos servicos externos, caminho
do banco SQLite e modelo Gemini configurado.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent
CAMINHO_POLITICA = RAIZ / "dados" / "politica.json"


def carregar_ambiente() -> None:
    """Carrega `.env` da raiz do projeto e harmoniza a chave da API Gemini."""
    load_dotenv(RAIZ / ".env", override=False)
    if not os.environ.get("GOOGLE_API_KEY") and os.environ.get("GEMINI_API_KEY"):
        os.environ["GOOGLE_API_KEY"] = os.environ["GEMINI_API_KEY"]


carregar_ambiente()


def nimbus_sistemas_url() -> str:
    return os.environ.get("NIMBUS_SISTEMAS_URL", "http://localhost:8100").rstrip("/")


def nimbus_mcp_url() -> str:
    return os.environ.get("NIMBUS_MCP_URL", "http://localhost:8765/mcp")


def modelo_gemini() -> str:
    return os.environ.get("ESTEIRA_MODELO", "gemini-2.5-flash")


def caminho_banco_sqlite() -> Path:
    caminho = Path(os.environ.get("ESTEIRA_DB_PATH", str(RAIZ / "var" / "esteira.db")))
    caminho.parent.mkdir(parents=True, exist_ok=True)
    return caminho


def api_host() -> str:
    return os.environ.get("ESTEIRA_HOST", "127.0.0.1")


def api_port() -> int:
    return int(os.environ.get("ESTEIRA_PORT", "8000"))
