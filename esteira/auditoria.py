"""Persistencia de auditoria em SQLite e plugin de observabilidade para o ADK 2."""

from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from google.adk.plugins.base_plugin import BasePlugin

from esteira.config import caminho_banco_sqlite

if TYPE_CHECKING:
    from google.adk.agents.base_agent import BaseAgent
    from google.adk.agents.callback_context import CallbackContext
    from google.adk.agents.invocation_context import InvocationContext
    from google.adk.events.event import Event
    from google.adk.tools.base_tool import BaseTool
    from google.adk.tools.tool_context import ToolContext
    from google.genai import types


def agora_iso() -> str:
    """Retorna o horario atual em ISO-8601 com fuso horario e milissegundos."""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _normalizar_valor(valor: Any) -> Any:
    """Converte modelos Pydantic em dicionarios antes da serializacao JSON."""
    if hasattr(valor, "model_dump") and callable(valor.model_dump):
        return valor.model_dump()
    return valor


class RepositorioAuditoria:
    """Repositorio SQLite thread-safe para trilha de auditoria e metadados de pedidos."""

    def __init__(self, db_path: Path | str | None = None) -> None:
        self.db_path = Path(db_path) if db_path is not None else caminho_banco_sqlite()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._inicializar_banco()

    def _conectar(self) -> sqlite3.Connection:
        return sqlite3.connect(str(self.db_path), timeout=30.0)

    def _inicializar_banco(self) -> None:
        with self._lock, closing(self._conectar()) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            with conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS trilha_auditoria (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        pedido_id TEXT NOT NULL,
                        horario TEXT NOT NULL,
                        etapa TEXT NOT NULL,
                        detalhe_json TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_trilha_auditoria_pedido_id
                    ON trilha_auditoria (pedido_id, id)
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pedidos_meta (
                        pedido_id TEXT PRIMARY KEY,
                        situacao TEXT NOT NULL,
                        pendencia_json TEXT,
                        pedido_json TEXT,
                        acessos_json TEXT NOT NULL,
                        atualizado_em TEXT NOT NULL
                    )
                    """
                )

    def registrar(self, pedido_id: str, etapa: str, detalhe: Any) -> None:
        """Registra um evento ordenado na trilha de auditoria de um pedido."""
        horario = agora_iso()
        detalhe_json = json.dumps(
            _normalizar_valor(detalhe),
            ensure_ascii=False,
            default=str,
        )
        with self._lock, closing(self._conectar()) as conn:
            with conn:
                conn.execute(
                    """
                    INSERT INTO trilha_auditoria (pedido_id, horario, etapa, detalhe_json)
                    VALUES (?, ?, ?, ?)
                    """,
                    (pedido_id, horario, etapa, detalhe_json),
                )

    def listar_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        """Retorna todas as entradas da trilha de um pedido ordenadas por id ASC."""
        with self._lock, closing(self._conectar()) as conn:
            rows = conn.execute(
                """
                SELECT horario, etapa, detalhe_json
                FROM trilha_auditoria
                WHERE pedido_id = ?
                ORDER BY id ASC
                """,
                (pedido_id,),
            ).fetchall()
        return [
            {
                "horario": row[0],
                "etapa": row[1],
                "detalhe": json.loads(row[2]),
            }
            for row in rows
        ]

    def salvar_pedido(
        self,
        pedido_id: str,
        *,
        situacao: str,
        pendencia: dict[str, Any] | None,
        pedido: dict[str, Any] | None,
        acessos: dict[str, list[str]],
    ) -> None:
        """Persiste ou atualiza o estado resumido de um pedido."""
        pendencia_json = (
            json.dumps(_normalizar_valor(pendencia), ensure_ascii=False, default=str)
            if pendencia is not None
            else None
        )
        pedido_json = (
            json.dumps(_normalizar_valor(pedido), ensure_ascii=False, default=str)
            if pedido is not None
            else None
        )
        acessos_json = json.dumps(
            _normalizar_valor(acessos),
            ensure_ascii=False,
            default=str,
        )
        atualizado_em = agora_iso()

        with self._lock, closing(self._conectar()) as conn:
            with conn:
                conn.execute(
                    """
                    INSERT INTO pedidos_meta (
                        pedido_id,
                        situacao,
                        pendencia_json,
                        pedido_json,
                        acessos_json,
                        atualizado_em
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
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
                        pendencia_json,
                        pedido_json,
                        acessos_json,
                        atualizado_em,
                    ),
                )

    def obter_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        """Recupera os 5 campos do contrato de um pedido ou None se nao existir."""
        with self._lock, closing(self._conectar()) as conn:
            row = conn.execute(
                """
                SELECT pedido_id, situacao, pendencia_json, pedido_json, acessos_json
                FROM pedidos_meta
                WHERE pedido_id = ?
                """,
                (pedido_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "pedido_id": row[0],
            "situacao": row[1],
            "pendencia": json.loads(row[2]) if row[2] is not None else None,
            "pedido": json.loads(row[3]) if row[3] is not None else None,
            "acessos": json.loads(row[4]),
        }

    def existe_pedido(self, pedido_id: str) -> bool:
        """Verifica se o pedido ja foi persistido em `pedidos_meta`."""
        with self._lock, closing(self._conectar()) as conn:
            row = conn.execute(
                "SELECT 1 FROM pedidos_meta WHERE pedido_id = ?",
                (pedido_id,),
            ).fetchone()
        return row is not None


class AuditoriaPlugin(BasePlugin):
    """Plugin do Google ADK que grava automaticamente eventos na trilha de auditoria."""

    def __init__(self, repositorio: RepositorioAuditoria) -> None:
        super().__init__(name="auditoria_esteira")
        self.repositorio = repositorio

    def _pedido_id(self, ctx: Any) -> str | None:
        """Extrai o `session.id` de InvocationContext, CallbackContext ou ToolContext."""
        if ctx is None:
            return None
        session = None
        try:
            session = getattr(ctx, "session", None)
        except AttributeError:
            session = None
        if session is None:
            inv_ctx = getattr(ctx, "_invocation_context", None)
            if inv_ctx is not None:
                session = getattr(inv_ctx, "session", None)
        session_id = getattr(session, "id", None) if session is not None else None
        return str(session_id) if session_id else None

    async def on_user_message_callback(
        self,
        *,
        invocation_context: InvocationContext,
        user_message: types.Content,
    ) -> types.Content | None:
        pedido_id = self._pedido_id(invocation_context)
        if not pedido_id or user_message is None:
            return None

        for part in getattr(user_message, "parts", None) or []:
            texto = getattr(part, "text", None)
            if texto:
                self.repositorio.registrar(
                    pedido_id,
                    "pedido_recebido",
                    {"texto": texto},
                )
            fr = getattr(part, "function_response", None)
            if fr is not None:
                self.repositorio.registrar(
                    pedido_id,
                    "resposta_humana_recebida",
                    {
                        "pendencia_id": getattr(fr, "id", None),
                        "resposta": getattr(fr, "response", None),
                    },
                )
        return None

    async def after_tool_callback(
        self,
        *,
        tool: BaseTool,
        tool_args: dict[str, Any],
        tool_context: ToolContext,
        result: dict[str, Any],
    ) -> dict[str, Any] | None:
        pedido_id = self._pedido_id(tool_context)
        if pedido_id:
            self.repositorio.registrar(
                pedido_id,
                "ferramenta_mcp",
                {
                    "ferramenta": getattr(tool, "name", str(tool)),
                    "argumentos": tool_args,
                    "resultado": result,
                },
            )
        return None

    async def after_agent_callback(
        self,
        *,
        agent: BaseAgent,
        callback_context: CallbackContext,
    ) -> types.Content | None:
        pedido_id = self._pedido_id(callback_context)
        if not pedido_id:
            return None

        state = getattr(callback_context, "state", None)
        pedido_extraido = state.get("pedido_extraido") if state is not None else None
        if pedido_extraido is not None:
            self.repositorio.registrar(
                pedido_id,
                "agente_interprete_concluido",
                {
                    "agente": getattr(agent, "name", str(agent)),
                    "pedido_extraido": _normalizar_valor(pedido_extraido),
                },
            )
        return None

    async def on_event_callback(
        self,
        *,
        invocation_context: InvocationContext,
        event: Event,
    ) -> Event | None:
        pedido_id = self._pedido_id(invocation_context)
        if not pedido_id or event is None:
            return None

        get_function_calls = getattr(event, "get_function_calls", None)
        function_calls = get_function_calls() if callable(get_function_calls) else []
        for fc in function_calls or []:
            if getattr(fc, "name", None) == "adk_request_input":
                args = getattr(fc, "args", None) or {}
                self.repositorio.registrar(
                    pedido_id,
                    "pendencia_emitida",
                    {
                        "pendencia_id": getattr(fc, "id", None),
                        "mensagem": args.get("message"),
                        "payload": args.get("payload"),
                    },
                )
        return None
