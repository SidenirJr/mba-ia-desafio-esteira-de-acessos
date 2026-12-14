"""API HTTP da esteira de acessos da Nimbus construida com FastAPI e Google ADK 2."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from google.adk.apps import App, ResumabilityConfig
from google.adk.events._interrupts import index_open_interrupts
from google.adk.runners import Runner
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.genai import types

from esteira.auditoria import AuditoriaPlugin, RepositorioAuditoria
from esteira.config import (
    api_host,
    api_port,
    caminho_banco_sqlite,
    carregar_ambiente,
)
from esteira.modelos import (
    CriarPedidoRequest,
    PedidoResponse,
    ResponderPendenciaRequest,
    TrilhaItem,
)
from esteira.workflow import coletar_acessos_do_estado, criar_workflow_esteira

APP_NAME = "esteira_acessos"
USER_ID_PADRAO = "rh"


def _extrair_pendencia_aberta(session: Any) -> dict[str, Any] | None:
    """Extrai a pendencia humana mais recente ainda aberta nos eventos da sessao ADK."""
    events = getattr(session, "events", None) or []
    open_interrupts = index_open_interrupts(events)
    if not open_interrupts:
        return None

    open_ids = set(open_interrupts.keys())
    for event in reversed(events):
        get_function_calls = getattr(event, "get_function_calls", None)
        function_calls = get_function_calls() if callable(get_function_calls) else []
        for fc in reversed(function_calls or []):
            if (
                getattr(fc, "name", None) == "adk_request_input"
                and getattr(fc, "id", None) in open_ids
            ):
                args = getattr(fc, "args", None) or {}
                payload = args.get("payload") or {}
                if not isinstance(payload, dict):
                    payload = {}
                tipo = payload.get("tipo", "dado_faltante")
                mensagem = args.get("message") or ""
                pendencia: dict[str, Any] = {
                    "id": fc.id,
                    "tipo": tipo,
                    "mensagem": mensagem,
                }
                if tipo == "aprovacao":
                    pendencia["gestor"] = payload.get("gestor")
                    pendencia["acessos_sensiveis"] = payload.get(
                        "acessos_sensiveis",
                        [],
                    )
                return pendencia

    return None


def _montar_resposta_pedido(
    pedido_id: str,
    session: Any,
    *,
    falhou: bool = False,
) -> dict[str, Any]:
    """Monta o payload padrao de 5 campos do contrato da esteira a partir da sessao."""
    pendencia = None if falhou else _extrair_pendencia_aberta(session)
    state = (getattr(session, "state", None) or {}) if session is not None else {}

    acessos = coletar_acessos_do_estado(state)
    if hasattr(acessos, "model_dump") and callable(acessos.model_dump):
        acessos = acessos.model_dump()

    pedido = state.get("pedido")
    if hasattr(pedido, "model_dump") and callable(pedido.model_dump):
        pedido = pedido.model_dump()

    if falhou:
        situacao = "falhou"
    elif pendencia is not None:
        situacao = "aguardando_resposta"
    else:
        situacao = "concluido"

    return {
        "pedido_id": pedido_id,
        "situacao": situacao,
        "pendencia": pendencia,
        "pedido": pedido,
        "acessos": acessos,
    }


def _persistir_resposta(
    auditoria: RepositorioAuditoria,
    resposta: dict[str, Any],
) -> None:
    """Atualiza o resumo do pedido na tabela de metadados do SQLite."""
    auditoria.salvar_pedido(
        resposta["pedido_id"],
        situacao=resposta["situacao"],
        pendencia=resposta["pendencia"],
        pedido=resposta["pedido"],
        acessos=resposta["acessos"],
    )


def criar_app(
    *,
    db_path: Path | str | None = None,
    sistemas_url: str | None = None,
    mcp_url: str | None = None,
    model: Any | None = None,
    usar_mcp_no_agente: bool = True,
) -> FastAPI:
    """Factory que instancia a aplicacao FastAPI com Runner ADK e persistencia SQLite."""
    auditoria_db = Path(db_path) if db_path is not None else caminho_banco_sqlite()
    auditoria_db.parent.mkdir(parents=True, exist_ok=True)
    sessions_db = auditoria_db.with_name(
        f"{auditoria_db.stem}_sessions{auditoria_db.suffix}"
    )

    auditoria = RepositorioAuditoria(db_path=auditoria_db)
    workflow, mcp_toolset = criar_workflow_esteira(
        auditoria=auditoria,
        sistemas_url=sistemas_url,
        mcp_url=mcp_url,
        model=model,
        usar_mcp_no_agente=usar_mcp_no_agente,
    )
    adk_app = App(
        name=APP_NAME,
        root_agent=workflow,
        plugins=[AuditoriaPlugin(auditoria)],
        resumability_config=ResumabilityConfig(is_resumable=True),
    )
    session_service = SqliteSessionService(db_path=str(sessions_db))
    runner = Runner(app=adk_app, session_service=session_service)

    locks_pedidos: dict[str, asyncio.Lock] = {}

    def _obter_lock(pedido_id: str) -> asyncio.Lock:
        lock = locks_pedidos.get(pedido_id)
        if lock is None:
            lock = asyncio.Lock()
            locks_pedidos[pedido_id] = lock
        return lock

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        try:
            yield
        finally:
            if mcp_toolset is not None and hasattr(mcp_toolset, "close"):
                try:
                    await mcp_toolset.close()
                except Exception:
                    pass
            if hasattr(runner, "close"):
                try:
                    await runner.close()
                except Exception:
                    pass
            if hasattr(session_service, "close"):
                try:
                    await session_service.close()
                except Exception:
                    pass

    app = FastAPI(
        title="Esteira de Acessos — Nimbus",
        description="API de provisionamento e revogacao de acessos corporativos.",
        lifespan=lifespan,
    )
    app.state.auditoria = auditoria
    app.state.session_service = session_service
    app.state.runner = runner

    @app.post("/pedidos", status_code=201, response_model=PedidoResponse)
    async def criar_pedido(corpo: CriarPedidoRequest) -> dict[str, Any]:
        pedido_id = str(uuid.uuid4())
        await session_service.create_session(
            app_name=APP_NAME,
            user_id=USER_ID_PADRAO,
            session_id=pedido_id,
        )
        auditoria.salvar_pedido(
            pedido_id,
            situacao="aguardando_resposta",
            pendencia=None,
            pedido=None,
            acessos={"criados": [], "revogados": []},
        )

        mensagem = types.Content(
            role="user",
            parts=[types.Part(text=corpo.texto)],
        )

        try:
            async for _ in runner.run_async(
                user_id=USER_ID_PADRAO,
                session_id=pedido_id,
                new_message=mensagem,
            ):
                pass
        except Exception as exc:
            auditoria.registrar(pedido_id, "pedido_falhou", {"erro": str(exc)})
            sessao = await session_service.get_session(
                app_name=APP_NAME,
                user_id=USER_ID_PADRAO,
                session_id=pedido_id,
            )
            resposta = _montar_resposta_pedido(pedido_id, sessao, falhou=True)
            _persistir_resposta(auditoria, resposta)
            return resposta

        sessao = await session_service.get_session(
            app_name=APP_NAME,
            user_id=USER_ID_PADRAO,
            session_id=pedido_id,
        )
        resposta = _montar_resposta_pedido(pedido_id, sessao)
        _persistir_resposta(auditoria, resposta)
        return resposta

    @app.post(
        "/pedidos/{pedido_id}/respostas",
        status_code=200,
        response_model=PedidoResponse,
    )
    async def responder_pendencia(
        pedido_id: str,
        corpo: ResponderPendenciaRequest,
    ) -> dict[str, Any]:
        async with _obter_lock(pedido_id):
            sessao = await session_service.get_session(
                app_name=APP_NAME,
                user_id=USER_ID_PADRAO,
                session_id=pedido_id,
            )
            if sessao is None:
                if not auditoria.existe_pedido(pedido_id):
                    raise HTTPException(
                        status_code=404,
                        detail="Pedido não encontrado",
                    )
                raise HTTPException(
                    status_code=409,
                    detail="Não existe pendência aberta com esse id neste pedido",
                )

            meta = auditoria.obter_pedido(pedido_id)
            if meta is not None and meta.get("situacao") == "falhou":
                raise HTTPException(
                    status_code=409,
                    detail="Não existe pendência aberta com esse id neste pedido",
                )

            pendencia_aberta = _extrair_pendencia_aberta(sessao)
            if (
                pendencia_aberta is None
                or pendencia_aberta["id"] != corpo.pendencia_id
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Não existe pendência aberta com esse id neste pedido",
                )

            tipo_pendencia = pendencia_aberta["tipo"]
            if tipo_pendencia == "aprovacao":
                if "aprovado" not in corpo.resposta or not isinstance(
                    corpo.resposta["aprovado"],
                    bool,
                ):
                    raise HTTPException(
                        status_code=422,
                        detail="Pendência de aprovação exige o campo booleano 'aprovado'",
                    )
            elif tipo_pendencia == "dado_faltante":
                texto_resp = corpo.resposta.get("texto")
                if texto_resp is None or not str(texto_resp).strip():
                    raise HTTPException(
                        status_code=422,
                        detail="Pendência de dado faltante exige o campo 'texto'",
                    )

            mensagem_retomada = types.Content(
                role="user",
                parts=[
                    types.Part(
                        function_response=types.FunctionResponse(
                            id=corpo.pendencia_id,
                            name="adk_request_input",
                            response=corpo.resposta,
                        )
                    )
                ],
            )

            try:
                async for _ in runner.run_async(
                    user_id=USER_ID_PADRAO,
                    session_id=pedido_id,
                    new_message=mensagem_retomada,
                ):
                    pass
            except Exception as exc:
                auditoria.registrar(pedido_id, "pedido_falhou", {"erro": str(exc)})
                sessao_atualizada = await session_service.get_session(
                    app_name=APP_NAME,
                    user_id=USER_ID_PADRAO,
                    session_id=pedido_id,
                )
                resposta = _montar_resposta_pedido(
                    pedido_id,
                    sessao_atualizada,
                    falhou=True,
                )
                _persistir_resposta(auditoria, resposta)
                return resposta

            sessao_atualizada = await session_service.get_session(
                app_name=APP_NAME,
                user_id=USER_ID_PADRAO,
                session_id=pedido_id,
            )
            resposta = _montar_resposta_pedido(pedido_id, sessao_atualizada)
            _persistir_resposta(auditoria, resposta)
            return resposta

    @app.get("/pedidos/{pedido_id}", status_code=200, response_model=PedidoResponse)
    async def obter_pedido(pedido_id: str) -> dict[str, Any]:
        sessao = await session_service.get_session(
            app_name=APP_NAME,
            user_id=USER_ID_PADRAO,
            session_id=pedido_id,
        )
        if sessao is not None:
            meta = auditoria.obter_pedido(pedido_id)
            falhou = bool(meta is not None and meta.get("situacao") == "falhou")
            return _montar_resposta_pedido(pedido_id, sessao, falhou=falhou)

        meta = auditoria.obter_pedido(pedido_id)
        if meta is None:
            raise HTTPException(status_code=404, detail="Pedido não encontrado")
        return meta

    @app.get(
        "/pedidos/{pedido_id}/trilha",
        status_code=200,
        response_model=list[TrilhaItem],
    )
    async def obter_trilha(pedido_id: str) -> list[dict[str, Any]]:
        sessao = await session_service.get_session(
            app_name=APP_NAME,
            user_id=USER_ID_PADRAO,
            session_id=pedido_id,
        )
        if sessao is None and not auditoria.existe_pedido(pedido_id):
            raise HTTPException(status_code=404, detail="Pedido não encontrado")
        return auditoria.listar_trilha(pedido_id)

    return app


def main() -> None:
    """Ponto de entrada CLI `esteira-api`."""
    carregar_ambiente()
    porta = api_port()
    app = criar_app()
    print(f"Esteira de acessos da Nimbus em http://localhost:{porta}")
    uvicorn.run(app, host=api_host(), port=porta)


if __name__ == "__main__":
    main()
