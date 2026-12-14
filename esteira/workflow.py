"""Workflow principal da esteira de acessos construido com Google ADK 2.

Define o grafo completo de orquestracao para admissao e desligamento:
- Interpretacao do pedido em linguagem natural (LlmAgent + MCP)
- Validacao deterministica contra o diretorio MCP (com loop HITL para dados faltantes)
- Calculo deterministico de acessos via `dados/politica.json`
- Provisionamento paralelo dos 4 sistemas (com retry automatico via `RetryConfig`)
- Aprovacao humana (HITL) do gestor para acessos sensiveis em paralelo ao provisionamento padrao
- Revogacao paralela de todos os acessos no desligamento
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator, Mapping
from typing import Any

from google.adk.agents.context import Context
from google.adk.events import RequestInput
from google.adk.tools.mcp_tool.mcp_toolset import McpToolset
from google.adk.workflow import JoinNode, RetryConfig, START, Workflow, node
from google.genai import types
from pydantic import BaseModel

from esteira.agente import criar_agente_interprete
from esteira.auditoria import RepositorioAuditoria
from esteira.diretorio_client import validar_pedido_no_diretorio
from esteira.politica import (
    calcular_plano_admissao,
    gerar_email_corporativo,
    todos_recursos_desligamento,
)
from esteira.sistemas_client import (
    ClienteSistemasNimbus,
    ErroTransitorioSistema,
)

RETRY_SISTEMAS = RetryConfig(
    max_attempts=10,
    initial_delay=0.15,
    max_delay=1.5,
    backoff_factor=1.3,
    jitter=0.0,
    exceptions=[ErroTransitorioSistema],
)

CHAVES_CRIADOS: tuple[str, ...] = (
    "criados_email",
    "criados_github",
    "criados_chat",
    "criados_nuvem",
    "criados_email_sensivel",
    "criados_github_sensivel",
    "criados_chat_sensivel",
    "criados_nuvem_sensivel",
)

CHAVES_REVOGADOS: tuple[str, ...] = (
    "revogados_email",
    "revogados_github",
    "revogados_chat",
    "revogados_nuvem",
)


def _unir_chaves_estado(
    state: Mapping[str, Any],
    chaves: tuple[str, ...],
) -> list[str]:
    """Une listas de strings em `chaves` do estado preservando ordem e sem duplicatas."""
    vistos: set[str] = set()
    resultado: list[str] = []
    for chave in chaves:
        itens = state.get(chave)
        if not isinstance(itens, (list, tuple)):
            continue
        for item in itens:
            texto = str(item)
            if texto not in vistos:
                vistos.add(texto)
                resultado.append(texto)
    return resultado


def coletar_acessos_do_estado(state: Mapping[str, Any]) -> dict[str, list[str]]:
    """Coleta todos os acessos criados e revogados gravados pelos ramos paralelos."""
    return {
        "criados": _unir_chaves_estado(state, CHAVES_CRIADOS),
        "revogados": _unir_chaves_estado(state, CHAVES_REVOGADOS),
    }


def _extrair_texto_entrada(valor: Any) -> str:
    """Extrai texto legivel de `types.Content`, `dict`, `str` ou `None`."""
    if valor is None:
        return ""
    if isinstance(valor, str):
        return valor.strip()
    if isinstance(valor, types.Content) or hasattr(valor, "parts"):
        partes = [
            str(part.text).strip()
            for part in (getattr(valor, "parts", None) or [])
            if getattr(part, "text", None)
        ]
        return "\n".join(p for p in partes if p).strip()
    if isinstance(valor, Mapping):
        if "texto" in valor and valor["texto"] is not None:
            return str(valor["texto"]).strip()
        if "text" in valor and valor["text"] is not None:
            return str(valor["text"]).strip()
        if "parts" in valor and isinstance(valor["parts"], list):
            partes = [
                str(p["text"]).strip()
                for p in valor["parts"]
                if isinstance(p, Mapping) and p.get("text")
            ]
            if partes:
                return "\n".join(partes).strip()
        return json.dumps(dict(valor), ensure_ascii=False, default=str)
    return str(valor).strip()


def _converter_para_dict(valor: Any) -> dict[str, Any] | None:
    """Converte BaseModel, Mapping ou JSON textual em dicionario."""
    if valor is None:
        return None
    if isinstance(valor, BaseModel):
        return valor.model_dump()
    if isinstance(valor, Mapping):
        return dict(valor) if valor else None
    texto = _extrair_texto_entrada(valor)
    if not texto:
        return None
    try:
        decodificado = json.loads(texto)
    except json.JSONDecodeError:
        return None
    if isinstance(decodificado, dict):
        return decodificado
    return None


def _extrair_pedido_extraido(
    node_input: Any,
    state: Mapping[str, Any],
) -> dict[str, Any]:
    """Obtem o dicionario do pedido extraido a partir de `node_input` ou `ctx.state`."""
    do_input = _converter_para_dict(node_input)
    if do_input:
        return do_input
    do_estado = _converter_para_dict(state.get("pedido_extraido"))
    if do_estado:
        return do_estado
    return {}


def _tentativa_atual(ctx: Context) -> int:
    """Retorna o numero da tentativa corrente (>= 1) a partir do contexto ADK."""
    return max(1, int(getattr(ctx, "attempt_count", 1) or 1))


def criar_workflow_esteira(
    *,
    auditoria: RepositorioAuditoria,
    sistemas_url: str | None = None,
    mcp_url: str | None = None,
    model: Any | None = None,
    usar_mcp_no_agente: bool = True,
) -> tuple[Workflow, McpToolset]:
    """Constroi o grafo `Workflow` completo da esteira de acessos e o `McpToolset`."""

    def _pedido_id(ctx: Context) -> str:
        return str(ctx.session.id)

    def _criar_cliente(pedido_id: str) -> ClienteSistemasNimbus:
        def _registrar_chamada(
            sistema: str,
            operacao: str,
            recurso: str,
            status_http: int | None,
            resultado: str,
            tentativa: int,
        ) -> None:
            auditoria.registrar(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": sistema,
                    "operacao": operacao,
                    "recurso": recurso,
                    "status": status_http,
                    "resultado": resultado,
                    "tentativa": tentativa,
                },
            )

        return ClienteSistemasNimbus(
            base_url=sistemas_url,
            registrar_chamada=_registrar_chamada,
        )

    # ------------------------------------------------------------------
    # Etapa 1: Preparacao de contexto, interpretacao (LlmAgent) e validacao MCP
    # ------------------------------------------------------------------

    @node
    def preparar_contexto_interpretacao(
        ctx: Context,
        node_input: Any = None,
    ) -> str:
        texto = _extrair_texto_entrada(node_input)
        if not texto and not ctx.state.get("texto_original"):
            texto = _extrair_texto_entrada(getattr(ctx, "user_content", None))

        if not ctx.state.get("texto_original"):
            ctx.state["texto_original"] = texto
            ctx.state["historico_rh"] = []
            ctx.state["iteracao_interpretacao"] = 0

        iteracao = int(ctx.state.get("iteracao_interpretacao", 0)) + 1
        ctx.state["iteracao_interpretacao"] = iteracao

        historico = list(ctx.state.get("historico_rh") or [])
        texto_original = str(ctx.state["texto_original"])
        if not historico:
            return texto_original

        linhas = [
            "Extraia novamente o `PedidoExtraido` atualizado considerando todo o contexto abaixo.",
            "",
            f"Pedido original do RH:\n{texto_original}",
        ]

        pedido_parcial = ctx.state.get("pedido_parcial")
        if isinstance(pedido_parcial, Mapping) and any(
            v is not None for v in pedido_parcial.values()
        ):
            linhas.extend(
                [
                    "",
                    "Campos já validados até o momento:",
                    json.dumps(dict(pedido_parcial), ensure_ascii=False),
                ]
            )

        linhas.append("")
        linhas.append("Histórico de esclarecimentos com o RH:")
        for indice, item in enumerate(historico, start=1):
            pergunta = item.get("pergunta", "")
            resposta = item.get("resposta", "")
            linhas.append(f"{indice}. Pergunta enviada ao RH: {pergunta}")
            linhas.append(f"   Resposta do RH: {resposta}")

        linhas.extend(
            [
                "",
                "Consulte o diretório da Nimbus via MCP para validar os valores informados "
                "e retorne o `PedidoExtraido` completo e atualizado sem inventar campos ausentes.",
            ]
        )
        return "\n".join(linhas)

    interprete_pedido, toolset = criar_agente_interprete(
        mcp_url=mcp_url,
        model=model,
        usar_mcp=usar_mcp_no_agente,
    )

    @node
    async def validar_pedido_mcp(
        ctx: Context,
        node_input: Any = None,
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        extraido = _extrair_pedido_extraido(node_input, ctx.state)
        auditoria.registrar(pedido_id, "pedido_extraido", extraido)

        resultado = await validar_pedido_no_diretorio(
            extraido,
            parcial=ctx.state.get("pedido_parcial"),
            mcp_url=mcp_url,
        )
        auditoria.registrar(
            pedido_id,
            "validacao_diretorio",
            {
                "valido": resultado["valido"],
                "pedido": resultado["pedido"],
                "erros": resultado["erros"],
                "consultas_mcp": resultado["consultas_mcp"],
            },
        )

        ctx.state["pedido_parcial"] = resultado["pedido"]
        ctx.state["pedido"] = resultado["pedido"]

        if not resultado["valido"]:
            iid = f"dado-faltante-{ctx.state.get('iteracao_interpretacao', 1)}"
            pendencia = {
                "id": iid,
                "tipo": "dado_faltante",
                "mensagem": resultado["mensagem_pendencia"],
            }
            ctx.state["pendencia_ativa"] = pendencia
            auditoria.registrar(
                pedido_id,
                "pergunta_rh",
                {
                    "pendencia_id": iid,
                    "mensagem": resultado["mensagem_pendencia"],
                    "erros": resultado["erros"],
                },
            )
            ctx.route = "incompleto"
            return pendencia

        pedido_validado = resultado["pedido"]
        if pedido_validado["tipo"] == "admissao":
            email = gerar_email_corporativo(pedido_validado["pessoa"])
            ctx.state["email"] = email
            ctx.state["gestor"] = resultado["gestor"]
            ctx.state["pendencia_ativa"] = None
            ctx.route = "admissao"
            return {
                "pedido": pedido_validado,
                "email": email,
                "gestor": resultado["gestor"],
            }

        email = resultado["email"] or gerar_email_corporativo(
            pedido_validado["pessoa"]
        )
        ctx.state["email"] = email
        ctx.state["gestor"] = None
        ctx.state["pendencia_ativa"] = None
        ctx.route = "desligamento"
        return {
            "pedido": pedido_validado,
            "email": email,
        }

    @node(rerun_on_resume=True)
    async def solicitar_dado_faltante(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> AsyncGenerator[Any, None]:
        pedido_id = _pedido_id(ctx)
        iid = str(node_input["id"])
        mensagem = str(node_input["mensagem"])

        resp = ctx.resume_inputs.get(iid)
        if resp is None:
            yield RequestInput(
                interrupt_id=iid,
                message=mensagem,
                payload={"tipo": "dado_faltante"},
            )
            return

        texto_resp = (
            str(resp.get("texto", ""))
            if isinstance(resp, Mapping)
            else str(resp)
        )
        historico = list(ctx.state.get("historico_rh") or [])
        historico.append({"pergunta": mensagem, "resposta": texto_resp})
        ctx.state["historico_rh"] = historico
        ctx.state["pendencia_ativa"] = None
        auditoria.registrar(
            pedido_id,
            "resposta_rh",
            {"pendencia_id": iid, "resposta": texto_resp},
        )
        yield texto_resp

    # ------------------------------------------------------------------
    # Etapa 2: Fluxo de ADMISSAO (padrao + aprovacao sensiveis em paralelo)
    # ------------------------------------------------------------------

    @node
    def calcular_plano_admissao_no(
        ctx: Context,
        node_input: Any = None,
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        pedido = ctx.state["pedido"]
        email = ctx.state["email"]
        gestor = ctx.state["gestor"]

        plano = calcular_plano_admissao(pedido["time"], pedido["nivel"])
        padrao_dict = plano.padrao.model_dump()
        sensiveis_dict = plano.sensiveis.model_dump()

        ctx.state["plano_padrao"] = padrao_dict
        ctx.state["plano_sensiveis"] = sensiveis_dict
        ctx.state["tem_sensiveis"] = plano.tem_sensiveis
        ctx.state["descricao_sensiveis"] = plano.descricao_sensiveis

        auditoria.registrar(
            pedido_id,
            "politica_calculada",
            {
                "email": email,
                "padrao": padrao_dict,
                "sensiveis": sensiveis_dict,
            },
        )
        return {
            "email": email,
            "padrao": padrao_dict,
            "sensiveis": sensiveis_dict,
            "gestor": gestor,
            "tem_sensiveis": plano.tem_sensiveis,
            "descricao_sensiveis": plano.descricao_sensiveis,
        }

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_email(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email = node_input["email"]
        criados: list[str] = []
        if node_input["padrao"].get("email"):
            cliente = _criar_cliente(pedido_id)
            criados = await cliente.provisionar_email(
                email,
                tentativa=_tentativa_atual(ctx),
            )
        ctx.state["criados_email"] = criados
        return {"sistema": "email", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_github(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email = node_input["email"]
        times = list(node_input["padrao"].get("times_github") or [])
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_github(
            email,
            times,
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_github"] = criados
        return {"sistema": "github", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_chat(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email = node_input["email"]
        canais = list(node_input["padrao"].get("canais") or [])
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_chat(
            email,
            canais,
            pedido_id,
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_chat"] = criados
        return {"sistema": "chat", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_nuvem(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email = node_input["email"]
        papeis = list(node_input["padrao"].get("papeis_nuvem") or [])
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_nuvem(
            email,
            papeis,
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_nuvem"] = criados
        return {"sistema": "nuvem", "criados": criados}

    @node(rerun_on_resume=True)
    async def aguardar_aprovacao_sensiveis(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> AsyncGenerator[Any, None]:
        pedido_id = _pedido_id(ctx)
        if not node_input["tem_sensiveis"]:
            yield {
                "aprovado": None,
                "sem_sensiveis": True,
                "email": node_input["email"],
                "sensiveis": node_input["sensiveis"],
            }
            return

        iid = "aprovacao-sensiveis"
        resp = ctx.resume_inputs.get(iid)
        gestor = node_input["gestor"]
        descricao = list(node_input["descricao_sensiveis"])

        if resp is None:
            mensagem = (
                f"Aprovação necessária do(a) gestor(a) {gestor['nome']} ({gestor['email']}) "
                f"para conceder os acessos sensíveis: {', '.join(descricao)}."
            )
            payload = {
                "tipo": "aprovacao",
                "gestor": gestor,
                "acessos_sensiveis": descricao,
            }
            ctx.state["pendencia_ativa"] = {
                "id": iid,
                "tipo": "aprovacao",
                "mensagem": mensagem,
                "gestor": gestor,
                "acessos_sensiveis": descricao,
            }
            auditoria.registrar(
                pedido_id,
                "aprovacao_solicitada",
                {
                    "pendencia_id": iid,
                    "gestor": gestor,
                    "acessos_sensiveis": descricao,
                },
            )
            yield RequestInput(
                interrupt_id=iid,
                message=mensagem,
                payload=payload,
            )
            return

        aprovado = (
            bool(resp.get("aprovado"))
            if isinstance(resp, Mapping)
            else bool(resp)
        )
        ctx.state["pendencia_ativa"] = None
        ctx.state["aprovacao_sensiveis"] = aprovado
        auditoria.registrar(
            pedido_id,
            "decisao_gestor",
            {
                "pendencia_id": iid,
                "gestor": gestor,
                "aprovado": aprovado,
                "acessos_sensiveis": descricao,
            },
        )
        yield {
            "aprovado": aprovado,
            "sem_sensiveis": False,
            "email": node_input["email"],
            "sensiveis": node_input["sensiveis"],
        }

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_email_sensivel(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        if node_input.get("aprovado") is not True or not node_input["sensiveis"].get("email"):
            ctx.state["criados_email_sensivel"] = []
            return {"sistema": "email", "criados": []}

        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_email(
            node_input["email"],
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_email_sensivel"] = criados
        return {"sistema": "email", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_github_sensivel(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        times = list(node_input["sensiveis"].get("times_github") or [])
        if node_input.get("aprovado") is not True or not times:
            ctx.state["criados_github_sensivel"] = []
            return {"sistema": "github", "criados": []}

        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_github(
            node_input["email"],
            times,
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_github_sensivel"] = criados
        return {"sistema": "github", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_chat_sensivel(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        canais = list(node_input["sensiveis"].get("canais") or [])
        if node_input.get("aprovado") is not True or not canais:
            ctx.state["criados_chat_sensivel"] = []
            return {"sistema": "chat", "criados": []}

        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_chat(
            node_input["email"],
            canais,
            f"{pedido_id}-sensivel",
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_chat_sensivel"] = criados
        return {"sistema": "chat", "criados": criados}

    @node(retry_config=RETRY_SISTEMAS)
    async def provisionar_nuvem_sensivel(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        papeis = list(node_input["sensiveis"].get("papeis_nuvem") or [])
        if node_input.get("aprovado") is not True or not papeis:
            ctx.state["criados_nuvem_sensivel"] = []
            return {"sistema": "nuvem", "criados": []}

        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        criados = await cliente.provisionar_nuvem(
            node_input["email"],
            papeis,
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["criados_nuvem_sensivel"] = criados
        return {"sistema": "nuvem", "criados": criados}

    juncao_admissao = JoinNode(name="juncao_admissao")

    @node
    def concluir_admissao(
        ctx: Context,
        node_input: Any = None,
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        acessos = coletar_acessos_do_estado(ctx.state)
        ctx.state["situacao"] = "concluido"
        ctx.state["pendencia_ativa"] = None
        auditoria.registrar(
            pedido_id,
            "pedido_concluido",
            {
                "tipo": "admissao",
                "criados": acessos["criados"],
                "revogados": [],
            },
        )
        return {"situacao": "concluido", **acessos}

    # ------------------------------------------------------------------
    # Etapa 3: Fluxo de DESLIGAMENTO (revogacao paralela nos 4 sistemas)
    # ------------------------------------------------------------------

    @node
    def calcular_plano_desligamento_no(
        ctx: Context,
        node_input: Any = None,
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        email = ctx.state["email"]
        todos_times, todos_canais = todos_recursos_desligamento()
        auditoria.registrar(
            pedido_id,
            "politica_desligamento",
            {
                "email": email,
                "times_github": todos_times,
                "canais": todos_canais,
            },
        )
        return {
            "email": email,
            "times_github": todos_times,
            "canais": todos_canais,
        }

    @node(retry_config=RETRY_SISTEMAS)
    async def revogar_email(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        revogados = await cliente.revogar_email(
            node_input["email"],
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["revogados_email"] = revogados
        return {"sistema": "email", "revogados": revogados}

    @node(retry_config=RETRY_SISTEMAS)
    async def revogar_github(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        revogados = await cliente.revogar_github(
            node_input["email"],
            list(node_input.get("times_github") or []),
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["revogados_github"] = revogados
        return {"sistema": "github", "revogados": revogados}

    @node(retry_config=RETRY_SISTEMAS)
    async def revogar_chat(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        revogados = await cliente.revogar_chat(
            node_input["email"],
            list(node_input.get("canais") or []),
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["revogados_chat"] = revogados
        return {"sistema": "chat", "revogados": revogados}

    @node(retry_config=RETRY_SISTEMAS)
    async def revogar_nuvem(
        ctx: Context,
        node_input: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        cliente = _criar_cliente(pedido_id)
        revogados = await cliente.revogar_nuvem(
            node_input["email"],
            tentativa=_tentativa_atual(ctx),
        )
        ctx.state["revogados_nuvem"] = revogados
        return {"sistema": "nuvem", "revogados": revogados}

    juncao_desligamento = JoinNode(name="juncao_desligamento")

    @node
    def concluir_desligamento(
        ctx: Context,
        node_input: Any = None,
    ) -> dict[str, Any]:
        pedido_id = _pedido_id(ctx)
        acessos = coletar_acessos_do_estado(ctx.state)
        ctx.state["situacao"] = "concluido"
        ctx.state["pendencia_ativa"] = None
        auditoria.registrar(
            pedido_id,
            "pedido_concluido",
            {
                "tipo": "desligamento",
                "criados": [],
                "revogados": acessos["revogados"],
            },
        )
        return {"situacao": "concluido", **acessos}

    workflow = Workflow(
        name="esteira_acessos",
        edges=[
            (START, preparar_contexto_interpretacao, interprete_pedido, validar_pedido_mcp),
            (
                validar_pedido_mcp,
                {
                    "incompleto": solicitar_dado_faltante,
                    "admissao": calcular_plano_admissao_no,
                    "desligamento": calcular_plano_desligamento_no,
                },
            ),
            (solicitar_dado_faltante, preparar_contexto_interpretacao),
            (
                calcular_plano_admissao_no,
                (
                    provisionar_email,
                    provisionar_github,
                    provisionar_chat,
                    provisionar_nuvem,
                    aguardar_aprovacao_sensiveis,
                ),
            ),
            (
                aguardar_aprovacao_sensiveis,
                (
                    provisionar_email_sensivel,
                    provisionar_github_sensivel,
                    provisionar_chat_sensivel,
                    provisionar_nuvem_sensivel,
                ),
            ),
            (
                (
                    provisionar_email,
                    provisionar_github,
                    provisionar_chat,
                    provisionar_nuvem,
                    provisionar_email_sensivel,
                    provisionar_github_sensivel,
                    provisionar_chat_sensivel,
                    provisionar_nuvem_sensivel,
                ),
                juncao_admissao,
                concluir_admissao,
            ),
            (
                calcular_plano_desligamento_no,
                (revogar_email, revogar_github, revogar_chat, revogar_nuvem),
            ),
            (
                (revogar_email, revogar_github, revogar_chat, revogar_nuvem),
                juncao_desligamento,
                concluir_desligamento,
            ),
        ],
    )

    return workflow, toolset
