"""Modelos Pydantic compartilhados pela API, agente, politica e workflow."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class PedidoExtraido(BaseModel):
    """Saida estruturada produzida pelo agente interprete a partir do texto do RH."""

    tipo: Literal["admissao", "desligamento"] | None = Field(
        default=None,
        description="Tipo do pedido: 'admissao' ou 'desligamento'. Null se nao ficar claro.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo ou e-mail da pessoa citada no pedido. Null se nao informado.",
    )
    time: str | None = Field(
        default=None,
        description="ID ou nome do time citado (ex: risco, dados, plataforma, pagamentos). Null se nao informado.",
    )
    cargo: str | None = Field(
        default=None,
        description="ID ou nome do cargo citado (ex: engenheiro-de-software, analista-de-produto). Null se nao informado.",
    )
    nivel: str | None = Field(
        default=None,
        description="Nivel citado: junior, pleno ou senior. Null se nao informado.",
    )
    pergunta_sugerida: str | None = Field(
        default=None,
        description="Pergunta objetiva em portugues ao RH caso falte algum dado ou haja dado inexistente.",
    )


class PedidoEstruturado(BaseModel):
    """Pedido normalizado e validado contra o diretorio MCP."""

    tipo: Literal["admissao", "desligamento"] | None = None
    pessoa: str | None = None
    time: str | None = None
    cargo: str | None = None
    nivel: str | None = None


class GestorInfo(BaseModel):
    """Dados do gestor responsavel por aprovar acessos sensiveis."""

    id: str
    nome: str
    email: str


class AcessosResumo(BaseModel):
    """Resumo de acessos criados e revogados no pedido."""

    criados: list[str] = Field(default_factory=list)
    revogados: list[str] = Field(default_factory=list)


class PedidoResponse(BaseModel):
    """Contrato padrao retornado pelas rotas POST /pedidos, POST /pedidos/{id}/respostas e GET /pedidos/{id}."""

    pedido_id: str
    situacao: Literal["aguardando_resposta", "concluido", "falhou"]
    pendencia: dict[str, Any] | None = None
    pedido: dict[str, Any] | None = None
    acessos: AcessosResumo = Field(default_factory=AcessosResumo)


class CriarPedidoRequest(BaseModel):
    """Corpo de entrada para POST /pedidos."""

    texto: str = Field(min_length=1)


class ResponderPendenciaRequest(BaseModel):
    """Corpo de entrada para POST /pedidos/{pedido_id}/respostas."""

    pendencia_id: str = Field(min_length=1)
    resposta: dict[str, Any]


class TrilhaItem(BaseModel):
    """Entrada ordenada da trilha de auditoria retornada por GET /pedidos/{pedido_id}/trilha."""

    horario: str
    etapa: str
    detalhe: Any


class PlanoSistema(BaseModel):
    """Conjunto de recursos por sistema para provisionamento."""

    email: bool = False
    times_github: list[str] = Field(default_factory=list)
    canais: list[str] = Field(default_factory=list)
    papeis_nuvem: list[str] = Field(default_factory=list)

    def vazio(self) -> bool:
        return not (
            self.email
            or self.times_github
            or self.canais
            or self.papeis_nuvem
        )

    def descrever(self) -> list[str]:
        itens: list[str] = []
        if self.email:
            itens.append("email: conta")
        itens.extend(f"github: {t}" for t in self.times_github)
        itens.extend(f"chat: {c}" for c in self.canais)
        itens.extend(f"nuvem: {p}" for p in self.papeis_nuvem)
        return itens


class PlanoAdmissao(BaseModel):
    """Plano deterministico separado em acessos padrao e sensiveis."""

    padrao: PlanoSistema
    sensiveis: PlanoSistema

    @property
    def tem_sensiveis(self) -> bool:
        return not self.sensiveis.vazio()

    @property
    def descricao_sensiveis(self) -> list[str]:
        return self.sensiveis.descrever()
