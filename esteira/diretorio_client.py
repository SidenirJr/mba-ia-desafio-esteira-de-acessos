"""Cliente MCP e validacao deterministica contra o diretorio da Nimbus.

Toda consulta ao diretorio passa exclusivamente pelo servidor MCP
Streamable HTTP (padrao: `http://localhost:8765/mcp`).
"""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from esteira.config import nimbus_mcp_url

_PREPOSICOES_PT = frozenset({"de", "da", "do", "das", "dos"})
_PREFIXOS_TIME_RE = re.compile(
    r"^(?:(?:o\s+|a\s+)?(?:time|equipe|area|squad|setor)(?:\s+(?:de|da|do|das|dos))?\s+)",
    re.IGNORECASE,
)


def normalizar_texto(texto: str) -> str:
    """Normaliza texto: NFKD sem acentos, minusculas, strip e espacos/hifens colapsados."""
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    sem_acentos = "".join(c for c in decomposto if not unicodedata.combining(c))
    colapsado = re.sub(r"[\s\-_/]+", " ", sem_acentos)
    return colapsado.strip()


def _limpar_campo(valor: Any) -> str | None:
    """Limpa um valor textual extraido, convertendo vazios ou marcadores nulos em None."""
    if valor is None:
        return None
    if not isinstance(valor, str):
        valor = str(valor)
    limpo = valor.strip()
    if not limpo or limpo.casefold() in {"null", "none", "n/a", "nao informado", "não informado"}:
        return None
    return limpo


def _raiz_token_pt(token: str) -> str:
    """Reduz flexoes simples de genero em portugues para comparacao de cargos e niveis."""
    if len(token) <= 3:
        return token
    if token.endswith("ora"):
        return token[:-1]  # ex: desenvolvedora -> desenvolvedor
    if token.endswith(("a", "o")):
        return token[:-1]  # ex: engenheira/engenheiro -> engenheir, plena/pleno -> plen
    return token


def _tokens_flexiveis(texto: str, ignorar_preposicoes: bool = False) -> tuple[str, ...]:
    tokens = normalizar_texto(texto).split()
    if ignorar_preposicoes:
        tokens = [t for t in tokens if t not in _PREPOSICOES_PT]
    return tuple(_raiz_token_pt(t) for t in tokens)


def _extrair_id_e_rotulos(item: Any) -> tuple[str, list[str]]:
    """Extrai o identificador canonico e os rotulos comparaveis de um item vindo do MCP."""
    if isinstance(item, dict):
        item_id = str(item.get("id") or item.get("nome") or "")
        rotulos: list[str] = []
        if item.get("id"):
            rotulos.append(str(item["id"]))
        if item.get("nome"):
            rotulos.append(str(item["nome"]))
        return item_id, rotulos
    valor = str(item)
    return valor, [valor]


def _formatar_opcoes_mcp(itens: list[Any]) -> str:
    """Formata opcoes vindas do MCP para exibicao clara ao RH."""
    nomes: list[str] = []
    for item in itens:
        if isinstance(item, dict):
            nomes.append(str(item.get("nome") or item.get("id") or ""))
        else:
            nomes.append(str(item))
    return ", ".join(n for n in nomes if n)


def _casar_item_mcp(valor_informado: str, itens_mcp: list[Any]) -> str | None:
    """Casa um valor informado pelo RH com a lista retornada pelo MCP sem chutar.

    Tenta em ordem:
    1. Igualdade exata apos `normalizar_texto`.
    2. Igualdade por tokens com flexao simples de genero em portugues.
    3. Igualdade por tokens sem preposicoes (apenas se houver 2+ tokens e casamento unico).
    """
    alvo_norm = normalizar_texto(valor_informado)
    if not alvo_norm:
        return None

    # 1. Igualdade exata normalizada
    for item in itens_mcp:
        item_id, rotulos = _extrair_id_e_rotulos(item)
        for rotulo in rotulos:
            if alvo_norm == normalizar_texto(rotulo):
                return item_id

    # 2. Igualdade flexivel de genero por sequencia de tokens
    alvo_tokens = _tokens_flexiveis(valor_informado, ignorar_preposicoes=False)
    correspondencias: list[str] = []
    for item in itens_mcp:
        item_id, rotulos = _extrair_id_e_rotulos(item)
        if any(alvo_tokens == _tokens_flexiveis(r, ignorar_preposicoes=False) for r in rotulos):
            correspondencias.append(item_id)
    if len(correspondencias) == 1:
        return correspondencias[0]

    # 3. Igualdade ignorando preposicoes (ex: "engenheira software" -> "engenheiro-de-software")
    alvo_sem_prep = _tokens_flexiveis(valor_informado, ignorar_preposicoes=True)
    if len(alvo_sem_prep) >= 2:
        correspondencias_sem_prep: list[str] = []
        for item in itens_mcp:
            item_id, rotulos = _extrair_id_e_rotulos(item)
            if any(
                alvo_sem_prep == _tokens_flexiveis(r, ignorar_preposicoes=True)
                for r in rotulos
            ):
                correspondencias_sem_prep.append(item_id)
        if len(correspondencias_sem_prep) == 1:
            return correspondencias_sem_prep[0]

    return None


def _remover_prefixo_time(texto: str) -> str:
    """Remove prefixos como 'time de ', 'equipe de ', 'time ' preservando o nome do time."""
    normalizado = normalizar_texto(texto)
    sem_prefixo = _PREFIXOS_TIME_RE.sub("", normalizado).strip()
    return sem_prefixo


def _extrair_payload_mcp(result: Any) -> dict[str, Any]:
    """Extrai o dicionario JSON do CallToolResult devolvido pelo servidor MCP."""
    if getattr(result, "isError", False):
        mensagens = [
            getattr(bloco, "text", str(bloco))
            for bloco in (getattr(result, "content", None) or [])
        ]
        raise RuntimeError(
            f"Erro retornado pelo servidor MCP do diretorio: {' '.join(mensagens)}"
        )

    structured = getattr(result, "structuredContent", None)
    if isinstance(structured, dict):
        if "result" in structured and len(structured) == 1 and isinstance(structured["result"], dict):
            return structured["result"]
        return structured

    for bloco in getattr(result, "content", None) or []:
        texto = getattr(bloco, "text", None)
        if not texto:
            continue
        try:
            dados = json.loads(texto)
        except json.JSONDecodeError:
            continue
        if isinstance(dados, dict):
            return dados
        return {"resultado": dados}

    return {}


class ClienteDiretorioMCP:
    """Cliente assincrono para consultar o servidor MCP do diretorio da Nimbus."""

    def __init__(self, mcp_url: str | None = None) -> None:
        self.mcp_url = mcp_url or nimbus_mcp_url()

    async def _chamar_ferramenta(
        self,
        nome: str,
        argumentos: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Abre sessao Streamable HTTP no servidor MCP, chama a ferramenta e retorna o JSON."""
        async with streamable_http_client(self.mcp_url) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                result = await session.call_tool(nome, argumentos or {})
        return _extrair_payload_mcp(result)

    async def listar_times(self) -> dict[str, Any]:
        """Lista os times cadastrados no diretorio da Nimbus."""
        return await self._chamar_ferramenta("listar_times", {})

    async def consultar_time(self, nome_ou_id: str) -> dict[str, Any]:
        """Consulta um time especifico pelo nome ou identificador."""
        return await self._chamar_ferramenta("consultar_time", {"nome_ou_id": nome_ou_id})

    async def listar_cargos(self) -> dict[str, Any]:
        """Lista os cargos e niveis validos cadastrados no diretorio da Nimbus."""
        return await self._chamar_ferramenta("listar_cargos", {})

    async def consultar_colaborador(self, nome_ou_email: str) -> dict[str, Any]:
        """Consulta um colaborador ativo pelo nome completo ou e-mail."""
        return await self._chamar_ferramenta(
            "consultar_colaborador",
            {"nome_ou_email": nome_ou_email},
        )


def _normalizar_tipo(valor: str | None) -> str | None:
    if not valor:
        return None
    norm = normalizar_texto(valor)
    if norm == "admissao":
        return "admissao"
    if norm == "desligamento":
        return "desligamento"
    return None


def _montar_mensagem_pendencia_admissao(
    pessoa: str,
    *,
    time_invalido: str | None,
    times_disponiveis: list[Any],
    cargo_invalido: str | None,
    cargos_disponiveis: list[Any],
    nivel_invalido: str | None,
    niveis_disponiveis: list[Any],
    faltantes: list[str],
) -> str:
    partes: list[str] = []

    if time_invalido:
        lista_times = _formatar_opcoes_mcp(times_disponiveis)
        if lista_times:
            partes.append(
                f"O time '{time_invalido}' não existe no diretório da Nimbus. "
                f"Times disponíveis: {lista_times}. Qual é o time correto de {pessoa}?"
            )
        else:
            partes.append(
                f"O time '{time_invalido}' não existe no diretório da Nimbus. "
                f"Qual é o time correto de {pessoa}?"
            )

    if cargo_invalido:
        lista_cargos = _formatar_opcoes_mcp(cargos_disponiveis)
        if lista_cargos:
            partes.append(
                f"O cargo '{cargo_invalido}' não existe no diretório da Nimbus. "
                f"Cargos disponíveis: {lista_cargos}. Qual é o cargo correto de {pessoa}?"
            )
        else:
            partes.append(
                f"O cargo '{cargo_invalido}' não existe no diretório da Nimbus. "
                f"Qual é o cargo correto de {pessoa}?"
            )

    if nivel_invalido:
        lista_niveis = _formatar_opcoes_mcp(niveis_disponiveis)
        if lista_niveis:
            partes.append(
                f"O nível '{nivel_invalido}' não existe no diretório da Nimbus. "
                f"Níveis disponíveis: {lista_niveis}. Qual é o nível correto de {pessoa}?"
            )
        else:
            partes.append(
                f"O nível '{nivel_invalido}' não existe no diretório da Nimbus. "
                f"Qual é o nível correto de {pessoa}?"
            )

    if faltantes:
        if not partes and len(faltantes) == 1:
            campo = faltantes[0]
            if campo == "time":
                return f"Qual é o time de {pessoa}?"
            if campo == "cargo":
                return f"Qual é o cargo de {pessoa}?"
            if campo == "nivel":
                return f"Qual é o nível de {pessoa}?"

        rotulos = {"time": "time", "cargo": "cargo", "nivel": "nível"}
        nomes_faltantes = [rotulos[c] for c in faltantes]
        if len(nomes_faltantes) == 1:
            resumo = nomes_faltantes[0]
        else:
            resumo = ", ".join(nomes_faltantes[:-1]) + f" e {nomes_faltantes[-1]}"

        if partes:
            partes.append(f"Informe também {resumo} de {pessoa}.")
        else:
            partes.append(f"Para continuar a admissão de {pessoa}, informe {resumo}.")

    return " ".join(partes)


async def validar_pedido_no_diretorio(
    extraido: dict[str, Any],
    parcial: dict[str, Any] | None = None,
    mcp_url: str | None = None,
    *,
    cliente: ClienteDiretorioMCP | None = None,
) -> dict[str, Any]:
    """Valida deterministicamente os campos do pedido contra o diretorio da Nimbus via MCP.

    Combina os campos ja validados em `parcial` com os novos campos nao-nulos de
    `extraido`, consulta o servidor MCP para conferir colaborador (no desligamento)
    ou time, cargo e nivel (na admissao), e nunca inventa nem chuta valores.
    """
    dados_extraidos: dict[str, Any] = (
        extraido.model_dump() if hasattr(extraido, "model_dump") else dict(extraido or {})
    )

    combinado: dict[str, str | None] = {
        "tipo": None,
        "pessoa": None,
        "time": None,
        "cargo": None,
        "nivel": None,
    }
    if parcial:
        for campo in combinado:
            combinado[campo] = _limpar_campo(parcial.get(campo))

    for campo in combinado:
        novo_valor = _limpar_campo(dados_extraidos.get(campo))
        if novo_valor is not None:
            combinado[campo] = novo_valor

    consultas_mcp: list[dict[str, Any]] = []
    client = cliente or ClienteDiretorioMCP(mcp_url=mcp_url)

    tipo_informado = combinado["tipo"]
    tipo_validado = _normalizar_tipo(tipo_informado)
    pessoa_limpa = combinado["pessoa"]

    if tipo_validado is None:
        return {
            "valido": False,
            "pedido": {
                "tipo": None,
                "pessoa": pessoa_limpa,
                "time": combinado["time"],
                "cargo": combinado["cargo"],
                "nivel": combinado["nivel"],
            },
            "gestor": None,
            "email": None,
            "mensagem_pendencia": (
                "Não ficou claro se o pedido é de admissão ou de desligamento. "
                "Por favor, informe se trata de uma admissão ou de um desligamento."
            ),
            "erros": ["tipo_ausente_ou_invalido"],
            "consultas_mcp": consultas_mcp,
        }

    if not pessoa_limpa:
        mensagem_pessoa = (
            "Qual é o nome completo ou o e-mail do colaborador que será desligado?"
            if tipo_validado == "desligamento"
            else "Qual é o nome completo da pessoa que será admitida?"
        )
        return {
            "valido": False,
            "pedido": {
                "tipo": tipo_validado,
                "pessoa": None,
                "time": combinado["time"],
                "cargo": combinado["cargo"],
                "nivel": combinado["nivel"],
            },
            "gestor": None,
            "email": None,
            "mensagem_pendencia": mensagem_pessoa,
            "erros": ["pessoa_ausente"],
            "consultas_mcp": consultas_mcp,
        }

    if tipo_validado == "desligamento":
        res_colab = await client.consultar_colaborador(pessoa_limpa)
        consultas_mcp.append(
            {
                "ferramenta": "consultar_colaborador",
                "argumentos": {"nome_ou_email": pessoa_limpa},
                "resultado": res_colab,
            }
        )
        if not res_colab.get("encontrado"):
            return {
                "valido": False,
                "pedido": {
                    "tipo": "desligamento",
                    "pessoa": None,
                    "time": None,
                    "cargo": None,
                    "nivel": None,
                },
                "gestor": None,
                "email": None,
                "mensagem_pendencia": (
                    f"Não encontrei '{pessoa_limpa}' no diretório da Nimbus. "
                    "Por favor, informe o nome completo ou o e-mail válido do colaborador."
                ),
                "erros": [f"colaborador_nao_encontrado:{pessoa_limpa}"],
                "consultas_mcp": consultas_mcp,
            }

        return {
            "valido": True,
            "pedido": {
                "tipo": "desligamento",
                "pessoa": res_colab["nome"],
                "time": res_colab.get("time"),
                "cargo": res_colab.get("cargo"),
                "nivel": res_colab.get("nivel"),
            },
            "gestor": None,
            "email": res_colab["email"],
            "mensagem_pendencia": None,
            "erros": [],
            "consultas_mcp": consultas_mcp,
        }

    # Fluxo de admissao: validar cargo, nivel e time via MCP
    erros: list[str] = []
    faltantes: list[str] = []

    res_cargos = await client.listar_cargos()
    consultas_mcp.append(
        {
            "ferramenta": "listar_cargos",
            "argumentos": {},
            "resultado": res_cargos,
        }
    )
    cargos_mcp: list[Any] = list(res_cargos.get("cargos", []))
    niveis_mcp: list[Any] = list(res_cargos.get("niveis", []))

    cargo_informado = combinado["cargo"]
    cargo_validado: str | None = None
    cargo_invalido: str | None = None
    if cargo_informado is not None:
        cargo_validado = _casar_item_mcp(cargo_informado, cargos_mcp)
        if cargo_validado is None:
            cargo_invalido = cargo_informado
            erros.append(f"cargo_invalido:{cargo_informado}")
    else:
        faltantes.append("cargo")
        erros.append("cargo_ausente")

    nivel_informado = combinado["nivel"]
    nivel_validado: str | None = None
    nivel_invalido: str | None = None
    if nivel_informado is not None:
        nivel_validado = _casar_item_mcp(nivel_informado, niveis_mcp)
        if nivel_validado is None:
            nivel_invalido = nivel_informado
            erros.append(f"nivel_invalido:{nivel_informado}")
    else:
        faltantes.append("nivel")
        erros.append("nivel_ausente")

    time_informado = combinado["time"]
    time_validado: str | None = None
    time_invalido: str | None = None
    times_disponiveis: list[Any] = []
    gestor: dict[str, Any] | None = None

    if time_informado is not None:
        res_time = await client.consultar_time(time_informado)
        consultas_mcp.append(
            {
                "ferramenta": "consultar_time",
                "argumentos": {"nome_ou_id": time_informado},
                "resultado": res_time,
            }
        )
        if not res_time.get("encontrado"):
            candidato_sem_prefixo = _remover_prefixo_time(time_informado)
            if candidato_sem_prefixo and normalizar_texto(candidato_sem_prefixo) != normalizar_texto(
                time_informado
            ):
                res_time = await client.consultar_time(candidato_sem_prefixo)
                consultas_mcp.append(
                    {
                        "ferramenta": "consultar_time",
                        "argumentos": {"nome_ou_id": candidato_sem_prefixo},
                        "resultado": res_time,
                    }
                )

        if res_time.get("encontrado"):
            time_validado = str(res_time["id"])
            gestor = res_time.get("gestor")
        else:
            time_invalido = time_informado
            erros.append(f"time_invalido:{time_informado}")
            res_times = await client.listar_times()
            consultas_mcp.append(
                {
                    "ferramenta": "listar_times",
                    "argumentos": {},
                    "resultado": res_times,
                }
            )
            times_disponiveis = list(res_times.get("times", []))
    else:
        faltantes.append("time")
        erros.append("time_ausente")

    pedido_validado = {
        "tipo": "admissao",
        "pessoa": pessoa_limpa,
        "time": time_validado,
        "cargo": cargo_validado,
        "nivel": nivel_validado,
    }

    if erros:
        mensagem = _montar_mensagem_pendencia_admissao(
            pessoa_limpa,
            time_invalido=time_invalido,
            times_disponiveis=times_disponiveis,
            cargo_invalido=cargo_invalido,
            cargos_disponiveis=cargos_mcp,
            nivel_invalido=nivel_invalido,
            niveis_disponiveis=niveis_mcp,
            faltantes=faltantes,
        )
        return {
            "valido": False,
            "pedido": pedido_validado,
            "gestor": None,
            "email": None,
            "mensagem_pendencia": mensagem,
            "erros": erros,
            "consultas_mcp": consultas_mcp,
        }

    return {
        "valido": True,
        "pedido": pedido_validado,
        "gestor": gestor,
        "email": None,
        "mensagem_pendencia": None,
        "erros": [],
        "consultas_mcp": consultas_mcp,
    }
