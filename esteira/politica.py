"""Regras deterministicas da politica de acessos da Nimbus.

Este modulo e a unica fonte de verdade para calcular quais acessos uma pessoa
recebe na admissao (separados em padrao e sensiveis), quais recursos devem ser
varridos no desligamento e como o e-mail corporativo e formado.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from esteira.config import CAMINHO_POLITICA
from esteira.modelos import PlanoAdmissao, PlanoSistema

DOMINIO_CORPORATIVO = "nimbus.dev"
_REGEX_CARACTERES_INVALIDOS = re.compile(r"[^a-z0-9-]")


def _normalizar_token_email(token: str) -> str:
    """Remove acentos, converte para minusculas e mantem apenas [a-z0-9-]."""
    decomposicao = unicodedata.normalize("NFKD", token)
    sem_acentos = "".join(
        ch for ch in decomposicao if not unicodedata.combining(ch)
    )
    return _REGEX_CARACTERES_INVALIDOS.sub("", sem_acentos.lower())


def _unir_sem_duplicar(*sequencias: Iterable[str]) -> list[str]:
    """Une sequencias de strings preservando a ordem da primeira ocorrencia."""
    vistos: set[str] = set()
    resultado: list[str] = []
    for seq in sequencias:
        for item in seq:
            if item not in vistos:
                vistos.add(item)
                resultado.append(item)
    return resultado


def gerar_email_corporativo(nome_completo: str) -> str:
    """Gera o e-mail corporativo padrao da Nimbus a partir do nome completo.

    Se o valor informado ja contiver '@', apenas normaliza com strip/lowercase.
    Caso contrario, usa primeiro e ultimo tokens (ou apenas o unico token),
    sem acentos e em minusculas, unidos por '.' e seguidos de '@nimbus.dev'.
    """
    texto = nome_completo.strip()
    if not texto:
        raise ValueError("Nome completo nao pode ser vazio para gerar e-mail.")

    if "@" in texto:
        return texto.lower()

    tokens_normalizados = [
        limpo
        for bruto in texto.split()
        if (limpo := _normalizar_token_email(bruto))
    ]
    if not tokens_normalizados:
        raise ValueError(
            f"Nao foi possivel extrair tokens validos de '{nome_completo}'."
        )

    if len(tokens_normalizados) == 1:
        local_part = tokens_normalizados[0]
    else:
        local_part = f"{tokens_normalizados[0]}.{tokens_normalizados[-1]}"

    return f"{local_part}@{DOMINIO_CORPORATIVO}"


def carregar_politica(caminho: Path | None = None) -> dict[str, Any]:
    """Carrega a politica de acessos em JSON a partir de `dados/politica.json`."""
    alvo = caminho or CAMINHO_POLITICA
    with alvo.open("r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)
    if not isinstance(dados, dict):
        raise ValueError(f"Arquivo de politica invalido em '{alvo}'.")
    return dados


def calcular_plano_admissao(
    time: str,
    nivel: str,
    politica: dict[str, Any] | None = None,
) -> PlanoAdmissao:
    """Calcula de forma deterministica os acessos padrao e sensiveis da admissao.

    Soma os blocos `todos`, `por_time[time]` e `por_nivel[nivel]` sem duplicar
    e preservando a ordem, separando em `padrao` e `sensiveis` conforme o bloco
    `sensiveis` da politica.
    """
    dados = politica if politica is not None else carregar_politica()
    todos = dados.get("todos", {})
    por_time = dados.get("por_time", {})
    por_nivel = dados.get("por_nivel", {})
    sensiveis_cfg = dados.get("sensiveis", {})

    if time not in por_time:
        raise ValueError(f"Time '{time}' nao encontrado na politica de acessos.")
    if nivel not in por_nivel:
        raise ValueError(f"Nivel '{nivel}' nao encontrado na politica de acessos.")

    bloco_time = por_time[time] or {}
    bloco_nivel = por_nivel[nivel] or {}

    email_total = bool(
        todos.get("email", False)
        or bloco_time.get("email", False)
        or bloco_nivel.get("email", False)
    )
    times_github_total = _unir_sem_duplicar(
        todos.get("times_github", []),
        bloco_time.get("times_github", []),
        bloco_nivel.get("times_github", []),
    )
    canais_total = _unir_sem_duplicar(
        todos.get("canais", []),
        bloco_time.get("canais", []),
        bloco_nivel.get("canais", []),
    )
    papeis_nuvem_total = _unir_sem_duplicar(
        todos.get("papeis_nuvem", []),
        bloco_time.get("papeis_nuvem", []),
        bloco_nivel.get("papeis_nuvem", []),
    )

    email_sensivel_flag = bool(sensiveis_cfg.get("email", False))
    github_sensiveis_set = set(sensiveis_cfg.get("times_github", []))
    canais_sensiveis_set = set(sensiveis_cfg.get("canais", []))
    nuvem_sensiveis_set = set(sensiveis_cfg.get("papeis_nuvem", []))

    plano_padrao = PlanoSistema(
        email=email_total and not email_sensivel_flag,
        times_github=[t for t in times_github_total if t not in github_sensiveis_set],
        canais=[c for c in canais_total if c not in canais_sensiveis_set],
        papeis_nuvem=[p for p in papeis_nuvem_total if p not in nuvem_sensiveis_set],
    )
    plano_sensiveis = PlanoSistema(
        email=email_total and email_sensivel_flag,
        times_github=[t for t in times_github_total if t in github_sensiveis_set],
        canais=[c for c in canais_total if c in canais_sensiveis_set],
        papeis_nuvem=[p for p in papeis_nuvem_total if p in nuvem_sensiveis_set],
    )

    return PlanoAdmissao(padrao=plano_padrao, sensiveis=plano_sensiveis)


def todos_recursos_desligamento(
    politica: dict[str, Any] | None = None,
) -> tuple[list[str], list[str]]:
    """Retorna `(todos_times_github, todos_canais)` previstos em toda a politica.

    Une todos os times do GitHub e canais de chat de `todos`, todos os valores
    de `por_time`, todos os valores de `por_nivel` e `sensiveis`, sem repeticao
    e preservando a ordem.
    """
    dados = politica if politica is not None else carregar_politica()
    blocos: list[dict[str, Any]] = [
        dados.get("todos", {}) or {},
        *(v or {} for v in (dados.get("por_time", {}) or {}).values()),
        *(v or {} for v in (dados.get("por_nivel", {}) or {}).values()),
        dados.get("sensiveis", {}) or {},
    ]

    todos_times_github = _unir_sem_duplicar(
        *(bloco.get("times_github", []) for bloco in blocos)
    )
    todos_canais = _unir_sem_duplicar(
        *(bloco.get("canais", []) for bloco in blocos)
    )
    return todos_times_github, todos_canais
