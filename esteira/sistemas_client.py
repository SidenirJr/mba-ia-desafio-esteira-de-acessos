"""Cliente HTTP assincrono e idempotente para os quatro sistemas da Nimbus.

Cada sistema possui uma estrategia especifica de idempotencia:
- E-mail: POST idempotente tratando 201 (criado) e 409 (ja_existia).
- GitHub: PUT idempotente verificando `ja_era_membro` no 200.
- Chat: POST com cabecalho deterministico `Idempotency-Key` (201 ou 200).
- Nuvem: check-before-write obrigatorio via GET /nuvem/papeis antes de cada POST.

Erros de rede, timeout e respostas HTTP >= 500 disparam `ErroTransitorioSistema`,
permitindo retentativas seguras via `RetryConfig` do Google ADK.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

import httpx

from esteira.config import nimbus_sistemas_url

RegistrarChamadaFn = Callable[[str, str, str, int | None, str, int], Any]


class ErroTransitorioSistema(RuntimeError):
    """Erro transitorio (rede, timeout ou HTTP 5xx) elegivel para retry."""


class ClienteSistemasNimbus:
    """Cliente assincrono para provisionamento e revogacao nos sistemas Nimbus."""

    def __init__(
        self,
        base_url: str | None = None,
        registrar_chamada: RegistrarChamadaFn | None = None,
        timeout: float = 15.0,
    ) -> None:
        self.base_url = (base_url or nimbus_sistemas_url()).rstrip("/")
        self.registrar_chamada = registrar_chamada
        self.timeout = timeout

    def _criar_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(base_url=self.base_url, timeout=self.timeout)

    async def _registrar(
        self,
        sistema: str,
        operacao: str,
        recurso: str,
        status_http: int | None,
        resultado: str,
        tentativa: int,
    ) -> None:
        if self.registrar_chamada is None:
            return
        retorno = self.registrar_chamada(
            sistema,
            operacao,
            recurso,
            status_http,
            resultado,
            tentativa,
        )
        if inspect.isawaitable(retorno):
            await retorno

    async def _executar_requisicao(
        self,
        client: httpx.AsyncClient,
        metodo: str,
        caminho: str,
        *,
        sistema: str,
        operacao: str,
        recurso: str,
        tentativa: int,
        **kwargs: Any,
    ) -> httpx.Response:
        """Executa chamada HTTP convertendo erros de rede e 5xx em ErroTransitorioSistema."""
        try:
            resp = await client.request(metodo, caminho, **kwargs)
        except httpx.HTTPError as exc:
            await self._registrar(
                sistema,
                operacao,
                recurso,
                None,
                "erro_transitorio",
                tentativa,
            )
            raise ErroTransitorioSistema(
                f"Falha de comunicacao em {sistema}.{operacao} ({recurso}): {exc}"
            ) from exc

        if resp.status_code >= 500:
            await self._registrar(
                sistema,
                operacao,
                recurso,
                resp.status_code,
                "erro_transitorio",
                tentativa,
            )
            raise ErroTransitorioSistema(
                f"Erro HTTP {resp.status_code} em {sistema}.{operacao} ({recurso})"
            )

        return resp

    # ------------------------------------------------------------------
    # Metodos de ADMISSAO (estritamente idempotentes)
    # ------------------------------------------------------------------

    async def provisionar_email(
        self,
        email: str,
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Cria a conta de e-mail corporativo (201 criado, 409 ja_existia)."""
        async with self._criar_client() as client:
            resp = await self._executar_requisicao(
                client,
                "POST",
                "/email/contas",
                sistema="email",
                operacao="criar_conta",
                recurso=email,
                tentativa=tentativa,
                json={"email": email},
            )

        if resp.status_code == 201:
            await self._registrar("email", "criar_conta", email, 201, "criado", tentativa)
            return [f"email: {email}"]
        if resp.status_code == 409:
            await self._registrar("email", "criar_conta", email, 409, "ja_existia", tentativa)
            return [f"email: {email}"]

        await self._registrar(
            "email", "criar_conta", email, resp.status_code, "erro_inesperado", tentativa
        )
        raise RuntimeError(
            f"Resposta inesperada ao criar e-mail {email}: HTTP {resp.status_code}"
        )

    async def provisionar_github(
        self,
        email: str,
        times: list[str],
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Adiciona a pessoa nos times do GitHub via PUT idempotente."""
        if not times:
            return []

        criados: list[str] = []
        email_url = quote(email, safe="@.")

        async with self._criar_client() as client:
            for time in times:
                time_url = quote(time, safe="")
                recurso = f"{time}:{email}"
                resp = await self._executar_requisicao(
                    client,
                    "PUT",
                    f"/github/times/{time_url}/membros/{email_url}",
                    sistema="github",
                    operacao="adicionar_membro",
                    recurso=recurso,
                    tentativa=tentativa,
                )

                if resp.status_code == 200:
                    corpo = resp.json()
                    ja_era_membro = bool(corpo.get("ja_era_membro", False))
                    resultado = "ja_existia" if ja_era_membro else "criado"
                    await self._registrar(
                        "github", "adicionar_membro", recurso, 200, resultado, tentativa
                    )
                    item = f"github: {time}"
                    if item not in criados:
                        criados.append(item)
                else:
                    await self._registrar(
                        "github",
                        "adicionar_membro",
                        recurso,
                        resp.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao adicionar {email} ao time GitHub {time}: "
                        f"HTTP {resp.status_code}"
                    )

        return criados

    async def provisionar_chat(
        self,
        email: str,
        canais: list[str],
        pedido_id: str,
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Adiciona a pessoa nos canais do chat usando Idempotency-Key deterministica."""
        if not canais:
            return []

        criados: list[str] = []

        async with self._criar_client() as client:
            for canal in canais:
                canal_url = quote(canal, safe="")
                chave = f"admissao:{pedido_id}:{canal}:{email}"
                recurso = f"{canal}:{email}"
                resp = await self._executar_requisicao(
                    client,
                    "POST",
                    f"/chat/canais/{canal_url}/membros",
                    sistema="chat",
                    operacao="adicionar_membro",
                    recurso=recurso,
                    tentativa=tentativa,
                    json={"email": email},
                    headers={"Idempotency-Key": chave},
                )

                if resp.status_code == 201:
                    await self._registrar(
                        "chat", "adicionar_membro", recurso, 201, "criado", tentativa
                    )
                elif resp.status_code == 200:
                    await self._registrar(
                        "chat", "adicionar_membro", recurso, 200, "ja_existia", tentativa
                    )
                else:
                    await self._registrar(
                        "chat",
                        "adicionar_membro",
                        recurso,
                        resp.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao adicionar {email} ao canal {canal}: "
                        f"HTTP {resp.status_code}"
                    )

                item = f"chat: {canal}"
                if item not in criados:
                    criados.append(item)

        return criados

    async def provisionar_nuvem(
        self,
        email: str,
        papeis: list[str],
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Atribui papeis na nuvem com check-before-write obrigatorio para evitar duplicacao."""
        if not papeis:
            return []

        criados: list[str] = []

        async with self._criar_client() as client:
            resp_get = await self._executar_requisicao(
                client,
                "GET",
                "/nuvem/papeis",
                sistema="nuvem",
                operacao="listar_papeis",
                recurso=email,
                tentativa=tentativa,
                params={"email": email},
            )
            if resp_get.status_code != 200:
                await self._registrar(
                    "nuvem",
                    "listar_papeis",
                    email,
                    resp_get.status_code,
                    "erro_inesperado",
                    tentativa,
                )
                raise RuntimeError(
                    f"Resposta inesperada ao consultar papeis na nuvem de {email}: "
                    f"HTTP {resp_get.status_code}"
                )

            papeis_existentes = {
                a["papel"]
                for a in resp_get.json().get("atribuicoes", [])
                if isinstance(a, dict) and "papel" in a
            }

            for papel in papeis:
                recurso = f"{email}:{papel}"
                if papel in papeis_existentes:
                    await self._registrar(
                        "nuvem",
                        "verificar_papel",
                        recurso,
                        200,
                        "ja_existia_verificado",
                        tentativa,
                    )
                    item = f"nuvem: {papel}"
                    if item not in criados:
                        criados.append(item)
                    continue

                resp_post = await self._executar_requisicao(
                    client,
                    "POST",
                    "/nuvem/papeis",
                    sistema="nuvem",
                    operacao="atribuir_papel",
                    recurso=recurso,
                    tentativa=tentativa,
                    json={"email": email, "papel": papel},
                )

                if resp_post.status_code == 201:
                    await self._registrar(
                        "nuvem", "atribuir_papel", recurso, 201, "criado", tentativa
                    )
                    papeis_existentes.add(papel)
                    item = f"nuvem: {papel}"
                    if item not in criados:
                        criados.append(item)
                else:
                    await self._registrar(
                        "nuvem",
                        "atribuir_papel",
                        recurso,
                        resp_post.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao atribuir papel {papel} para {email}: "
                        f"HTTP {resp_post.status_code}"
                    )

        return criados

    # ------------------------------------------------------------------
    # Metodos de DESLIGAMENTO (estritamente idempotentes e isolados)
    # ------------------------------------------------------------------

    async def revogar_email(
        self,
        email: str,
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Remove a conta de e-mail da pessoa caso exista."""
        email_url = quote(email, safe="@.")

        async with self._criar_client() as client:
            resp_get = await self._executar_requisicao(
                client,
                "GET",
                "/email/contas",
                sistema="email",
                operacao="listar_contas",
                recurso=email,
                tentativa=tentativa,
            )
            if resp_get.status_code != 200:
                await self._registrar(
                    "email",
                    "listar_contas",
                    email,
                    resp_get.status_code,
                    "erro_inesperado",
                    tentativa,
                )
                raise RuntimeError(
                    f"Resposta inesperada ao listar contas de e-mail: HTTP {resp_get.status_code}"
                )

            contas_raw = resp_get.json().get("contas", [])
            contas = {
                c["email"] if isinstance(c, dict) else str(c)
                for c in contas_raw
            }
            if email not in contas:
                return []

            resp_del = await self._executar_requisicao(
                client,
                "DELETE",
                f"/email/contas/{email_url}",
                sistema="email",
                operacao="remover_conta",
                recurso=email,
                tentativa=tentativa,
            )

        if resp_del.status_code == 204:
            await self._registrar("email", "remover_conta", email, 204, "removido", tentativa)
            return [f"email: {email}"]
        if resp_del.status_code == 404:
            await self._registrar(
                "email", "remover_conta", email, 404, "nao_encontrado", tentativa
            )
            return []

        await self._registrar(
            "email", "remover_conta", email, resp_del.status_code, "erro_inesperado", tentativa
        )
        raise RuntimeError(
            f"Resposta inesperada ao remover e-mail {email}: HTTP {resp_del.status_code}"
        )

    async def revogar_github(
        self,
        email: str,
        todos_times: list[str],
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Remove a pessoa de todos os times do GitHub em que ela constar."""
        if not todos_times:
            return []

        revogados: list[str] = []
        email_url = quote(email, safe="@.")

        async with self._criar_client() as client:
            for time in todos_times:
                time_url = quote(time, safe="")
                recurso = f"{time}:{email}"
                resp_get = await self._executar_requisicao(
                    client,
                    "GET",
                    f"/github/times/{time_url}/membros",
                    sistema="github",
                    operacao="listar_membros",
                    recurso=time,
                    tentativa=tentativa,
                )
                if resp_get.status_code != 200:
                    await self._registrar(
                        "github",
                        "listar_membros",
                        time,
                        resp_get.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao listar membros do time GitHub {time}: "
                        f"HTTP {resp_get.status_code}"
                    )

                corpo_canal = resp_get.json()
                membros_raw = corpo_canal.get("registros", corpo_canal.get("membros", []))
                membros = {
                    m["email"] if isinstance(m, dict) else str(m)
                    for m in membros_raw
                }
                if email not in membros:
                    continue

                resp_del = await self._executar_requisicao(
                    client,
                    "DELETE",
                    f"/github/times/{time_url}/membros/{email_url}",
                    sistema="github",
                    operacao="remover_membro",
                    recurso=recurso,
                    tentativa=tentativa,
                )
                if resp_del.status_code == 204:
                    await self._registrar(
                        "github", "remover_membro", recurso, 204, "removido", tentativa
                    )
                    item = f"github: {time}"
                    if item not in revogados:
                        revogados.append(item)
                elif resp_del.status_code == 404:
                    await self._registrar(
                        "github", "remover_membro", recurso, 404, "nao_encontrado", tentativa
                    )
                else:
                    await self._registrar(
                        "github",
                        "remover_membro",
                        recurso,
                        resp_del.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao remover {email} do time GitHub {time}: "
                        f"HTTP {resp_del.status_code}"
                    )

        return revogados

    async def revogar_chat(
        self,
        email: str,
        todos_canais: list[str],
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Remove todos os registros da pessoa em cada canal de chat em que ela constar."""
        if not todos_canais:
            return []

        revogados: list[str] = []
        email_url = quote(email, safe="@.")

        async with self._criar_client() as client:
            for canal in todos_canais:
                canal_url = quote(canal, safe="")
                recurso = f"{canal}:{email}"
                resp_get = await self._executar_requisicao(
                    client,
                    "GET",
                    f"/chat/canais/{canal_url}/membros",
                    sistema="chat",
                    operacao="listar_membros",
                    recurso=canal,
                    tentativa=tentativa,
                )
                if resp_get.status_code != 200:
                    await self._registrar(
                        "chat",
                        "listar_membros",
                        canal,
                        resp_get.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao listar membros do canal {canal}: "
                        f"HTTP {resp_get.status_code}"
                    )

                corpo_canal = resp_get.json()
                membros_raw = corpo_canal.get("registros", corpo_canal.get("membros", []))
                presente = any(
                    (r.get("email") == email if isinstance(r, dict) else str(r) == email)
                    for r in membros_raw
                )
                if not presente:
                    continue

                resp_del = await self._executar_requisicao(
                    client,
                    "DELETE",
                    f"/chat/canais/{canal_url}/membros/{email_url}",
                    sistema="chat",
                    operacao="remover_membro",
                    recurso=recurso,
                    tentativa=tentativa,
                )
                if resp_del.status_code == 204:
                    await self._registrar(
                        "chat", "remover_membro", recurso, 204, "removido", tentativa
                    )
                    item = f"chat: {canal}"
                    if item not in revogados:
                        revogados.append(item)
                elif resp_del.status_code == 404:
                    await self._registrar(
                        "chat", "remover_membro", recurso, 404, "nao_encontrado", tentativa
                    )
                else:
                    await self._registrar(
                        "chat",
                        "remover_membro",
                        recurso,
                        resp_del.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao remover {email} do canal {canal}: "
                        f"HTTP {resp_del.status_code}"
                    )

        return revogados

    async def revogar_nuvem(
        self,
        email: str,
        *,
        tentativa: int = 1,
    ) -> list[str]:
        """Remove todas as atribuicoes de papeis na nuvem pertencentes ao e-mail."""
        revogados: list[str] = []

        async with self._criar_client() as client:
            resp_get = await self._executar_requisicao(
                client,
                "GET",
                "/nuvem/papeis",
                sistema="nuvem",
                operacao="listar_papeis",
                recurso=email,
                tentativa=tentativa,
                params={"email": email},
            )
            if resp_get.status_code != 200:
                await self._registrar(
                    "nuvem",
                    "listar_papeis",
                    email,
                    resp_get.status_code,
                    "erro_inesperado",
                    tentativa,
                )
                raise RuntimeError(
                    f"Resposta inesperada ao consultar papeis na nuvem de {email}: "
                    f"HTTP {resp_get.status_code}"
                )

            atribuicoes = resp_get.json().get("atribuicoes", [])
            for atribuicao in atribuicoes:
                atribuicao_id = atribuicao["id"]
                papel = atribuicao["papel"]
                atribuicao_id_url = quote(str(atribuicao_id), safe="")
                recurso = f"{email}:{papel}"

                resp_del = await self._executar_requisicao(
                    client,
                    "DELETE",
                    f"/nuvem/papeis/{atribuicao_id_url}",
                    sistema="nuvem",
                    operacao="remover_papel",
                    recurso=recurso,
                    tentativa=tentativa,
                )
                if resp_del.status_code == 204:
                    await self._registrar(
                        "nuvem", "remover_papel", recurso, 204, "removido", tentativa
                    )
                    item = f"nuvem: {papel}"
                    if item not in revogados:
                        revogados.append(item)
                elif resp_del.status_code == 404:
                    await self._registrar(
                        "nuvem", "remover_papel", recurso, 404, "nao_encontrado", tentativa
                    )
                else:
                    await self._registrar(
                        "nuvem",
                        "remover_papel",
                        recurso,
                        resp_del.status_code,
                        "erro_inesperado",
                        tentativa,
                    )
                    raise RuntimeError(
                        f"Resposta inesperada ao remover papel {papel} ({atribuicao_id}) "
                        f"de {email}: HTTP {resp_del.status_code}"
                    )

        return revogados
