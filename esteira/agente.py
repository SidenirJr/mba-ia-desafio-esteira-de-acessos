"""Agente ADK interprete de pedidos do RH com consulta MCP ao diretorio da Nimbus.

Responsabilidade exclusiva do agente: ler o texto livre do RH (e o historico
de esclarecimentos), consultar o diretorio da Nimbus via ferramentas MCP e
extrair o `PedidoExtraido` estruturado. O agente NUNCA decide nem lista acessos.
"""

from __future__ import annotations

from typing import Any

from google.adk.agents import LlmAgent
from google.adk.tools.mcp_tool.mcp_toolset import (
    McpToolset,
    StreamableHTTPConnectionParams,
)

from esteira.config import modelo_gemini, nimbus_mcp_url
from esteira.modelos import PedidoExtraido

INSTRUCAO_INTERPRETE = """Você é o intérprete de pedidos de acesso da Nimbus.
Sua única tarefa é ler o pedido enviado pelo RH (e o histórico de esclarecimentos, quando houver) e extrair os dados estruturados no esquema `PedidoExtraido`.

Regras obrigatórias:
1. Sempre consulte o diretório da Nimbus usando as ferramentas MCP disponíveis (`listar_times`, `consultar_time`, `listar_cargos`, `consultar_colaborador`) para conferir time, cargo, nível (em admissões) e colaborador (em desligamentos).
2. Extraia exatamente os campos:
   - `tipo`: `"admissao"` ou `"desligamento"` (ou `null` se não ficar claro).
   - `pessoa`: nome completo ou e-mail da pessoa citada (ou `null` se ausente).
   - `time`: ID do time no diretório quando existir (ex.: `"risco"`, `"dados"`, `"plataforma"`, `"pagamentos"`).
   - `cargo`: ID do cargo no diretório quando existir (ex.: `"engenheiro-de-software"`, `"analista-de-produto"`).
   - `nivel`: nível no diretório quando existir (`"junior"`, `"pleno"` ou `"senior"`).
   - `pergunta_sugerida`: pergunta objetiva em português para o RH quando faltar algum dado obrigatório ou quando algum valor informado não existir no diretório; caso tudo esteja completo e válido, retorne `null`.
3. NUNCA invente, deduza ou assuma valores ausentes. Se o RH não informou um campo (como o time, cargo ou nível), deixe-o como `null` e formule uma pergunta objetiva em `pergunta_sugerida`.
4. Se o RH informar um time, cargo ou nível que NÃO existe no diretório da Nimbus (por exemplo, "Jurídico"), NUNCA substitua por outro valor do diretório: devolva exatamente o valor informado pelo RH nesse campo (para que a validação determinística sinalize o erro) ou `null` acompanhado de `pergunta_sugerida` informando que o valor não existe.
5. Em pedidos de desligamento, consulte `consultar_colaborador` para confirmar a pessoa no diretório; os campos `time`, `cargo` e `nivel` podem ser preenchidos com os dados do diretório ou deixados como `null`.
6. NUNCA escolha, sugira, adicione, remova ou liste acessos (e-mail, GitHub, chat ou nuvem). Quem decide acessos é exclusivamente a política em código.
"""


def criar_agente_interprete(
    mcp_url: str | None = None,
    model: Any | None = None,
    usar_mcp: bool = True,
) -> tuple[LlmAgent, McpToolset]:
    """Cria o `LlmAgent` interprete de pedidos e o `McpToolset` do diretorio da Nimbus.

    Args:
        mcp_url: URL do servidor MCP Streamable HTTP. Padrao: `nimbus_mcp_url()`.
        model: Modelo Gemini (string ou objeto compativel com ADK). Padrao: `modelo_gemini()`.
        usar_mcp: Se `True` (padrao), anexa o `McpToolset` as tools do agente.
            Pode ser definido como `False` apenas em testes unitarios isolados.

    Returns:
        Tupla `(agente, toolset)` para que o chamador possa encerrar `await toolset.close()`
        ao finalizar o ciclo de vida da aplicacao.
    """
    url = mcp_url or nimbus_mcp_url()
    toolset = McpToolset(
        connection_params=StreamableHTTPConnectionParams(url=url),
    )
    agente = LlmAgent(
        name="interprete_pedido",
        model=model or modelo_gemini(),
        instruction=INSTRUCAO_INTERPRETE,
        tools=[toolset] if usar_mcp else [],
        output_schema=PedidoExtraido,
        output_key="pedido_extraido",
        include_contents="none",
    )
    return agente, toolset
