# Esteira de Acessos da Nimbus

Esteira automatizada de provisionamento (admissão) e revogação (desligamento) de acessos da Nimbus construída com **Google ADK 2** (`google-adk==2.16.1`), **FastAPI**, **MCP** (Streamable HTTP) e **SQLite**.

Princípio central da solução: **o modelo interpreta o pedido em português, a política em código decide os acessos e a orquestração garante idempotência, paralelismo, aprovação humana e auditoria persistente.**

---

## Arquitetura

A aplicação vive integralmente no pacote `esteira/`, sem modificar nem importar nada de `nimbus/`, `dados/` (exceto `dados/politica.json`) ou `testes/`.

### Estrutura dos módulos

| Arquivo | Responsabilidade |
| --- | --- |
| `esteira/config.py` | Carregamento do `.env`, harmonização de `GOOGLE_API_KEY` / `GEMINI_API_KEY` e leitura das URLs dos serviços externos, modelo Gemini e caminhos de banco SQLite. |
| `esteira/modelos.py` | Schemas Pydantic do agente (`PedidoExtraido`), do plano determinístico (`PlanoSistema`, `PlanoAdmissao`) e do contrato HTTP (`CriarPedidoRequest`, `ResponderPendenciaRequest`, `PedidoResponse`, `TrilhaItem`). |
| `esteira/agente.py` | Agente `LlmAgent` (`interprete_pedido`) conectado ao diretório corporativo via `McpToolset` (`StreamableHTTPConnectionParams`) com `output_schema=PedidoExtraido`. |
| `esteira/diretorio_client.py` | Cliente MCP Streamable HTTP (`ClienteDiretorioMCP`) e validação determinística (`validar_pedido_no_diretorio`) contra `http://localhost:8765/mcp` (nunca lê `dados/diretorio.json`). |
| `esteira/politica.py` | Cálculo determinístico dos acessos padrão e sensíveis a partir de `dados/politica.json` (`calcular_plano_admissao`), derivação de e-mail corporativo (`gerar_email_corporativo`) e universo de recursos para desligamento (`todos_recursos_desligamento`). |
| `esteira/sistemas_client.py` | Cliente assíncrono (`httpx.AsyncClient`) para os quatro sistemas simulados da Nimbus (`ClienteSistemasNimbus`), com estratégia de idempotência específica por sistema e erro tipado `ErroTransitorioSistema`. |
| `esteira/auditoria.py` | Persistência SQLite em modo WAL (`RepositorioAuditoria`) para a trilha de auditoria e metadados dos pedidos, além do plugin ADK `AuditoriaPlugin` (`BasePlugin`). |
| `esteira/workflow.py` | Definição do grafo `Workflow` (`esteira_acessos`) no Google ADK 2 com roteamento condicional, loop de esclarecimento HITL, ramos paralelos, `JoinNode` e `RetryConfig`. |
| `esteira/api.py` | API HTTP FastAPI (`criar_app` / `esteira-api`) na porta `8000` integrando `App`, `Runner`, `SqliteSessionService`, retomada de `RequestInput` e as 4 rotas do contrato. |

### Grafo do Workflow (`esteira/workflow.py`)

```mermaid
flowchart TD
    START([START]) --> PREP[preparar_contexto_interpretacao]
    PREP --> AGENT[interprete_pedido<br/>LlmAgent + McpToolset]
    AGENT --> VAL[validar_pedido_mcp]

    VAL -- "incompleto" --> PEDIR[solicitar_dado_faltante<br/>RequestInput HITL]
    PEDIR --> PREP

    VAL -- "admissao" --> PLAN_A[calcular_plano_admissao_no<br/>dados/politica.json]
    PLAN_A --> P_EM[provisionar_email<br/>RetryConfig]
    PLAN_A --> P_GH[provisionar_github<br/>RetryConfig]
    PLAN_A --> P_CH[provisionar_chat<br/>RetryConfig]
    PLAN_A --> P_NV[provisionar_nuvem<br/>RetryConfig]
    PLAN_A --> APR[aguardar_aprovacao_sensiveis<br/>RequestInput HITL]

    APR --> PS_EM[provisionar_email_sensivel<br/>RetryConfig]
    APR --> PS_GH[provisionar_github_sensivel<br/>RetryConfig]
    APR --> PS_CH[provisionar_chat_sensivel<br/>RetryConfig]
    APR --> PS_NV[provisionar_nuvem_sensivel<br/>RetryConfig]

    P_EM --> JA[juncao_admissao<br/>JoinNode]
    P_GH --> JA
    P_CH --> JA
    P_NV --> JA
    PS_EM --> JA
    PS_GH --> JA
    PS_CH --> JA
    PS_NV --> JA
    JA --> FIM_A[concluir_admissao]

    VAL -- "desligamento" --> PLAN_D[calcular_plano_desligamento_no<br/>dados/politica.json]
    PLAN_D --> R_EM[revogar_email<br/>RetryConfig]
    PLAN_D --> R_GH[revogar_github<br/>RetryConfig]
    PLAN_D --> R_CH[revogar_chat<br/>RetryConfig]
    PLAN_D --> R_NV[revogar_nuvem<br/>RetryConfig]

    R_EM --> JD[juncao_desligamento<br/>JoinNode]
    R_GH --> JD
    R_CH --> JD
    R_NV --> JD
    JD --> FIM_D[concluir_desligamento]
```

### Papel de cada agente e nó, e motivo das escolhas

1. **`preparar_contexto_interpretacao` (`@node`)**: consolida o texto original do RH com os campos já validados e o histórico de perguntas e respostas em ciclos de esclarecimento, garantindo que `interprete_pedido` receba todo o contexto necessário mesmo operando com `include_contents="none"`.
2. **`interprete_pedido` (`LlmAgent` em `esteira/agente.py`)**: único componente que usa LLM. Recebe `McpToolset` apontando para `http://localhost:8765/mcp` e `output_schema=PedidoExtraido`. Sua responsabilidade é exclusivamente entender linguagem natural em português e estruturar `{tipo, pessoa, time, cargo, nivel, pergunta_sugerida}`, sem nunca escolher acessos.
3. **`validar_pedido_mcp` (`@node`)**: dupla verificação determinística via `ClienteDiretorioMCP` (`http://localhost:8765/mcp`). Garante que: (a) nenhuma alucinação do modelo passe adiante; (b) flexões em português (como *engenheira de software* / *plena*) sejam resolvidas para os IDs canônicos retornados pelo MCP; (c) valores inexistentes (como o time *Jurídico*) gerem nova pergunta ao RH em vez de chute; (d) o gestor exato do time seja obtido diretamente do MCP (`consultar_time`); e (e) a saída estruturada extraída pelo agente seja sempre gravada na trilha de auditoria.
4. **`solicitar_dado_faltante` (`@node(rerun_on_resume=True)`)**: emite `RequestInput` com `interrupt_id` determinístico (`dado-faltante-{iteracao}`), pausando o workflow antes de qualquer provisionamento. Ao receber a resposta do RH pela API, registra a resposta na trilha e retorna ao nó `preparar_contexto_interpretacao`.
5. **`calcular_plano_admissao_no` (`@node`)**: aplica `dados/politica.json` em código puro (`calcular_plano_admissao`) e separa o resultado em `padrao` e `sensiveis`.
6. **`provisionar_email`, `provisionar_github`, `provisionar_chat`, `provisionar_nuvem` (`@node(retry_config=RETRY_SISTEMAS)`)**: 4 nós irmãos executados em paralelo pelo agendador do ADK `Workflow`, cada um gravando em sua própria chave de estado (`criados_email`, `criados_github`, `criados_chat`, `criados_nuvem`) para evitar condições de corrida no merge do estado.
7. **`aguardar_aprovacao_sensiveis` (`@node(rerun_on_resume=True)`)**: 5º ramo paralelo na admissão. Quando o perfil não tem acessos sensíveis, finaliza imediatamente sem pausar; quando há sensíveis, emite `RequestInput(interrupt_id="aprovacao-sensiveis", ...)` contendo o gestor responsável e a lista de acessos sensíveis. Como no ADK 2 um `RequestInput` pausa apenas o próprio ramo, os 4 ramos irmãos criam os acessos não sensíveis enquanto o gestor ainda não respondeu.
8. **`provisionar_*_sensivel` (`@node(retry_config=RETRY_SISTEMAS)`)**: 4 nós paralelos após `aguardar_aprovacao_sensiveis`. Se o gestor recusou (ou não havia sensíveis), finalizam imediatamente com zero chamadas HTTP; se aprovou, provisionam os acessos sensíveis em paralelo com a mesma política de retry e idempotência.
9. **`juncao_admissao` (`JoinNode`) e `concluir_admissao` (`@node`)**: sincronizam todos os 8 nós de provisionamento antes de marcar o pedido como concluído e registrar `pedido_concluido` na auditoria.
10. **`calcular_plano_desligamento_no`, `revogar_email`, `revogar_github`, `revogar_chat`, `revogar_nuvem`, `juncao_desligamento` (`JoinNode`) e `concluir_desligamento`**: ramo dedicado ao desligamento que coleta todos os times e canais previstos na política (`todos_recursos_desligamento`), revoga os 4 sistemas em paralelo com `RETRY_SISTEMAS`, aguarda todos via `JoinNode` e conclui sem tocar acessos de terceiros.

### Comportamentos do Google ADK 2 e decisões de contorno

- **Retomada de `RequestInput` fora do `adk web`**: o ADK 2 representa pausas de `RequestInput` como `FunctionCall(name="adk_request_input", id=interrupt_id)` registrados em `long_running_tool_ids`. Em `esteira/api.py`, a API detecta pendências abertas usando `index_open_interrupts(session.events)` (de `google.adk.events._interrupts`) e retoma o workflow enviando um `types.Content(role="user")` contendo `types.FunctionResponse(id=pendencia_id, name="adk_request_input", response=corpo.resposta)`.
- **Saída de `LlmAgent` e trilha de auditoria**: como a saída estruturada de um `LlmAgent` não chega ao `BasePlugin` como saída de nó do workflow, combinamos o `AuditoriaPlugin` (`on_user_message_callback`, `after_tool_callback`, `after_agent_callback`, `on_event_callback`) com registros explícitos nos nós de código (`pedido_extraido`, `validacao_diretorio`, `pergunta_rh`, `resposta_rh`, `aprovacao_solicitada`, `decisao_gestor`, `chamada_sistema`, `pedido_concluido`), todos persistidos no SQLite (`RepositorioAuditoria`).
- **Isolamento de bancos SQLite**: as sessões do ADK (`SqliteSessionService`, via `aiosqlite`) ficam em `var/esteira_sessions.db` e a trilha/metadados da API (`RepositorioAuditoria`, via `sqlite3` em WAL) em `var/esteira.db`, evitando contenção de locks durante escritas paralelas dos 4 sistemas.

---

## Garantias

### Garantia 1: quem decide acesso é a política

- **Onde está implementada**:
  - `esteira/politica.py` — funções `carregar_politica` (linhas 77–84) e `calcular_plano_admissao` (linhas 87–151).
  - `esteira/workflow.py` — nó `calcular_plano_admissao_no` (linhas 380–415).
- **Trecho-chave (`esteira/politica.py`, linhas 98–151)**:
  `calcular_plano_admissao` lê diretamente `dados/politica.json`, soma os blocos `todos`, `por_time[time]` e `por_nivel[nivel]` sem duplicação e separa o resultado em `padrao` e `sensiveis` usando `politica["sensiveis"]`.
- **Por que não depende do modelo**: o `LlmAgent` (`esteira/agente.py`) produz apenas `PedidoExtraido` (`tipo`, `pessoa`, `time`, `cargo`, `nivel`). Mesmo que o modelo tente sugerir ou omitir acessos no texto, o schema Pydantic descarta qualquer campo fora do contrato e `calcular_plano_admissao_no` calcula os recursos exclusivamente a partir de `dados/politica.json`, depois de `validar_pedido_mcp` confirmar os IDs canônicos no servidor MCP. O código nunca importa nada de `nimbus/`.

### Garantia 2: nada sensível sem o gestor

- **Onde está implementada**:
  - `esteira/workflow.py` — nós `aguardar_aprovacao_sensiveis` (linhas 486–561), `provisionar_email_sensivel` (linhas 563–579), `provisionar_github_sensivel` (linhas 581–599), `provisionar_chat_sensivel` (linhas 601–620) e `provisionar_nuvem_sensivel` (linhas 622–640), além da topologia paralela em `Workflow(edges=...)` (linhas 784–802).
  - `esteira/api.py` — `SqliteSessionService` + `ResumabilityConfig(is_resumable=True)` (linhas 147–154), `_extrair_pendencia_aberta` (linhas 38–73) e proteção `409 Conflict` em `POST /pedidos/{pedido_id}/respostas` (linhas 276–284).
- **Trecho-chave**: em `aguardar_aprovacao_sensiveis`, se `tem_sensiveis` é verdadeiro e `ctx.resume_inputs.get("aprovacao-sensiveis")` é `None`, o nó emite `RequestInput` com o objeto `gestor` obtido do MCP e a lista `acessos_sensiveis`, pausando apenas o ramo sensível enquanto os 4 ramos padrão concluem. Nos nós `provisionar_*_sensivel`, a guarda `if node_input.get("aprovado") is not True` impede qualquer chamada HTTP em caso de recusa.
- **Por que não depende do modelo**: a classificação de sensibilidade vem exclusivamente de `dados/politica.json["sensiveis"]`, o gestor vem exclusivamente de `consultar_time` via MCP, o bloqueio é imposto pelo grafo do ADK (`RequestInput`) e persistido em SQLite (`SqliteSessionService`), sobrevivendo a reinícios da API e rejeitando reenvios com HTTP `409`.

### Garantia 3: cada acesso acontece uma vez só

- **Onde está implementada**:
  - `esteira/sistemas_client.py` — `ErroTransitorioSistema` (linha 27), `_executar_requisicao` (linhas 69–110), `provisionar_email` (linhas 116–147), `provisionar_github` (linhas 149–201), `provisionar_chat` (linhas 203–260) e `provisionar_nuvem` (linhas 262–355).
  - `esteira/workflow.py` — `RETRY_SISTEMAS` (linhas 38–45) aplicado via `@node(retry_config=RETRY_SISTEMAS)` nos nós de provisionamento e revogação.
- **Estratégia por sistema (zero `efeito == "duplicado"` no registro)**:
  - **E-mail**: `POST /email/contas` trata `201` (`criado`) e `409` (`ja_existia`) como sucesso.
  - **GitHub**: `PUT /github/times/{time}/membros/{email}` é naturalmente idempotente (`200` com `ja_era_membro`).
  - **Chat**: `POST /chat/canais/{canal}/membros` envia sempre o cabeçalho determinístico `Idempotency-Key: admissao:{pedido_id}:{canal}:{email}`, tratando `201` e `200` como sucesso.
  - **Nuvem**: como o sistema não possui chave de idempotência e duplica em um segundo `POST`, `provisionar_nuvem` executa obrigatoriamente **check-before-write** (`GET /nuvem/papeis?email=...`) antes de cada `POST /nuvem/papeis`. Se uma chamada anterior gravou e retornou `504` (`grava_e_falha`), na retentativa do `RetryConfig` o papel já aparece no `GET` e o `POST` é pulado (`ja_existia_verificado`).
- **Por que não depende do modelo**: o modelo nunca chama os sistemas simulados. Todas as chamadas HTTP, chaves de idempotência, leituras prévias e retentativas de `ErroTransitorioSistema` acontecem em código determinístico gerenciado pelo `RetryConfig` do ADK.

### Garantia 4: os quatro sistemas em paralelo

- **Onde está implementada**:
  - `esteira/workflow.py` — fan-out paralelo em `Workflow(edges=...)` saindo de `calcular_plano_admissao_no` para `(provisionar_email, provisionar_github, provisionar_chat, provisionar_nuvem, aguardar_aprovacao_sensiveis)` (linhas 784–793), fan-out sensível (linhas 794–802), fan-out de desligamento (linhas 817–820) e junções `juncao_admissao` / `juncao_desligamento` (`JoinNode`, linhas 642 e 749).
  - `esteira/sistemas_client.py` — todas as requisições usam `httpx.AsyncClient` assíncrono não bloqueante (linha 45).
- **Por que não depende do modelo**: o paralelismo e a barreira de conclusão são definidos estaticamente na topologia do grafo do ADK `Workflow` + `JoinNode`, executando os 4 ramos em corrotinas simultâneas no mesmo event loop e gerando intervalos sobrepostos no registro (`GET /admin/registro`).

### Garantia 5: desligamento não deixa sobra

- **Onde está implementada**:
  - `esteira/politica.py` — `todos_recursos_desligamento` (linhas 154–177), que coleta a união de todos os times do GitHub e canais de chat de toda a política (`todos`, `por_time`, `por_nivel` e `sensiveis`).
  - `esteira/sistemas_client.py` — `revogar_email` (linhas 361–425), `revogar_github` (linhas 427–511), `revogar_chat` (linhas 513–597) e `revogar_nuvem` (linhas 599–674).
  - `esteira/workflow.py` — `calcular_plano_desligamento_no` e os 4 nós `revogar_*` com `retry_config=RETRY_SISTEMAS` convergindo em `juncao_desligamento` (linhas 668–769 e 817–825).
- **Por que não depende do modelo**: o agente apenas identifica que se trata de um desligamento e qual é a pessoa, confirmada via MCP (`consultar_colaborador`). A varredura completa de todos os times/canais da política, a consulta de todas as atribuições da pessoa em `GET /nuvem/papeis?email=...`, o isolamento estrito ao e-mail do desligado e as retentativas automáticas em caso de sistema indisponível são 100% determinísticos em código.

---

## Como rodar

### Pré-requisitos

- Python **3.12** ou superior
- [uv](https://docs.astral.sh/uv/) instalado
- Chave de API do Gemini no [Google AI Studio](https://aistudio.google.com/apikey)

### Configuração do ambiente

1. Instale as dependências do projeto:

```bash
uv sync
```

2. Copie o arquivo de exemplo e preencha sua chave do Google AI Studio no `.env`:

```bash
cp .env.example .env
```

Variáveis disponíveis no `.env`:

| Variável | Obrigatória | Padrão | Descrição |
| --- | --- | --- | --- |
| `GOOGLE_API_KEY` | Sim | — | Chave da API Gemini obtida no Google AI Studio. |
| `ESTEIRA_MODELO` | Não | `gemini-2.5-flash` | Modelo Gemini usado pelo agente intérprete (pode ser trocado para gerenciar cota/latência). |
| `NIMBUS_SISTEMAS_URL` | Não | `http://localhost:8100` | Endereço base dos sistemas simulados da Nimbus. |
| `NIMBUS_MCP_URL` | Não | `http://localhost:8765/mcp` | Endereço Streamable HTTP do servidor MCP do diretório. |
| `ESTEIRA_DB_PATH` | Não | `var/esteira.db` | Caminho do SQLite de auditoria (as sessões ADK são gravadas ao lado em `*_sessions.db`). |
| `ESTEIRA_HOST` | Não | `127.0.0.1` | Host de bind da API da esteira. |
| `ESTEIRA_PORT` | Não | `8000` | Porta da API da esteira. |

### Subindo os serviços

Abra **três terminais** na raiz do repositório:

**Terminal 1 — Sistemas simulados da Nimbus (`http://localhost:8100`):**

```bash
uv run nimbus-sistemas
```

**Terminal 2 — Servidor MCP do diretório da Nimbus (`http://localhost:8765/mcp`):**

```bash
uv run nimbus-diretorio
```

**Terminal 3 — API da esteira de acessos (`http://localhost:8000`):**

```bash
uv run esteira-api
```

### Contrato rápido da API

- `POST /pedidos` (`201`) — abre um pedido: `{"texto": "Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."}`
- `POST /pedidos/{pedido_id}/respostas` (`200`, ou `409` se a pendência não estiver aberta, `404` se pedido não existir) — responde pendência `dado_faltante` (`{"pendencia_id": "...", "resposta": {"texto": "É do time de Dados"}}`) ou `aprovacao` (`{"pendencia_id": "...", "resposta": {"aprovado": true}}`)
- `GET /pedidos/{pedido_id}` (`200`, ou `404`) — consulta situação, pendência aberta, pedido estruturado e acessos criados/revogados
- `GET /pedidos/{pedido_id}/trilha` (`200`, ou `404`) — lista ordenada de auditoria com `horario`, `etapa` e `detalhe`

### Verificação

```bash
uv run pytest
uv run nimbus-verificar --pessoa carla.mendes@nimbus.dev --time risco --cargo engenheiro-de-software --nivel pleno
uv run nimbus-verificar --pessoa marcos.vieira@nimbus.dev --desligado
```
