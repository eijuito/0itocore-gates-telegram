# SPEC-TELEGRAM-01: Gate Bidirecional Declarativo para Telegram (Zero Refatoração)

- **Projeto**: `0itocore-gates-telegram`
- **Versão Alvo**: `v0.1.0`
- **Status**: `Concluído`
- **Data**: `2026-12-04`

---

## 0. Diagramas Visuais da Arquitetura

### 0.1. Fluxo Bidirecional (Outbound + Inbound Declarativo)
```mermaid
flowchart LR
  subgraph NEX["0itonexus (Mesmo Contexto)"]
    Q_OUT["Fila telegram-gate"]
    BUS["Pub/Sub (alert.* / ingress.*)"]
    Q_TARGET["Fila Serviço Destino (ex: orchestrator)"]
  end

  subgraph TG["0itocore-gates-telegram (Rust Nativo)"]
    API["REST API + Web UI (GET /)"]
    DB[("SQLite WAL<br/>data/telegram.db<br/>canais · allowlist · rotas · fila · callbacks")]
    OUT_W["Outbound Worker<br/>(Rate-Limit + Retry Offline)"]
    IN_W["Inbound Poller (getUpdates)<br/>Allowlist + Router Declarativo"]
  end

  SEC["0itocore-gates-secrets<br/>(TELEGRAM_BOT_TOKEN)"]
  BOT["Telegram Bot API"]

  Q_OUT --> OUT_W
  API --> DB
  OUT_W <--> DB
  OUT_W --> BOT
  BOT --> IN_W
  IN_W <--> DB
  IN_W --> Q_TARGET
  IN_W --> BUS
  TG -. "GET/PUT token" .-> SEC
```

### 0.2. Botões Interativos (`single_use` + `ttl_secs`) e `prompt_reply`
```mermaid
sequenceDiagram
  participant S as Serviço (ex: Orchestrator / HITL)
  participant TG as 0itocore-gates-telegram
  participant U as Usuário no Telegram
  participant N as 0itonexus

  S->>TG: POST /api/v1/send (channel="hitl.approvals", buttons=[Aprovar, Rejeitar], single_use=true)
  TG->>TG: Persiste callback_contexts no SQLite (gera cb_<curto> <= 64B)
  TG->>U: Envia mensagem com InlineKeyboard
  U->>TG: Clica em [Aprovar] (callback_query cb_<curto>)
  TG->>TG: Valida allowlist + TTL + single_use (marca como usado)
  TG->>U: answerCallbackQuery("Confirmado") + remove botões
  TG->>N: Enfileira/Publica resposta com action_id + correlation_id + context
```

### 0.3. Controle de Acesso (Allowlist) e Roteamento de Entrada
```mermaid
flowchart TD
  MSG["Update Telegram (mensagem / comando / callback)"] --> CHK{"user_id ou chat_id<br/>na Allowlist?"}
  CHK -- "NÃO" --> BLK["Descarta + Emite Alert WARN<br/>telegram.unauthorized_access no Nexus"]
  CHK -- "SIM" --> TYPE{"É callback ou<br/>resposta a prompt_reply?"}
  TYPE -- "SIM" --> CORR["Correlaciona via SQLite<br/>(callback_contexts / pending_prompts)<br/>e devolve ao serviço solicitante"]
  TYPE -- "NÃO" --> ROUTE["Avalia inbound_routes por prioridade:<br/>1) /comando  2) chat_id+thread_id  3) padrão"]
  ROUTE --> NEX["Enfileira CanonicalEnvelope v1.0<br/>no target_service/topic do 0itonexus"]
```

---

## 1. Matriz de Cenários de Teste (TDD)

| ID | Cenário | Dado (*Given*) | Quando (*When*) | Então (*Then*) |
| :--- | :--- | :--- | :--- | :--- |
| **T-01** | Envio por Canal Lógico + Botões Interativos | Canal `"hitl.approvals"` mapeado para `chat_id=12345` e mock Telegram API | `POST /api/v1/send` com 2 botões `single_use=true` | Resolve `chat_id=12345`, persiste `callback_contexts` (com `callback_data <= 64B`), envia `sendMessage` com `reply_markup.inline_keyboard` e marca item `sent` |
| **T-02** | Clique em Botão (`callback_query`) + `single_use` | Botão `cb_...` criado em `T-01` e usuário `999` na allowlist | Processa `callback_query` 2x seguidas | 1º clique encaminha `action_id` + `correlation_id` + `context` ao `0itonexus` e responde `answerCallbackQuery`; 2º clique é rejeitado como já utilizado (não duplica no Nexus!) |
| **T-03** | `prompt_reply` Correlacionado | Mensagem enviada com `prompt_reply` (`correlation_id=cor-1`, `target_service=svc-fin`) | Usuário autorizado responde texto `"250.00"` | Encaminha resposta correlacionada (`correlation_id=cor-1`, `text="250.00"`) para a fila de `svc-fin` no `0itonexus` |
| **T-04** | Segurança Allowlist (Usuário Não Autorizado) | Allowlist contém apenas `user_id=999` | Mensagem chega de `user_id=666` (intruso) | Mensagem é descartada (não roteada) e emite alerta `telegram.unauthorized_access` no `0itonexus` |
| **T-05** | Roteamento Declarativo de Comandos e Grupos | Rota `/saldo` → `svc-fin` (`finance.balance`) e grupo `-100555` → `svc-media` | Chega `/saldo` de usuário autorizado e texto no grupo `-100555` | Cada mensagem cai na fila exata do `target_service` correspondente no `0itonexus` sem alterar código |
| **T-06** | Segredo no `secrets-gate`, Retry Offline, UI & `/skill.md` | Mock `0itocore-gates-secrets` + API HTTP | `POST /api/v1/admin/token`, `GET /`, `GET /health`, `GET /skill.md`, `GET /docs` | Token salvo no `secrets-gate` (nunca em `config.json`), UI com caminhos relativos e `GET /health` anunciando `skill_url` |
