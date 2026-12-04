# `0itocore-gates-telegram` (`v0.1.0`) — Gate Bidirecional Declarativo para Telegram

Gate determinístico em **Rust nativo** (SQLite WAL embutido) sem regras de negócio para comunicação bidirecional com o **Telegram** no ecossistema 0ito.

## Principais Recursos
- **Canais Lógicos (Zero `chat_id` nos serviços)**: serviços enviam para `"alerts.critical"`, `"finance.daily"`, `"hitl.approvals"`, etc.; o Telegram Gate resolve para `chat_id` + `thread_id` configurados na Web UI.
- **Botões Interativos (`InlineKeyboard`) & `prompt_reply`**: botões declarativos com `ttl_secs` e `single_use`, e perguntas correlacionadas devolvidas automaticamente ao serviço solicitante no `0itonexus`.
- **Segurança & Roteamento Inbound**: allowlist estrita por `user_id`/`chat_id` (alerta automático em acesso não autorizado) + tabela declarativa de roteamento de `/comandos`, grupos e tópicos.
- **Fila Local SQLite WAL**: entrega ordenada com *rate-limit* e *retry* offline automático.
- **Segredo Isolado**: `TELEGRAM_BOT_TOKEN` salvo no `0itocore-gates-secrets` do mesmo Nexus.
- **Auto-Descritivo**: `GET /` (Web UI), `GET /health`, `GET /docs`, `GET /skill.md` e presença instantânea SSE no `0itonexus`.
