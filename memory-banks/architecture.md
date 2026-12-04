# `0itocore-gates-telegram` — Memória de Arquitetura

## 1. Responsabilidade
Gate bidirecional declarativo em **Rust nativo** para integração com o Telegram sem regras de negócio e sem necessidade de refatoração ao conectar novos serviços.

## 2. Garantias Arquiteturais
- **Canais Lógicos (`outbound_channels`)**: serviços publicam por canal lógico (`alerts.critical`, `hitl.approvals`, etc.); nunca manipulam `chat_id` ou grupos diretamente.
- **Interatividade Declarativa**: botões (`InlineKeyboard` com `callback_data <= 64B`, `ttl_secs`, `single_use`) e `prompt_reply` correlacionados via SQLite WAL (`data/telegram.db`).
- **Segurança Inbound**: allowlist estrita (`user_id`/`chat_id`, perfis `owner`/`family`/`readonly`) + alerta `telegram.unauthorized_access` no `0itonexus` + roteamento declarativo (`inbound_routes`).
- **Segredo Isolado**: `TELEGRAM_BOT_TOKEN` persistido exclusivamente no `0itocore-gates-secrets` do mesmo Nexus.
