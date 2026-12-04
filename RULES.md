# `0itocore-gates-telegram` — Regras do Projeto

1. **Linguagem Soberana (Regra 6)**: 100% **Rust nativo** (`rusqlite` bundled, `reqwest` rustls — zero dependências externas no SO).
2. **Zero Regras de Negócio**: Nenhuma lógica de finanças, trading ou IoT entra neste serviço. Todo mapeamento de canais lógicos, comandos, grupos, remetentes e botões interativos é 100% declarativo (dados no SQLite/Web UI).
3. **Segredo Isolado (`0itocore-gates-secrets`)**: `TELEGRAM_BOT_TOKEN` é armazenado exclusivamente no `0itocore-gates-secrets` do mesmo Nexus (via `0ITO_SECRETS_URL` / `0ITO_SECRETS_TOKEN`) — nunca em `config.json`.
4. **Web UI Embutida (Regra 11) & `SKILL.md` (Regra 12)**: Servir `GET /` (caminhos relativos), `GET /health`, `GET /docs`, `GET /skill.md` e manter presença instantânea SSE no `0itonexus`.
