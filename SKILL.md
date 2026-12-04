---
name: 0itocore-gates-telegram
service: 0itocore-gates-telegram
version: 0.1.0
kind: gate
description: Gate bidirecional declarativo para Telegram (mensagens, alarmes/alertas, botões interativos single-use, prompt_reply correlacionado, allowlist e roteamento por comandos/grupos) sem regras de negócio.
capabilities:
  - telegram.send
  - telegram.alert
  - telegram.buttons.interactive
  - telegram.prompt.reply
  - telegram.inbound.routing
base_url_env: 0ITO_TELEGRAM_URL
skill_endpoint: /skill.md
docs_endpoint: /docs
health_endpoint: /health
---

# Skill: `0itocore-gates-telegram`

Use este serviço para enviar mensagens, alarmes, alertas ou solicitações interativas (botões de aprovação / perguntas com resposta) ao Telegram do contexto ativo, **sem precisar conhecer `chat_id` nem grupos**.

## Regras de Uso para Agentes de IA
1. **Use sempre `channel` lógico** (ex.: `"alerts.critical"`, `"finance.daily"`, `"hitl.approvals"`, `"general"`). O mapeamento para `chat_id` / grupo / tópico fica na configuração do Telegram Gate.
2. **Botões interativos (`buttons`)**: informe `label`, `action_id`, `reply_topic`, `target_service`, `correlation_id`, `context`, `ttl_secs` e `single_use: true`. Quando o humano clicar, o Telegram Gate devolverá o evento com `context` e `correlation_id` diretamente no `0itonexus`.
3. **Perguntas com resposta (`prompt_reply`)**: informe `correlation_id`, `reply_topic` e `target_service`. A resposta de texto do usuário será devolvida correlacionada ao serviço solicitante.

## Endpoints Principais
- `POST /api/v1/send` — enfileira e envia mensagem declarativa (`channel`, `severity`, `text`, `silent`, `buttons`, `prompt_reply`).
- `GET /api/v1/admin/channels` / `POST /api/v1/admin/channels` — gerencia mapeamento de canais lógicos → `chat_id` + `thread_id`.
- `GET /api/v1/admin/allowlist` / `POST /api/v1/admin/allowlist` — gerencia usuários/chats autorizados (`owner` | `family` | `readonly`).
- `GET /api/v1/admin/routes` / `POST /api/v1/admin/routes` — gerencia regras de roteamento de entrada (`/comandos`, grupos, tópicos → `target_service` + `topic` no `0itonexus`).
- `POST /api/v1/admin/token` — grava `TELEGRAM_BOT_TOKEN` diretamente no `0itocore-gates-secrets` do contexto.
