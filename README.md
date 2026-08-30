# llm-api-logger

Proxies the OpenAI-compliant endpoint as is, and leaves the request/response as a UTC-dated JSONL.

Add the endpoint in the dashboard. The client `baseURL` is `http://host:49342/{name}`.

## Example

```text
http://localhost:49342/asdfasdfasgwargasdfasfd/chat/completions
  -> https://api.openai.com/v1/chat/completions
```

## How to run

```bash
bun run index.ts
# or
docker compose up --build
```

- Dashboard: http://localhost:49342
- Logs: `data/logs/YYYY-MM-DD.jsonl` (UTC)
- Tapping a row opens the raw request/response.
