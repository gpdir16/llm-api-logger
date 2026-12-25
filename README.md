# llm-api-logger

Proxies the OpenAI-compliant endpoint as is, and leaves the request/response as a UTC-dated JSONL.

Add the endpoint in the dashboard. The client `baseURL` is `http://host:49342/{name}`.

Each endpoint has a retry count from 1 to 256. When upstream returns 429, 5xx, or the request fails to connect, the proxy waits 1 second and sends the request again, up to that many retries. The client receives only the final outcome, and every attempt is written to the log with an `attempt` number.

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
