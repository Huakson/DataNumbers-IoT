# Integration smoke

End-to-end check through the api-gateway. Registers a throwaway tenant
via `/api/auth/register-user`, logs in, walks every CRUD surface the
SPA depends on (templates, devices, scenarios, rules), asserts the new
`/api/data/dashboard` snapshot returns a valid shape, refreshes the
access token, and (optionally) pings the WebSocket stream.

## Run

```bash
docker compose up -d --build
BASE=http://localhost:8080 bash scripts/integration/smoke.sh
```

Requires `curl` and `jq`. `websocat` is optional; if present the
script attempts a 3-second WebSocket upgrade against `/api/stream`.

## Resetting state

Each run is isolated by a Unix timestamp in the email / company name,
so re-running never collides. Cleanup at the end of the script removes
the rule, scenario, device, and template; the user/tenant are left
behind so you can re-login and inspect.

## Troubleshooting

| Failure | Likely cause | Fix |
|---|---|---|
| `no token in login response` | auth-api not healthy or `data.token` shape changed | `docker compose logs auth-api`; verify `auth/internal/handlers/user/login/login.go` still emits `gin.H{"token": access, "refresh_token": refresh}` under `utils.APIResponse` |
| `dashboard window unexpected` | data-management not rebuilt with the new `internal/dashboard` package | `docker compose up -d --build data-management` |
| `gateway responded (0)` | gateway-emqx healthy but no MQTT clients have connected yet | benign |
| `refresh did not issue new token` | `/api/auth/refresh` payload field mismatch | confirm body is `{"refresh_token": "..."}` |
