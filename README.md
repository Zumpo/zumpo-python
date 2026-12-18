# zumpo

Official Python client for the [zumpo](https://zumpo.io) social publishing,
messaging, and conversion events API.

## Install

```bash
pip install zumpo
```

Requires Python 3.9 or newer. The only dependency is `httpx`.

## Quickstart

Set `ZUMPO_API_KEY` in your environment (or pass `api_key="..."` explicitly) and
use resource namespaces on either `ZumpoClient` or `AsyncZumpoClient`:

```python
from zumpo import ZumpoClient

# Reads ZUMPO_API_KEY from the environment automatically.
with ZumpoClient() as zumpo:
    profile = zumpo.profiles.create_profile(
        body={"name": "Acme Corp", "timezone": "Europe/Istanbul"},
    )

    same = zumpo.profiles.get_profile(path={"profileId": profile["id"]})

    for post in zumpo.paginate("listPosts", query={"limit": 50}):
        print(post["id"], post["status"])
```

Full documentation: https://docs.zumpo.io

## Async client

`AsyncZumpoClient` uses `httpx.AsyncClient` and exposes the same resource
namespaces, `request()`, `paginate()`, `track()`, retry, backoff, and
idempotency behaviour:

```python
import asyncio
from zumpo import AsyncZumpoClient


async def main() -> None:
    async with AsyncZumpoClient() as zumpo:
        profile = await zumpo.profiles.create_profile(
            body={"name": "Acme Corp", "timezone": "UTC"},
        )
        async for post in zumpo.paginate("listPosts", query={"limit": 50}):
            print(post["id"])


asyncio.run(main())
```

## Resource namespaces & direct calls

Every JSON API operation is grouped into snake_case resource namespaces matching
`@zumpo/sdk` (`zumpo.profiles`, `zumpo.posts`, `zumpo.accounts`, `zumpo.sms`,
`zumpo.verify`, `zumpo.events`, and more):

```python
zumpo.sms.send_sms(body={"to": "+14155550199", "body": "Hello from zumpo"})
zumpo.verify.create_verification(body={"to": "+14155550199", "channel": "sms"})
```

You can also invoke any operation directly by its `operationId` with
`zumpo.request(operation_id, ...)`. `zumpo.OPERATIONS` lists every operation
with its method, path, and parameters, and `OperationId` is a `Literal` type so
type checkers flag misspelt operation names.

- `path=` fills path parameters (`{"profileId": ...}`), `query=` adds query
  parameters, `body=` is sent as JSON.
- Responses are returned as parsed JSON (`dict` / `list`).
- Every non-`GET` request carries an `Idempotency-Key`. The same key is reused
  across automatic retries; pass `idempotency_key=` to keep it stable across
  process restarts.
- `429` and `5xx` are retried (default 2 retries, honouring `Retry-After`);
  `4xx` is not.

## Conversion events (`track`)

Use `track()` (available on both `ZumpoClient` and `AsyncZumpoClient`) to send
server-side conversion events via `POST /v1/events`. It automatically reads
`ZUMPO_PROFILE_ID` when `profile_id` is omitted, generates a UUID
`Idempotency-Key` and `event_id` when omitted, and rejects pre-hashed SHA-256
PII or millisecond timestamps before making a network call:

```python
result = zumpo.track(
    "Purchase",
    profile_id="prof_123",  # optional if ZUMPO_PROFILE_ID is set
    value=99.5,
    currency="USD",
    user={
        "email": "buyer@example.com",  # pass raw email; zumpo hashes per platform
        "phone": "+14155550199",
        "ip": "203.0.113.10",
        "fbc": "fb.1.1700000000.AbCdEf",
    },
    source_url="https://shop.example.com/checkout",
    action_source="web",
)
print(result["event_id"], result["response"])
```

## Authentication

Pass at most one explicit credential: `api_key=` or `session_token=`. When
neither is passed, `ZumpoClient()` and `AsyncZumpoClient()` fall back to the
`ZUMPO_API_KEY` environment variable.

## Errors

```python
from zumpo import ZumpoApiError, ZumpoConnectionError

try:
    zumpo.profiles.create_profile(body={"name": "", "timezone": "UTC"})
except ZumpoApiError as error:
    print(error.status, error.code, error.request_id)
except ZumpoConnectionError:
    ...  # the API was never reached
```

## Webhooks

Verify with the **raw** request body:

```python
import os
from zumpo import construct_webhook_event, ZumpoSignatureError

event = construct_webhook_event(
    raw_body=request.get_data(),          # exact bytes received
    headers=dict(request.headers),
    secret=os.environ["ZUMPO_WEBHOOK_SECRET"],
)
```

Signatures are `HMAC-SHA256(timestamp + "." + raw_body)` in lowercase hex, with
a five-minute tolerance window.

## Pricing

- Your first **2 connected accounts** on Zumpo are **free permanently**.
- **Live X (Twitter) publishing** is billed separately due to upstream X API pass-through costs.

## Development

`src/zumpo/_generated.py` and `src/zumpo/_resources.py` are generated from the
Zumpo OpenAPI specification.

Install the package with dev dependencies and run the test suite:

```bash
pip install -e ".[dev]"
PYTHONPATH=src pytest tests
```

## License

[MIT](./LICENSE)
