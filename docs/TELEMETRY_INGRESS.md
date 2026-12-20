# Machine telemetry ingress

How production-machine readings reach the platform. Mirrors Fleet’s ST-901 /
ingest runbook shape for operators and relay vendors.

## Ownership

| Layer | Owner | Role |
|-------|--------|------|
| Schema (`mes_iot_devices`, `mes_machine_telemetry`, `mes_machine_oee_daily`) | **iag-mes** | Migrations, CMMS + production read APIs |
| Device registry + API keys | **iag-mes** `POST /api/v1/iot/devices` | Issue/rotate Bearer keys |
| HTTP / MTP ingest | **machine-telemetry** (private) | Persist hypertable rows, hot-state fold |
| Public path | **API gateway** | `POST /api/v1/mes/api/iot/readings` → ingest `/api/iot/readings` |

MES owns production-machine IoT for both the CMMS and iag-production. The edge
service is a private worker, not a second product surface.

## HTTP path (preferred)

1. Create or rotate a device key in MES (`issueKey=true`, bind `assetTag` to
   `mes_assets.tag`).
2. Ask `GET /api/v1/iot/ingestion` for the URL to program into the relay.
   - Requires `MACHINE_TELEMETRY_INGEST_URL` on the MES deployment (gateway
     origin or direct ingest origin). Unset ⇒ guide reports `configured: false`
     instead of inventing a compose-internal hostname.
3. `POST` JSON (object or array ≤ 1000) with `Authorization: Bearer <api-key>`.

Gateway rewrite (must stay registered **before** `/api/v1/mes`):

```text
POST /api/v1/mes/api/iot/readings  →  machine-telemetry  POST /api/iot/readings
```

Gateway policy: `POST` is public at the JWT layer; the device API key authenticates.

Direct ingest also serves `POST /v1/readings` — **not** routed by the gateway.
Program relays against `/api/iot/readings` (or the gateway URL that rewrites to it).

## Hardening (Fleet parity)

- `search_path` pinned to `mes, public` (override `PG_SEARCH_PATH`) so writes
  do not land in `public` while MES reads `mes.*`.
- Boot asserts `mes_machine_telemetry` resolves on the telemetry pool.
- `/ready` pings Postgres (`database: true|false`).
- Request body capped at 8 MiB; batch capped at 1000 readings.
- Read / write timeouts on the HTTP server.

## Reads (MES)

| Endpoint | Permission |
|----------|------------|
| `GET /api/v1/assets/:tag/machine-readings/latest` | `mes.view_telemetry` |
| `GET /api/v1/assets/:tag/machine-readings?from=&to=` | `mes.view_telemetry` |
| `GET /api/v1/assets/:tag/machine-oee?from=&to=` | `mes.view_telemetry` |

EAV `GET /assets/:tag/telemetry` remains the lightweight metric store updated
on ingest hot-state; hypertable endpoints are the full timeseries / OEE path.

## MTP (TCP)

Binary Machine Telemetry Protocol on `:5037` (`cmd/gateway`). Same device keys
and hypertable. See the service README for framing and CRC.

## Downstream

- Aggregator (`cmd/aggregate`) → `mes_machine_oee_daily` + auto `mes_downtime_events`
- Outbox → Kafka (`mes.machine.state`, downtime) for iag-production
