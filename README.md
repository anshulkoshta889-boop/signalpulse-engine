# SignalPulse - Autonomous Deal-Intelligence, Objection AI Council & Sales Co-Pilot

Open-source Python microservice that turns triaged email replies into approval-ready deal packages:
company dossier, two AI-drafted replies, hallucination-guarded, with a live Deal Room dashboard.

## Architecture

```mermaid
flowchart LR
    RG[RelayGuard :8000] -- reply.triaged webhook / Redis Streams --> SP
    subgraph SP[SignalPulse :8001]
      API[FastAPI control plane] --> CI[ContextIntelWorker]
      CI --> DC[DealCouncilWorker + Objection Council]
      DC --> ST[(SQLite ledger)]
      WD[CadenceWatchdog] --> ST
      API --> ROI[ROI + Executive Reports]
      API --> UI[Deal Room UI GET /]
    end
    DC -- outbound webhooks --> RG
    CAL[Cal.com] -- calendar-booked --> API
    TG[Telegram Co-Pilot] <--> API
    UI <-- WS /ws/telemetry --> API
```

## Engineering highlights
- Supervised worker pool with automatic revival, claim recovery and per-worker backoff
- Hallucination guard on every draft; violations are counted as "blocks prevented"
- Cadence kill-switch: replies pause sequences, unsubscribes auto-mute, referrals are extracted
- Dual transport bridge: HTTP webhooks, or Redis Streams when `REDIS_URL` is set
- Zero-build dashboard: single HTML file, Tailwind CDN, vanilla JS, WebSocket with REST fallback
- Offline-capable: simulated council runs without any API key

## ROI & SaaS savings
| | Legacy seat-based stack | SignalPulse |
|---|---|---|
| Monthly cost | $1,200 | $0 + infra (`SIGNALPULSE_INFRA_COST_USD`) |
| Annual | $14,400 | savings of $14,400 at zero infra |

Pipeline value = sum(intent score x `SIGNALPULSE_AVG_DEAL_VALUE_USD`) over non-stopped deals + booked calls x avg deal value.

## Quickstart
Docker (SignalPulse + RelayGuard):
```bash
cp .env.example .env
docker compose up --build
```
Local:
```bash
pip install -r requirements.txt
python run.py --fresh --port 8001
```
Open http://localhost:8001 for the Deal Room, http://localhost:8001/docs for OpenAPI. Run tests: `pytest`.

## API
| Method | Path | Purpose |
|---|---|---|
| GET | `/` | Deal Room dashboard |
| GET | `/health`, `/api/v1/workers` | Health, worker status |
| GET | `/api/v1/deals/pending`, `/deals/all`, `/deals/{id}` | Deal queue |
| POST | `/api/v1/deals/{id}/action` | Approve / mute |
| POST | `/api/v1/events/reply-triaged` | Ingest triaged reply |
| POST | `/api/v1/webhooks/calendar-booked` | Cal.com booking |
| GET | `/api/v1/cadence/states`, `/api/v1/briefs` | Cadence, battlecards |
| GET/PUT | `/api/v1/config` | Runtime config |
| GET | `/api/v1/roi/metrics` | Revenue and savings telemetry |
| GET | `/api/v1/reports/executive-summary` | White-label report (Markdown + JSON) |
| GET/POST | `/api/v1/bridge/*` | RelayGuard bridge |
| GET/POST | `/api/v1/telegram/*` | Telegram co-pilot |
| WS | `/ws/telemetry` | Live event stream |
