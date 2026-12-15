"""FastAPI control plane for SignalPulse (port 8001)."""

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from pathlib import Path

from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ValidationError

from signalpulse import __service_name__, __version__
from signalpulse.roi_and_reports import build_roi_router
from signalpulse.models import DealAction, DealStatus, InboundReplyEvent
from signalpulse.service import ServiceError, SignalPulseService


class ActionRequest(BaseModel):
    action: DealAction
    body: str | None = None
    override_guard: bool = False


def _http_error(exc: ServiceError) -> HTTPException:
    return HTTPException(status_code=exc.status_code, detail=exc.detail)


def _lower_headers(request: Request) -> dict[str, str]:
    return {k.lower(): v for k, v in request.headers.items()}


def create_app(service: SignalPulseService | None = None, start_workers: bool = True) -> FastAPI:
    svc = service or SignalPulseService.create()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_workers:
            svc.start_workers()
        try:
            yield
        finally:
            svc.stop_workers()

    app = FastAPI(
        title="SignalPulse Engine",
        description="Autonomous Deal-Intelligence, Objection AI Council & Sales Co-Pilot (Milestone 1)",
        version=__version__,
        lifespan=lifespan,
    )
    app.state.service = svc
    app.include_router(build_roi_router(svc))

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def deal_room() -> HTMLResponse:
        return HTMLResponse((Path(__file__).parent / "static" / "index.html").read_text(encoding="utf-8"))

    # ------------------------------------------------------------------ read endpoints
    @app.get("/health")
    def health() -> dict[str, Any]:
        return svc.health()

    @app.get("/api/v1/workers")
    def workers() -> dict[str, Any]:
        return {"workers": svc.workers_view()}

    @app.get("/api/v1/deals/pending")
    def deals_pending(limit: int = Query(200, ge=1, le=1000)) -> dict[str, Any]:
        deals = svc.storage.list_deals(DealStatus.PENDING_APPROVAL.value, limit)
        return {"count": len(deals), "deals": [d.model_dump(mode="json") for d in deals]}

    @app.get("/api/v1/deals/all")
    def deals_all(limit: int = Query(200, ge=1, le=1000)) -> dict[str, Any]:
        deals = svc.storage.list_deals(None, limit)
        return {"count": len(deals), "deals": [d.model_dump(mode="json") for d in deals]}

    @app.get("/api/v1/deals/{deal_id}")
    def deal_detail(deal_id: str) -> dict[str, Any]:
        pkg = svc.storage.get_deal(deal_id)
        if pkg is None:
            raise HTTPException(status_code=404, detail=f"deal {deal_id} not found")
        return pkg.model_dump(mode="json")

    @app.get("/api/v1/cadence/states")
    def cadence_states(state: str | None = None) -> dict[str, Any]:
        rows = svc.storage.list_cadence(state)
        return {"count": len(rows), "leads": rows}

    @app.get("/api/v1/briefs")
    def briefs() -> dict[str, Any]:
        rows = svc.storage.list_briefs()
        return {"count": len(rows), "briefs": rows}

    @app.get("/api/v1/config")
    def get_config() -> dict[str, Any]:
        return svc.get_config().model_dump(mode="json")

    @app.put("/api/v1/config")
    def put_config(patch: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            return svc.update_config(patch).model_dump(mode="json")
        except ServiceError as exc:
            raise _http_error(exc) from exc

    # ------------------------------------------------------------------ ingestion
    reply_schema = {
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": InboundReplyEvent.model_json_schema()}},
        }
    }

    @app.post("/api/v1/events/reply-triaged", openapi_extra=reply_schema)
    async def reply_triaged(request: Request) -> JSONResponse:
        raw = await request.body()
        try:
            svc.verify_inbound_signature(raw, _lower_headers(request))
        except ServiceError as exc:
            raise _http_error(exc) from exc
        try:
            data = json.loads(raw or b"{}")
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="body is not valid JSON") from exc
        if isinstance(data, dict) and data.get("event_type") == "reply.triaged" and isinstance(data.get("data"), dict):
            data = data["data"]  # accept the RelayGuard envelope form
        try:
            event = InboundReplyEvent.model_validate(data)
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail=json.loads(exc.json())) from exc
        try:
            outcome = await asyncio.to_thread(svc.handle_reply_triaged, event)
        except ServiceError as exc:
            raise _http_error(exc) from exc
        code = {"processed": 201, "processing": 202, "queued_global_pause": 202}.get(outcome["status"], 200)
        return JSONResponse(status_code=code, content=outcome)

    @app.post("/api/v1/deals/{deal_id}/action")
    def deal_action(deal_id: str, req: ActionRequest) -> dict[str, Any]:
        try:
            return svc.apply_action(deal_id, req.action, req.body, req.override_guard)
        except ServiceError as exc:
            raise _http_error(exc) from exc

    @app.post("/api/v1/webhooks/calendar-booked")
    async def calendar_booked(request: Request) -> dict[str, Any]:
        raw = await request.body()
        try:
            svc.verify_calendar_signature(raw, _lower_headers(request))
        except ServiceError as exc:
            raise _http_error(exc) from exc
        try:
            payload = json.loads(raw or b"{}")
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="body is not valid JSON") from exc
        if not isinstance(payload, dict):
            raise HTTPException(status_code=422, detail="body must be a JSON object")
        try:
            return await asyncio.to_thread(svc.handle_calendar_booking, payload)
        except ServiceError as exc:
            raise _http_error(exc) from exc

    # ------------------------------------------------------------------ Milestone 2: RelayGuard bridge
    @app.get("/api/v1/bridge/status")
    def bridge_status() -> dict[str, Any]:
        return svc.bridge_status()

    @app.post("/api/v1/bridge/sync-demo")
    def bridge_sync_demo(payload: dict[str, Any] | None = Body(default=None)) -> dict[str, Any]:
        try:
            return svc.bridge.sync_demo(payload or {})
        except ServiceError as exc:
            raise _http_error(exc) from exc

    @app.get("/api/v1/bridge/dead-letters")
    def bridge_dead_letters(status: str | None = None, limit: int = Query(100, ge=1, le=500)) -> dict[str, Any]:
        rows = svc.m2.dlq_list(status, limit)
        return {"count": len(rows), "dead_letters": rows}

    @app.post("/api/v1/bridge/dead-letters/{dlq_id}/requeue")
    def bridge_requeue(dlq_id: int) -> dict[str, Any]:
        try:
            return {"dead_letter": svc.bridge.requeue_dead_letter(dlq_id)}
        except ServiceError as exc:
            raise _http_error(exc) from exc

    # ------------------------------------------------------------------ Milestone 2: Telegram co-pilot
    @app.get("/api/v1/telegram/status")
    def telegram_status() -> dict[str, Any]:
        return svc.telegram_status()

    @app.post("/api/v1/telegram/webhook")
    async def telegram_webhook(request: Request) -> dict[str, Any]:
        bot = svc.telegram
        if not bot.enabled:
            raise HTTPException(status_code=503, detail="telegram co-pilot is not configured")
        if bot.mode != "webhook":
            raise HTTPException(status_code=409, detail="telegram co-pilot is running in polling mode")
        if not bot.verify_webhook_secret(request.headers.get("x-telegram-bot-api-secret-token")):
            raise HTTPException(status_code=401, detail="invalid telegram webhook secret")
        try:
            update = json.loads(await request.body() or b"{}")
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="body is not valid JSON") from exc
        if not isinstance(update, dict):
            raise HTTPException(status_code=422, detail="body must be a JSON object")
        outcome = await asyncio.to_thread(bot.handle_update, update)
        return {"ok": True, "outcome": outcome}

    # ------------------------------------------------------------------ live telemetry
    @app.websocket("/ws/telemetry")
    async def telemetry(websocket: WebSocket) -> None:
        await websocket.accept()
        sub = svc.bus.subscribe()
        await websocket.send_json({
            "type": "telemetry.connected", "service": __service_name__, "version": __version__,
            "recent": svc.bus.history(20),
        })

        async def pump() -> None:
            while True:
                message = sub.get_nowait()
                if message is None:
                    await asyncio.sleep(0.05)
                    continue
                await websocket.send_json(message)

        async def listen() -> None:
            try:
                while True:
                    await websocket.receive_text()
            except (WebSocketDisconnect, Exception):
                return

        tasks = [asyncio.ensure_future(pump()), asyncio.ensure_future(listen())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except Exception:
            pass
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            svc.bus.unsubscribe(sub)

    return app


def get_app() -> FastAPI:
    """ASGI factory entry point: ``uvicorn signalpulse.api:get_app --factory``."""
    return create_app()
