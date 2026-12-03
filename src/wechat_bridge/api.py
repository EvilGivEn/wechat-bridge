from __future__ import annotations

import asyncio
import hmac
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, TypeVar

from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse

from . import __version__
from .config import BridgeSettings
from .dispatcher import InboundDispatcher
from .mcp_server import build_mcp_server
from .models import (
    AckInboxRequest,
    AckInboxResponse,
    BoundUser,
    BridgeStatusResponse,
    InboxQueryResponse,
    LoginStartResponse,
    OutboundMediaKind,
    SendMediaRequest,
    SendMessageResponse,
    SendTextRequest,
    TypingRequest,
    UpsertBindingRequest,
    normalize_session_id,
)
from .qr import render_qr_png_bytes
from .store import BridgeStore
from .worker import ClientFactory, MediaDownloader, WeChatWorker

LOGGER = logging.getLogger("wechat_bridge.api")
_T = TypeVar("_T")

AUTH_PAGE_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>WeChat Bridge 扫码登录与绑定</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; background: #f5f7fa; color: #1f2937; display: flex; justify-content: center; padding: 40px 16px; margin: 0; }
    .card { background: #fff; border-radius: 14px; box-shadow: 0 8px 28px rgba(0,0,0,0.08); max-width: 440px; width: 100%; padding: 28px; text-align: center; }
    h1 { font-size: 20px; margin: 0 0 8px; }
    .badge { display: inline-block; padding: 4px 12px; border-radius: 999px; font-size: 13px; font-weight: 600; margin-bottom: 16px; }
    .connected { background: #dcfce7; color: #166534; }
    .pending { background: #fef9c3; color: #854d0e; }
    .expired { background: #fee2e2; color: #991b1b; }
    .qr-box { margin: 16px auto; width: 240px; height: 240px; display: flex; align-items: center; justify-content: center; border: 1px solid #e5e7eb; border-radius: 10px; overflow: hidden; background: #fafafa; }
    .qr-box img { width: 100%; height: 100%; object-fit: contain; }
    .code { font-family: monospace; font-size: 24px; letter-spacing: 4px; font-weight: 700; color: #2563eb; background: #eff6ff; padding: 8px 16px; border-radius: 8px; display: inline-block; margin: 8px 0; }
    .key-box { margin: 12px 0; display: none; gap: 8px; justify-content: center; }
    .key-box input { border: 1px solid #d1d5db; border-radius: 8px; padding: 8px 12px; font-size: 14px; width: 220px; }
    button { background: #07c160; color: #fff; border: none; border-radius: 8px; padding: 10px 20px; font-size: 15px; font-weight: 600; cursor: pointer; margin-top: 12px; }
    button:hover { background: #06ad56; }
    .muted { color: #6b7280; font-size: 13px; line-height: 1.5; margin-top: 10px; }
  </style>
</head>
<body>
  <div class="card">
    <h1>WeChat Bridge</h1>
    <div id="badge" class="badge pending">加载中...</div>
    <div id="keyBox" class="key-box">
      <input id="apiKeyInput" type="password" placeholder="输入 API Key" />
      <button style="margin-top:0;padding:8px 14px;" onclick="saveKey()">确认</button>
    </div>
    <div id="content"></div>
    <button id="loginBtn" onclick="startLogin()">发起 / 刷新扫码登录</button>
    <p class="muted" id="footer"></p>
  </div>
  <script>
    const params = new URLSearchParams(location.search);
    let apiKey = params.get("api_key") || sessionStorage.getItem("wb_api_key") || "";
    const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
    const buildQs = () => apiKey ? `?api_key=${encodeURIComponent(apiKey)}` : "";

    function saveKey() {
      apiKey = document.getElementById("apiKeyInput").value.trim();
      if (apiKey) sessionStorage.setItem("wb_api_key", apiKey);
      refreshStatus();
    }

    async function refreshStatus() {
      const qs = buildQs();
      const res = await fetch(`/v1/status${qs}`);
      if (!res.ok) {
        document.getElementById("badge").textContent = "需要 API Key 鉴权";
        document.getElementById("badge").className = "badge expired";
        document.getElementById("keyBox").style.display = "flex";
        return;
      }
      document.getElementById("keyBox").style.display = "none";
      const s = await res.json();
      const badge = document.getElementById("badge");
      const content = document.getElementById("content");
      const footer = document.getElementById("footer");

      badge.textContent = `状态: ${s.state}`;
      badge.className = "badge " + (s.state === "connected" ? "connected" : (s.state === "session_expired" || s.state === "error" ? "expired" : "pending"));

      if (s.state === "qr_pending") {
        content.innerHTML = `<div class="qr-box"><img src="/v1/auth/qr.png${qs}${qs ? '&' : '?'}t=${Date.now()}" alt="QR" /></div>
          <div class="muted">请使用手机微信扫描上方二维码确认登录</div>`;
      } else if (s.state === "pairing") {
        content.innerHTML = `<div class="muted">扫码成功！请在微信中向该机器人发送以下配对码完成激活：</div>
          <div class="code">${esc(s.pairing_code)}</div>`;
      } else if (s.state === "connected") {
        const users = (s.bound_users || []).map(u => `${esc(u.alias)} (${u.has_context_token ? '已激活' : '待发首条消息激活'})`).join(", ");
        content.innerHTML = `<div class="muted">当前账号: <b>${esc(s.active_account_id || '-')}</b><br/>已绑定用户: <b>${users || '无'}</b><br/>未读收件箱: <b>${Number(s.pending_inbox_count) || 0}</b></div>`;
      } else {
        content.innerHTML = `<div class="muted">${esc(s.session_error || "尚未登录微信，点击下方按钮获取登录二维码。")}</div>`;
      }
      footer.textContent = `SSE 订阅数: ${s.sse_subscribers} | 最新序号 seq: ${s.latest_seq}`;
    }

    async function startLogin() {
      await fetch(`/v1/auth/login${buildQs()}`, { method: "POST" });
      await refreshStatus();
    }

    refreshStatus();
    setInterval(refreshStatus, 2500);
  </script>
</body>
</html>
"""


def _extract_request_base_url(request: Request, fallback: str) -> str:
    if fallback and not fallback.startswith(("http://127.0.0.1", "http://localhost")):
        return fallback.rstrip("/")
    return str(request.base_url).rstrip("/")


def _resolve_session_id(primary: str | None, secondary: str | None = None) -> str:
    p = primary.strip() if primary and primary.strip() else None
    s = secondary.strip() if secondary and secondary.strip() else None
    if p and s and p != s:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"路径/查询参数中的 session_id ({p!r}) 与请求体中的 session_id ({s!r}) 不一致",
        )
    try:
        return normalize_session_id(p or s)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


async def _run_worker_call(coro: Awaitable[_T]) -> _T:
    try:
        return await coro
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc


def _verify_key(expected: str | None, request: Request) -> bool:
    if not expected:
        return True
    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        candidate = auth_header[7:].strip()
        if hmac.compare_digest(candidate, expected):
            return True
    header_key = request.headers.get("x-api-key", "").strip()
    if header_key and hmac.compare_digest(header_key, expected):
        return True
    query_key = request.query_params.get("api_key", "").strip()
    if query_key and hmac.compare_digest(query_key, expected):
        return True
    return False


def create_app(
    settings: BridgeSettings | None = None,
    *,
    client_factory: ClientFactory | None = None,
    media_downloader: MediaDownloader | None = None,
) -> FastAPI:
    resolved_settings = settings or BridgeSettings.from_env()
    resolved_settings.ensure_dirs()

    store = BridgeStore(resolved_settings.db_path, resolved_settings.timezone)

    worker_holder: dict[str, WeChatWorker] = {}

    async def _quick_reply(account_id: str, user_id: str, reply_text: str) -> None:
        del account_id
        w = worker_holder.get("worker")
        if w is not None:
            await w.send_text(text=reply_text, to=user_id)

    dispatcher = InboundDispatcher(
        settings=resolved_settings,
        store=store,
        quick_reply_callback=_quick_reply,
    )
    worker = WeChatWorker(
        settings=resolved_settings,
        store=store,
        dispatcher=dispatcher,
        client_factory=client_factory,
        media_downloader=media_downloader,
    )
    worker_holder["worker"] = worker

    mcp_server, mcp_http_app = build_mcp_server(
        settings=resolved_settings,
        store=store,
        worker=worker,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        del app
        await worker.start()
        await dispatcher.start()
        try:
            async with mcp_http_app.router.lifespan_context(mcp_http_app):
                yield
        finally:
            await dispatcher.stop()
            await worker.stop()
            store.close()

    app = FastAPI(
        title="WeChat Bridge",
        version=__version__,
        description="Bidirectional WeChat iLink communication gateway (REST + SSE + Webhook + MCP) for AI Agents",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.store = store
    app.state.dispatcher = dispatcher
    app.state.worker = worker
    app.state.mcp_server = mcp_server

    async def require_auth(request: Request) -> None:
        if not _verify_key(resolved_settings.api_key, request):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing API key",
            )

    @app.middleware("http")
    async def protect_mcp_endpoint(request: Request, call_next: Any) -> Response:
        if request.url.path.startswith("/mcp") and not _verify_key(resolved_settings.api_key, request):
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "Invalid or missing API key"},
            )
        return await call_next(request)

    # ---- Health & Status ----

    @app.get("/v1/health")
    async def health() -> dict[str, Any]:
        return {
            "ok": True,
            "state": worker.state,
            "active_account_id": worker.active_account_id,
        }

    @app.get("/v1/status", response_model=BridgeStatusResponse, dependencies=[Depends(require_auth)])
    async def get_status() -> BridgeStatusResponse:
        return await worker.get_status()

    # ---- Auth & QR Pairing ----

    @app.get("/v1/auth", response_class=HTMLResponse)
    async def auth_page() -> HTMLResponse:
        return HTMLResponse(content=AUTH_PAGE_HTML)

    @app.post("/v1/auth/login", response_model=LoginStartResponse, dependencies=[Depends(require_auth)])
    async def start_login(request: Request) -> LoginStartResponse:
        base = _extract_request_base_url(request, resolved_settings.public_base_url)
        return await worker.start_login_flow(public_base_url=base)

    @app.get("/v1/auth/qr.png", dependencies=[Depends(require_auth)])
    async def get_qr_png() -> Response:
        if not worker.qrcode_content:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="当前没有正在等待扫描的登录二维码，请先 POST /v1/auth/login",
            )
        png_bytes = render_qr_png_bytes(worker.qrcode_content)
        return Response(
            content=png_bytes,
            media_type="image/png",
            headers={"Cache-Control": "no-store, max-age=0"},
        )

    # ---- Bindings Management ----

    @app.get("/v1/bindings", response_model=list[BoundUser], dependencies=[Depends(require_auth)])
    async def list_bindings() -> list[BoundUser]:
        status_resp = await worker.get_status()
        return status_resp.bound_users

    @app.post("/v1/bindings", response_model=BoundUser, dependencies=[Depends(require_auth)])
    async def upsert_binding(payload: UpsertBindingRequest) -> BoundUser:
        account_id = payload.account_id or worker.active_account_id
        if not account_id:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="缺少 account_id 且当前尚未登录任何微信机器人账号",
            )
        return store.upsert_binding(
            alias=payload.alias,
            account_id=account_id,
            user_id=payload.user_id,
            is_default=payload.is_default,
        )

    @app.delete("/v1/bindings/{alias}", dependencies=[Depends(require_auth)])
    async def delete_binding(alias: str) -> dict[str, Any]:
        if not store.delete_binding(alias):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"未找到绑定别名: {alias}")
        return {"ok": True, "deleted": alias}

    # ---- Outbound Messaging ----

    @app.post("/v1/messages/send", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    @app.post("/v1/messages/send/{session_id}", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    async def send_text(payload: SendTextRequest, session_id: str | None = None) -> SendMessageResponse:
        sid = _resolve_session_id(session_id, payload.session_id)
        return await _run_worker_call(worker.send_text(text=payload.text, to=payload.to, session_id=sid))

    @app.post("/v1/messages/send-media", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    @app.post(
        "/v1/messages/send-media/{session_id}",
        response_model=SendMessageResponse,
        dependencies=[Depends(require_auth)],
    )
    async def send_media(payload: SendMediaRequest, session_id: str | None = None) -> SendMessageResponse:
        sid = _resolve_session_id(session_id, payload.session_id)
        return await _run_worker_call(
            worker.send_media(
                media_type=payload.media_type,
                source_url=payload.source_url,
                content_base64=payload.content_base64,
                local_path=payload.local_path,
                filename=payload.filename,
                mime_type=payload.mime_type,
                caption=payload.caption,
                to=payload.to,
                session_id=sid,
            )
        )

    @app.post("/v1/messages/upload", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    @app.post("/v1/messages/upload/{session_id}", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    async def upload_and_send_media(
        file: UploadFile = File(...),
        media_type: OutboundMediaKind = Form("file"),
        caption: str | None = Form(None),
        to: str | None = Form(None),
        form_session_id: str | None = Form(None, alias="session_id"),
        session_id: str | None = None,
    ) -> SendMessageResponse:
        sid = _resolve_session_id(session_id, form_session_id)
        safe_name = Path(file.filename or "upload.bin").name
        temp_path = resolved_settings.outbound_temp_dir / f"{uuid.uuid4().hex[:10]}_{safe_name}"
        try:
            temp_path.write_bytes(await file.read())
            return await _run_worker_call(
                worker.send_media(
                    media_type=media_type,
                    local_path=temp_path,
                    filename=safe_name,
                    mime_type=file.content_type,
                    caption=caption,
                    to=to,
                    session_id=sid,
                )
            )
        finally:
            temp_path.unlink(missing_ok=True)

    @app.post("/v1/messages/typing", response_model=SendMessageResponse, dependencies=[Depends(require_auth)])
    async def set_typing(payload: TypingRequest) -> SendMessageResponse:
        return await _run_worker_call(worker.set_typing(typing=payload.typing, to=payload.to))

    # ---- Inbound Queue, SSE Stream, and Media Download ----

    @app.get("/v1/inbox", response_model=InboxQueryResponse, dependencies=[Depends(require_auth)])
    @app.get("/v1/inbox/{session_id}", response_model=InboxQueryResponse, dependencies=[Depends(require_auth)])
    async def get_inbox(
        request: Request,
        after_seq: int = Query(0, ge=0),
        unread_only: bool = Query(False),
        limit: int = Query(50, ge=1, le=500),
        session_id: str | None = None,
    ) -> InboxQueryResponse:
        sid = _resolve_session_id(session_id)
        base = _extract_request_base_url(request, resolved_settings.public_base_url)
        events = store.query_inbox(
            after_seq=after_seq,
            unread_only=unread_only,
            limit=limit,
            public_base_url=base,
            session_id=sid,
        )
        return InboxQueryResponse(
            events=events,
            latest_seq=store.latest_seq(),
            pending_count=store.count_pending(sid),
        )

    @app.post("/v1/inbox/ack", response_model=AckInboxResponse, dependencies=[Depends(require_auth)])
    @app.post("/v1/inbox/{session_id}/ack", response_model=AckInboxResponse, dependencies=[Depends(require_auth)])
    async def ack_inbox(payload: AckInboxRequest, session_id: str | None = None) -> AckInboxResponse:
        sid = _resolve_session_id(session_id)
        try:
            acked = store.ack_events(seqs=payload.seqs, up_to_seq=payload.up_to_seq, session_id=sid)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return AckInboxResponse(
            acked_count=acked,
            pending_count=store.count_pending(sid),
        )

    @app.get("/v1/events", dependencies=[Depends(require_auth)])
    @app.get("/v1/events/{session_id}", dependencies=[Depends(require_auth)])
    async def sse_events(
        request: Request,
        after_seq: int | None = Query(None, ge=0),
        unread_only: bool = Query(False),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        session_id: str | None = None,
    ) -> StreamingResponse:
        sid = _resolve_session_id(session_id)
        resolved_after = after_seq
        if resolved_after is None and last_event_id and last_event_id.strip().isdigit():
            resolved_after = int(last_event_id.strip())
        if resolved_after is None:
            resolved_after = 0

        base = _extract_request_base_url(request, resolved_settings.public_base_url)

        async def _event_generator() -> AsyncIterator[str]:
            sub_iter = dispatcher.subscribe(
                after_seq=resolved_after,
                unread_only=unread_only,
                public_base_url=base,
                session_id=sid,
            ).__aiter__()

            next_task: asyncio.Task[Any] | None = None
            try:
                yield ": connected\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    if next_task is None:
                        next_task = asyncio.create_task(sub_iter.__anext__())

                    done, _ = await asyncio.wait({next_task}, timeout=15.0)
                    if not done:
                        yield ": keepalive\n\n"
                        continue

                    try:
                        event = next_task.result()
                    except StopAsyncIteration:
                        break
                    finally:
                        next_task = None

                    data_json = event.model_dump_json()
                    yield f"id: {event.seq}\nevent: {event.event_type}\ndata: {data_json}\n\n"
            finally:
                if next_task is not None and not next_task.done():
                    next_task.cancel()
                    try:
                        await next_task
                    except (asyncio.CancelledError, StopAsyncIteration):
                        pass
                await sub_iter.aclose()  # type: ignore[attr-defined]

        return StreamingResponse(
            _event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.get("/v1/media/{media_id}", dependencies=[Depends(require_auth)])
    async def download_media(media_id: str) -> FileResponse:
        record = store.get_media_record(media_id)
        if record is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="媒体附件不存在")
        full_path = (resolved_settings.media_dir / record.rel_path).resolve()
        media_root = resolved_settings.media_dir.resolve()
        if not full_path.is_relative_to(media_root) or not full_path.exists():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="媒体文件已丢失")
        return FileResponse(
            path=full_path,
            media_type=record.mime_type,
            filename=record.filename,
        )

    # Mount Streamable HTTP MCP routes onto the root router (serves /mcp without 307 trailing-slash redirects)
    for route in mcp_http_app.routes:
        app.router.routes.append(route)

    return app
