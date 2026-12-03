from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

import httpx
import uvicorn

from .api import create_app
from .config import BridgeSettings, should_trust_proxy_env
from .models import ANONYMOUS_SESSION_ID, normalize_session_id
from .qr import render_qr_ascii


def _setup_logging(level_name: str = "INFO") -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        stream=sys.stdout,
    )


def _resolve_client_endpoint(args: argparse.Namespace) -> tuple[str, dict[str, str], bool]:
    settings = BridgeSettings.from_env(data_dir_override=args.data_dir)
    env_url = os.environ.get("WECHAT_BRIDGE_SERVER_URL", "").strip()
    server_url = (args.server or env_url or f"http://127.0.0.1:{settings.port}").rstrip("/")
    api_key = args.api_key or settings.api_key
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    return server_url, headers, should_trust_proxy_env(server_url)


def _open_sync_client(args: argparse.Namespace, *, timeout: float = 15.0) -> httpx.Client:
    server_url, headers, trust_env = _resolve_client_endpoint(args)
    return httpx.Client(
        base_url=server_url,
        headers=headers,
        timeout=timeout,
        trust_env=trust_env,
    )


def _session_suffix(args: argparse.Namespace, *, ack: bool = False) -> str:
    raw = getattr(args, "session", None)
    try:
        sid = normalize_session_id(raw)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    if sid == ANONYMOUS_SESSION_ID and not raw:
        return "/ack" if ack else ""
    return f"/{sid}/ack" if ack else f"/{sid}"


def cmd_serve(args: argparse.Namespace) -> None:
    _setup_logging(args.log_level)
    settings = BridgeSettings.from_env(data_dir_override=args.data_dir)
    if args.host:
        settings.host = args.host
    if args.port:
        settings.port = args.port

    app = create_app(settings)
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        log_level=args.log_level.lower(),
    )


async def _async_login(args: argparse.Namespace) -> None:
    server_url, headers, trust_env = _resolve_client_endpoint(args)
    async with httpx.AsyncClient(
        base_url=server_url,
        headers=headers,
        timeout=30.0,
        trust_env=trust_env,
    ) as client:
        resp = await client.post("/v1/auth/login")
        resp.raise_for_status()
        login_info = resp.json()

        last_qr_content = login_info["qrcode_content"]
        pairing_code = login_info["pairing_code"]

        print("\n=== 请使用手机微信扫描下方二维码登录 ===")
        print(login_info["qr_ascii"])
        print(f"二维码原始链接: {last_qr_content}")
        print(f"浏览器扫码页面: {login_info['auth_page_url']}")
        print(f"一次性绑定配对码: {pairing_code}")
        print("等待扫码确认中 (按 Ctrl+C 取消)...\n")

        announced_pairing = False
        while True:
            await asyncio.sleep(1.5)
            st_resp = await client.get("/v1/status")
            st_resp.raise_for_status()
            st = st_resp.json()
            state = st["state"]

            if state == "qr_pending":
                cur_qr = st.get("qrcode_content")
                if cur_qr and cur_qr != last_qr_content:
                    last_qr_content = cur_qr
                    print("\n=== 二维码已自动刷新，请扫描新二维码 ===")
                    print(render_qr_ascii(cur_qr))
            elif state == "pairing":
                if not announced_pairing:
                    announced_pairing = True
                    code = st.get("pairing_code") or pairing_code
                    print(f"\n扫码登录成功 (account_id={st.get('active_account_id')})！")
                    print(f"请在手机微信中向该机器人发送配对码【{code}】（若为原绑定微信号发送任意消息即可）以激活会话上下文...")
            elif state == "connected":
                print("\n微信登录与用户绑定已完成！")
                print(json.dumps(st, ensure_ascii=False, indent=2))
                return
            elif state in {"error", "session_expired"}:
                raise RuntimeError(f"登录流程中止: {st.get('session_error') or state}")


def cmd_login(args: argparse.Namespace) -> None:
    asyncio.run(_async_login(args))


def cmd_status(args: argparse.Namespace) -> None:
    with _open_sync_client(args) as client:
        resp = client.get("/v1/status")
        resp.raise_for_status()
        print(json.dumps(resp.json(), ensure_ascii=False, indent=2))


def cmd_send(args: argparse.Namespace) -> None:
    suffix = _session_suffix(args)
    with _open_sync_client(args, timeout=60.0) as client:
        if args.file_path:
            fpath = Path(args.file_path)
            if not fpath.exists():
                raise SystemExit(f"文件不存在: {fpath}")
            data: dict[str, Any] = {"media_type": args.media_type}
            if args.text:
                data["caption"] = args.text
            if args.to:
                data["to"] = args.to
            with fpath.open("rb") as fh:
                resp = client.post(
                    f"/v1/messages/upload{suffix}",
                    data=data,
                    files={"file": (fpath.name, fh)},
                )
        else:
            if not args.text:
                raise SystemExit("必须提供消息文本，或通过 --file 指定要发送的图片/文件")
            payload: dict[str, Any] = {"text": args.text}
            if args.to:
                payload["to"] = args.to
            resp = client.post(f"/v1/messages/send{suffix}", json=payload)

        if resp.status_code >= 400:
            raise SystemExit(f"发送失败 (HTTP {resp.status_code}): {resp.text}")
        print(json.dumps(resp.json(), ensure_ascii=False, indent=2))


def cmd_inbox(args: argparse.Namespace) -> None:
    inbox_suffix = _session_suffix(args)
    ack_suffix = _session_suffix(args, ack=True)
    with _open_sync_client(args) as client:
        resp = client.get(
            f"/v1/inbox{inbox_suffix}",
            params={
                "after_seq": args.after_seq,
                "unread_only": args.unread,
                "limit": args.limit,
            },
        )
        resp.raise_for_status()
        body = resp.json()
        print(json.dumps(body, ensure_ascii=False, indent=2))

        if args.ack and body.get("events"):
            max_seq = max(item["seq"] for item in body["events"])
            ack_resp = client.post(f"/v1/inbox{ack_suffix}", json={"up_to_seq": max_seq})
            ack_resp.raise_for_status()
            print("已签收:", json.dumps(ack_resp.json(), ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="wechat-bridge",
        description="WeChat Bridge: 面向 AI Agent 的独立微信双向通信网关 (REST + SSE + Webhook + MCP)",
    )
    parser.add_argument("--data-dir", default=None, help="数据目录路径 (覆盖 WECHAT_BRIDGE_DATA_DIR)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="启动常驻网关服务 (HTTP + SSE + MCP)")
    p_serve.add_argument("--host", default=None, help="监听地址 (默认 0.0.0.0)")
    p_serve.add_argument("--port", type=int, default=None, help="监听端口 (默认 8765)")
    p_serve.add_argument("--log-level", default="INFO", help="日志级别 (默认 INFO)")
    p_serve.set_defaults(func=cmd_serve)

    for p_client_name, p_help in [
        ("login", "向运行中的网关发起扫码登录并在终端展示二维码与配对引导"),
        ("status", "查询网关运行状态与绑定用户列表"),
        ("send", "发送文本或媒体文件到绑定微信用户"),
        ("inbox", "查看或签收收件箱中的入站微信消息"),
    ]:
        p_c = sub.add_parser(p_client_name, help=p_help)
        p_c.add_argument("--server", default=None, help="网关服务地址 (默认 http://127.0.0.1:8765)")
        p_c.add_argument("--api-key", default=None, help="API Key")
        if p_client_name == "login":
            p_c.set_defaults(func=cmd_login)
        elif p_client_name == "status":
            p_c.set_defaults(func=cmd_status)
        elif p_client_name == "send":
            p_c.add_argument("text", nargs="?", default=None, help="要发送的文本（发文件时作为附言）")
            p_c.add_argument("--to", default=None, help="目标用户别名或 user_id (默认 owner)")
            p_c.add_argument("--session", default=None, help="会话 id (1~32 位字母、数字、下划线或连字符)，消息前将加 @id: 前缀")
            p_c.add_argument("--file", dest="file_path", default=None, help="本地图片/文件/视频路径")
            p_c.add_argument(
                "--type",
                dest="media_type",
                choices=["image", "file", "video"],
                default="image",
                help="媒体类型 (配合 --file 使用，默认 image)",
            )
            p_c.set_defaults(func=cmd_send)
        elif p_client_name == "inbox":
            p_c.add_argument("--session", default=None, help="会话 id，仅读取/签收该会话信箱 (默认 anonymous 信箱)")
            p_c.add_argument("--after-seq", type=int, default=0, help="起始序号")
            p_c.add_argument("--unread", action="store_true", help="仅拉取未签收消息")
            p_c.add_argument("--limit", type=int, default=20, help="最大返回条数")
            p_c.add_argument("--ack", action="store_true", help="拉取后自动标记已签收")
            p_c.set_defaults(func=cmd_inbox)

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
