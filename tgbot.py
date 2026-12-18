"""Telegram bots for PANZXGLORY users.

Each web user can register their own Telegram bot (by BotFather token). The owner
links their Telegram chat to the bot with a one-time code shown in the web panel,
then uses /baki and /push in the bot. /push spends the owner's web credits (baki)
and starts the glory squad, exactly like the "Start" button on the web.
"""
import asyncio
import json
import os
import secrets
import time
from typing import Awaitable, Callable, Dict, List, Optional

import aiohttp

API = "https://api.telegram.org"
MAX_BOTS_PER_USER = 3
REGIONS = {"BD", "IND", "ID", "ME", "PK", "VN", "TH", "BR", "SG", "NA", "US", "SAC", "RU", "CIS", "TW", "MY", "PH", "EG"}


class TelegramHub:
    def __init__(self, data_file: str,
                 push_cb: Callable[[str, str, int, str], Awaitable[dict]],
                 credits_cb: Callable[[str], int],
                 log_cb: Callable[[str], None] = print):
        self.data_file = data_file
        self.push_cb = push_cb
        self.credits_cb = credits_cb
        self.log = log_cb
        self.bots: Dict[str, dict] = {}
        self.tasks: Dict[str, asyncio.Task] = {}
        self._load()

    # ---------- storage ----------
    def _load(self):
        try:
            with open(self.data_file, "r", encoding="utf-8") as f:
                self.bots = json.load(f)
        except Exception:
            self.bots = {}

    def _save(self):
        tmp = self.data_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.bots, f, indent=2)
        os.replace(tmp, self.data_file)
        try:
            os.chmod(self.data_file, 0o600)
        except OSError:
            pass

    @staticmethod
    def _mask(token: str) -> str:
        head, _, tail = token.partition(":")
        return f"{head}:{tail[:3]}…{tail[-3:]}" if tail else "…"

    def _public(self, bid: str, b: dict) -> dict:
        return {
            "id": bid,
            "owner": b.get("owner"),
            "username": b.get("username"),
            "name": b.get("name"),
            "token": self._mask(b.get("token", "")),
            "enabled": b.get("enabled", True),
            "linked": len(b.get("chat_ids", [])),
            "link_code": b.get("link_code") if not b.get("chat_ids") else None,
            "running": bid in self.tasks and not self.tasks[bid].done(),
            "error": b.get("error"),
            "pushes": b.get("pushes", 0),
            "added": b.get("added", 0),
        }

    def list(self, owner: Optional[str] = None) -> List[dict]:
        rows = [self._public(i, b) for i, b in self.bots.items() if owner is None or b.get("owner") == owner]
        rows.sort(key=lambda r: r["added"], reverse=True)
        return rows

    # ---------- management ----------
    async def _call(self, session: aiohttp.ClientSession, token: str, method: str, payload: dict = None, timeout: int = 15):
        async with session.post(f"{API}/bot{token}/{method}", json=payload or {},
                                timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            return await r.json(content_type=None)

    async def add_bot(self, owner: str, token: str) -> dict:
        token = (token or "").strip()
        if ":" not in token or len(token) < 20 or not token.split(":")[0].isdigit():
            return {"ok": False, "error": "Token bot tak sah"}
        bid = token.split(":")[0]
        if bid in self.bots:
            return {"ok": False, "error": "Bot ni dah didaftar"}
        if sum(1 for b in self.bots.values() if b.get("owner") == owner) >= MAX_BOTS_PER_USER:
            return {"ok": False, "error": f"Maksimum {MAX_BOTS_PER_USER} bot setiap user"}
        try:
            async with aiohttp.ClientSession() as s:
                me = await self._call(s, token, "getMe")
        except Exception:
            return {"ok": False, "error": "Tak dapat hubungi Telegram, cuba lagi"}
        if not me.get("ok"):
            return {"ok": False, "error": "Token ditolak oleh Telegram"}
        info = me["result"]
        self.bots[bid] = {
            "token": token, "owner": owner, "username": info.get("username"),
            "name": info.get("first_name"), "enabled": True, "chat_ids": [],
            "link_code": secrets.token_hex(3).upper(), "added": time.time(), "pushes": 0, "error": None,
        }
        self._save()
        self.start_bot(bid)
        return {"ok": True, "bot": self._public(bid, self.bots[bid])}

    def remove_bot(self, bid: str, owner: Optional[str] = None) -> bool:
        b = self.bots.get(bid)
        if not b or (owner is not None and b.get("owner") != owner):
            return False
        self.stop_bot(bid)
        del self.bots[bid]
        self._save()
        return True

    def set_enabled(self, bid: str, enabled: bool, owner: Optional[str] = None) -> bool:
        b = self.bots.get(bid)
        if not b or (owner is not None and b.get("owner") != owner):
            return False
        b["enabled"] = enabled
        b["error"] = None
        self._save()
        if enabled:
            self.start_bot(bid)
        else:
            self.stop_bot(bid)
        return True

    def reset_link(self, bid: str, owner: Optional[str] = None) -> Optional[str]:
        b = self.bots.get(bid)
        if not b or (owner is not None and b.get("owner") != owner):
            return None
        b["chat_ids"] = []
        b["link_code"] = secrets.token_hex(3).upper()
        self._save()
        return b["link_code"]

    # ---------- runtime ----------
    def start_all(self):
        for bid, b in self.bots.items():
            if b.get("enabled", True):
                self.start_bot(bid)

    def start_bot(self, bid: str):
        t = self.tasks.get(bid)
        if t and not t.done():
            return
        self.tasks[bid] = asyncio.create_task(self._poll(bid))

    def stop_bot(self, bid: str):
        t = self.tasks.pop(bid, None)
        if t and not t.done():
            t.cancel()

    async def _send(self, session, token, chat_id, text):
        try:
            await self._call(session, token, "sendMessage", {"chat_id": chat_id, "text": text}, timeout=15)
        except Exception:
            pass

    async def _poll(self, bid: str):
        offset = 0
        backoff = 2
        async with aiohttp.ClientSession() as session:
            while bid in self.bots and self.bots[bid].get("enabled", True):
                token = self.bots[bid]["token"]
                try:
                    res = await self._call(session, token, "getUpdates",
                                           {"offset": offset, "timeout": 25, "allowed_updates": ["message"]}, timeout=40)
                    if not res.get("ok"):
                        if res.get("error_code") in (401, 404):
                            self.bots[bid]["error"] = "Token tidak sah lagi"
                            self.bots[bid]["enabled"] = False
                            self._save()
                            return
                        raise RuntimeError(res.get("description", "getUpdates failed"))
                    backoff = 2
                    for upd in res.get("result", []):
                        offset = upd["update_id"] + 1
                        msg = upd.get("message") or {}
                        if msg.get("text") and msg.get("chat", {}).get("type") == "private":
                            try:
                                await self._handle(session, bid, msg["chat"]["id"], msg["text"].strip())
                            except Exception as e:
                                self.log(f"[TG] handler error bot {bid}: {e}")
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.log(f"[TG] poll error bot {bid}: {e}")
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60)

    HELP = ("PANZXGLORY Bot\n"
            "/baki - semak baki kredit\n"
            "/push <guild_id> [bilangan 1-4] [region] - push glory ke guild\n"
            "  contoh: /push 3012345678 4 BD")

    async def _handle(self, session, bid: str, chat_id: int, text: str):
        b = self.bots[bid]
        token = b["token"]
        parts = text.split()
        cmd = parts[0].split("@")[0].lower()
        say = lambda t: self._send(session, token, chat_id, t)

        if cmd == "/link":
            code = parts[1].upper() if len(parts) > 1 else ""
            if b.get("chat_ids"):
                return await say("Bot ni dah dipautkan.")
            if code and code == b.get("link_code"):
                b["chat_ids"] = [chat_id]
                b["link_code"] = None
                self._save()
                return await say("Berjaya dipautkan ke akaun web " + b["owner"] + ".\n\n" + self.HELP)
            return await say("Kod pautan salah.")

        if chat_id not in b.get("chat_ids", []):
            if cmd == "/start":
                return await say("Bot belum dipautkan. Ambil kod di web (menu Telegram), kemudian hantar /link KOD.")
            return await say("Chat ini belum dipautkan. Hantar /link KOD dari web.")

        if cmd in ("/start", "/help"):
            return await say(self.HELP)
        if cmd == "/baki":
            return await say(f"Baki: {self.credits_cb(b['owner'])} kredit")
        if cmd == "/push":
            if len(parts) < 2:
                return await say("Guna: /push <guild_id> [bilangan 1-4] [region]")
            gid = parts[1]
            if not gid.isdigit():
                return await say("Guild ID mesti nombor.")
            count, region = 4, "BD"
            for p in parts[2:]:
                if p.isdigit():
                    count = max(1, min(4, int(p)))
                elif p.upper() in REGIONS:
                    region = p.upper()
                else:
                    return await say(f"Argumen tak dikenali: {p}")
            res = await self.push_cb(b["owner"], gid, count, region)
            if res.get("ok"):
                b["pushes"] = b.get("pushes", 0) + 1
                self._save()
                return await say(f"Push glory dihantar ke guild {gid} ({count} bot, {region}).\nBaki: {res.get('credits_left')} kredit")
            return await say("Gagal: " + str(res.get("error")))
        return await say(self.HELP)
