"""Ephemeral private rooms. Audio is relayed in memory, never stored."""
import asyncio
import base64
import binascii
import json
import os
import re
import secrets
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from aiohttp import web, WSMsgType

ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'
MAX_ROOM = 4
MAX_ROOMS = 100
MAX_CONNECTIONS = 450
MAX_QUEUE = 50

@dataclass(eq=False)
class Peer:
    ws: web.WebSocketResponse
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(MAX_QUEUE))
    writer_task: asyncio.Task | None = None
    close_task: asyncio.Task | None = None

    def push(self, data):
        if self.ws.closed or self.close_task is not None:
            return
        try:
            self.queue.put_nowait(data)
        except asyncio.QueueFull:
            self.close(1013, b'slow client')

    def close(self, code=1000, message=b''):
        if self.close_task is None:
            self.close_task = asyncio.create_task(self.finish_close(code, message))
        return self.close_task

    async def finish_close(self, code, message):
        if self.writer_task is not None:
            self.writer_task.cancel()
        try:
            await self.ws.close(code=code, message=message, drain=False)
        finally:
            if self.writer_task is not None:
                await asyncio.gather(self.writer_task, return_exceptions=True)

    async def writer(self):
        try:
            while not self.ws.closed and self.close_task is None:
                data = await self.queue.get()
                async with asyncio.timeout(5):
                    if isinstance(data, bytes):
                        await self.ws.send_bytes(data)
                    else:
                        await self.ws.send_json(data)
        except (ConnectionError, asyncio.TimeoutError):
            self.close(1013, b'slow client')

@dataclass
class Room:
    code: str
    host: Peer
    peers: set = field(default_factory=set)
    config: dict | None = None
    locked: bool = False
    def broadcast(self, data):
        for p in tuple(self.peers):
            p.push(data)
    def status(self):
        self.broadcast({'type': 'status', 'count': len(self.peers), 'locked': self.locked})

@dataclass
class Relay:
    rooms: dict[str, Room] = field(default_factory=dict)
    attempts: dict[str, deque] = field(default_factory=lambda: defaultdict(deque))
    connections: int = 0

RELAY = web.AppKey('relay', Relay)

def valid_csd(entries):
    if not isinstance(entries, list) or not 1 <= len(entries) <= 3:
        return False
    try:
        return all(isinstance(entry, str) and 1 <= len(entry) <= 256
                   and base64.b64decode(entry, validate=True) for entry in entries)
    except (ValueError, binascii.Error):
        return False

async def health(request):
    return web.json_response({'ok': True})

async def socket(request):
    relay = request.app[RELAY]
    rooms = relay.rooms
    if relay.connections >= MAX_CONNECTIONS:
        return web.Response(status=503)
    relay.connections += 1
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=16384, compress=False)
    peer = Peer(ws)
    room = None
    try:
        await ws.prepare(request)
        # Bounds attempts per immediate peer; use a trusted reverse proxy rate limiter in production.
        ip = request.remote or 'unknown'
        now = time.monotonic()
        attempts = relay.attempts
        if len(attempts) > 10000:
            for k in list(attempts):
                if not attempts[k] or now - attempts[k][-1] > 60:
                    del attempts[k]
            if len(attempts) > 10000:
                await ws.send_json({'type':'error','message':'Server busy'}); return ws
        q = attempts[ip]
        while q and now - q[0] > 60:
            q.popleft()
        if len(q) >= 60:
            await ws.send_json({'type':'error','message':'Too many attempts'}); return ws
        q.append(now)
        first = await asyncio.wait_for(ws.receive(), 10)
        if first.type != WSMsgType.TEXT:
            return ws
        try:
            data = json.loads(first.data)
            action = data.get('type')
        except (ValueError, AttributeError):
            return ws
        if action == 'create':
            if len(rooms) >= MAX_ROOMS:
                await ws.send_json({'type':'error','message':'Server full'}); return ws
            code = ''.join(secrets.choice(ALPHABET) for _ in range(8))
            while code in rooms:
                code = ''.join(secrets.choice(ALPHABET) for _ in range(8))
            room = Room(code, peer, {peer})
            rooms[code] = room
        elif action == 'join':
            code = str(data.get('code', '')).upper()
            candidate = rooms.get(code) if re.fullmatch('[A-Z2-9]{8}', code) else None
            if not candidate or candidate.locked or len(candidate.peers) >= MAX_ROOM:
                await ws.send_json({'type':'error','message':'Room unavailable'}); return ws
            room = candidate
            room.peers.add(peer)
        else:
            return ws
        peer.push({'type':'joined','code':room.code,'host':peer is room.host})
        if room.config is not None and peer is not room.host:
            peer.push(room.config)
        room.status()
        peer.writer_task = asyncio.create_task(peer.writer())
        window = time.monotonic(); packets = 0
        async for msg in ws:
            if time.monotonic() - window >= 1:
                window = time.monotonic(); packets = 0
            packets += 1
            if packets > 150:
                await peer.close(1008, b'rate limit')
                break
            if msg.type == WSMsgType.TEXT and peer is room.host:
                try:
                    obj = json.loads(msg.data)
                    if obj.get('type') == 'config':
                        csd = obj.get('csd')
                        if not valid_csd(csd) or (room.config is not None and room.config['csd'] != csd):
                            await peer.close(1008, b'invalid Opus config')
                            break
                        if room.config is not None:
                            continue
                        room.config = {'type':'config','csd':csd}
                        for p in room.peers - {peer}:
                            p.push(room.config)
                    elif obj.get('type') == 'lock':
                        locked = obj.get('locked')
                        if not isinstance(locked, bool):
                            await peer.close(1008, b'invalid lock')
                            break
                        room.locked = locked
                        room.status()
                except (ValueError, AttributeError):
                    await peer.close(1008, b'invalid message')
                    break
            elif msg.type == WSMsgType.BINARY and peer is room.host and room.config:
                if not 1 <= len(msg.data) <= 4096:
                    await peer.close(1008, b'invalid audio packet')
                    break
                for p in room.peers - {peer}:
                    p.push(msg.data)
            elif msg.type == WSMsgType.BINARY:
                await peer.close(1008, b'unexpected audio packet')
                break
    except (asyncio.TimeoutError, ConnectionError):
        pass
    finally:
        closing = [peer.close()]
        if room is not None:
            if peer is room.host:
                rooms.pop(room.code, None)
                closing.extend(p.close(1000, b'Host left') for p in room.peers - {peer})
            else:
                room.peers.discard(peer)
                room.status()
        try:
            await asyncio.gather(*closing, return_exceptions=True)
        finally:
            relay.connections -= 1
    return ws

def make_app():
    app = web.Application()
    app[RELAY] = Relay()
    app.router.add_get('/health', health)
    app.router.add_get('/ws', socket)
    return app

if __name__ == '__main__':
    web.run_app(make_app(), host=os.getenv('BIND_HOST', '0.0.0.0'),
                port=int(os.getenv('PORT', '8080')), access_log=None)
