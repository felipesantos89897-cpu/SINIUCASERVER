#!/usr/bin/env python3
"""Servidor de salas do POOL 8 (relay).

Ele NÃO roda a física nem as regras: só junta dois jogadores numa sala (pelo código de 5 letras) e repassa as mensagens
de um para o outro. Quem manda nas regras continua sendo o anfitrião (o jogador que criou a sala).

Sem dependências: só a biblioteca padrão do Python 3.8+ (o protocolo WebSocket está implementado aqui mesmo).
Rodar:   python3 relay_server.py              (porta 8765, ou a da variável de ambiente PORT)
Saúde:   GET /health  ->  "ok"                (serviços de hospedagem costumam pedir isso)
No jogo: endereço  ws://IP:8765  (local)  ou  wss://seu-dominio  (hospedagem com HTTPS, que é o normal).

Protocolo (texto JSON, uma mensagem por frame WebSocket):
  cliente -> servidor   {"t":"create","v":2}                 cria sala (v = versão do protocolo do jogo)
                        {"t":"join","code":"K7M2X","v":2}    entra na sala
                        {"t":"msg","d":{...}}                repassa `d` ao outro jogador da sala
                        {"t":"ping"}                         mantém a conexão viva
  servidor -> cliente   {"t":"created","code":"K7M2X"}       (anfitrião) sala criada
                        {"t":"peer_joined"}                  (anfitrião) o convidado entrou
                        {"t":"joined"}                       (convidado) entrou na sala
                        {"t":"msg","d":{...}}                mensagem do outro jogador
                        {"t":"peer_left"}                    o outro saiu; a sala é encerrada
                        {"t":"error","m":"texto"}            recusado (sala inexistente/cheia, versão diferente...)
                        {"t":"pong"}
"""
import asyncio
import base64
import hashlib
import json
import logging
import os
import random
import struct
import time

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_FRAME = 32 * 1024          # maior mensagem aceita (um snapshot de partida tem ~2 KB)
MAX_ROOMS = 2000
MAX_CONNS_PER_IP = 12
ROOM_WAIT_SECS = 15 * 60       # sala sem convidado some depois disso
IDLE_SECS = 75                 # sem receber nada (nem pong) por esse tempo = derruba
PING_SECS = 25
ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"   # sem 0/O/1/I
CODE_LEN = 5

log = logging.getLogger("pool8-relay")
_rng = random.SystemRandom()


class ProtocolError(Exception):
    pass


class Conn:
    def __init__(self, reader, writer, ip):
        self.reader = reader
        self.writer = writer
        self.ip = ip
        self.room = None
        self.is_host = False
        self.closed = False
        self.last_rx = time.monotonic()

    def _write(self, data: bytes):
        if self.closed:
            return
        try:
            if self.writer.transport.get_write_buffer_size() > 512 * 1024:
                self.closed = True               # cliente que não lê: derruba
                self.writer.close()
                return
            self.writer.write(data)
        except Exception:
            self.closed = True

    def send_frame(self, opcode: int, payload: bytes = b""):
        n = len(payload)
        if n < 126:
            head = struct.pack("!BB", 0x80 | opcode, n)
        elif n < 65536:
            head = struct.pack("!BBH", 0x80 | opcode, 126, n)
        else:
            head = struct.pack("!BBQ", 0x80 | opcode, 127, n)
        self._write(head + payload)

    def send(self, obj: dict):
        self.send_frame(0x1, json.dumps(obj, separators=(",", ":")).encode("utf-8"))

    def close(self, code: int = 1000):
        if not self.closed:
            self.send_frame(0x8, struct.pack("!H", code))
            self.closed = True
            try:
                self.writer.close()
            except Exception:
                pass


class Room:
    def __init__(self, code, host, version):
        self.code = code
        self.host = host
        self.guest = None
        self.version = version
        self.created = time.monotonic()

    def other(self, conn):
        return self.guest if conn is self.host else self.host


class Relay:
    """Lógica das salas, sem nada de rede (testável com conexões falsas: basta ter .send(dict), .close(), .room, .is_host, .ip)."""

    def __init__(self):
        self.rooms = {}

    def new_code(self):
        for _ in range(50):
            code = "".join(_rng.choice(ALPHABET) for _ in range(CODE_LEN))
            if code not in self.rooms:
                return code
        raise RuntimeError("sem código livre")

    def handle(self, conn, msg: dict):
        t = msg.get("t")
        if t == "ping":
            conn.send({"t": "pong"})
        elif t == "create":
            if conn.room is not None:
                return conn.send({"t": "error", "m": "Você já está numa sala."})
            if len(self.rooms) >= MAX_ROOMS:
                return conn.send({"t": "error", "m": "Servidor cheio, tente de novo em instantes."})
            room = Room(self.new_code(), conn, msg.get("v"))
            self.rooms[room.code] = room
            conn.room, conn.is_host = room, True
            log.info("sala %s criada (%d salas)", room.code, len(self.rooms))
            conn.send({"t": "created", "code": room.code})
        elif t == "join":
            if conn.room is not None:
                return conn.send({"t": "error", "m": "Você já está numa sala."})
            code = str(msg.get("code", "")).strip().upper()
            room = self.rooms.get(code)
            if room is None:
                return conn.send({"t": "error", "m": "Sala %s não encontrada. Confira o código." % code})
            if room.guest is not None:
                return conn.send({"t": "error", "m": "Essa sala já está cheia."})
            if room.version != msg.get("v"):
                return conn.send({"t": "error", "m": "Versão do jogo diferente da do anfitrião: os dois precisam do mesmo POOL 8."})
            room.guest = conn
            conn.room, conn.is_host = room, False
            log.info("sala %s: convidado entrou", code)
            conn.send({"t": "joined"})
            room.host.send({"t": "peer_joined"})
        elif t == "msg":
            room = conn.room
            if room is None:
                return
            other = room.other(conn)
            if other is not None and isinstance(msg.get("d"), dict):
                other.send({"t": "msg", "d": msg["d"]})

    def leave(self, conn):
        room, conn.room = conn.room, None
        if room is None:
            return
        self.rooms.pop(room.code, None)
        other = room.other(conn)
        if other is not None and other.room is room:
            other.room = None
            other.send({"t": "peer_left"})
            other.close()
        log.info("sala %s encerrada (%d salas)", room.code, len(self.rooms))

    def expire(self, now):
        for room in list(self.rooms.values()):
            if room.guest is None and now - room.created > ROOM_WAIT_SECS:
                room.host.send({"t": "error", "m": "Sala expirou (ninguém entrou a tempo)."})
                room.host.close()
                self.leave(room.host)


# ───────────────────────── WebSocket (RFC 6455, o mínimo necessário) ─────────────────────────
def unmask(data: bytes, mask: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return data
    m = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")


async def read_frame(reader):
    b1, b2 = await reader.readexactly(2)
    fin, opcode = bool(b1 & 0x80), b1 & 0x0F
    if b1 & 0x70:
        raise ProtocolError("bits RSV não suportados")
    masked, ln = bool(b2 & 0x80), b2 & 0x7F
    if ln == 126:
        (ln,) = struct.unpack("!H", await reader.readexactly(2))
    elif ln == 127:
        (ln,) = struct.unpack("!Q", await reader.readexactly(8))
    if ln > MAX_FRAME:
        raise ProtocolError("frame grande demais")
    if not masked:
        raise ProtocolError("cliente deve mascarar")
    mask = await reader.readexactly(4)
    data = unmask(await reader.readexactly(ln), mask) if ln else b""
    return fin, opcode, data


async def read_http_head(reader):
    raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
    lines = raw.decode("latin-1").split("\r\n")
    req = lines[0].split(" ")
    headers = {}
    for ln in lines[1:]:
        if ":" in ln:
            k, v = ln.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return req, headers


def http_reply(writer, status: str, body: str):
    data = body.encode("utf-8")
    writer.write(("HTTP/1.1 %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\n"
                  "Connection: close\r\n\r\n" % (status, len(data))).encode() + data)


class Server:
    def __init__(self):
        self.relay = Relay()
        self.per_ip = {}

    async def handle(self, reader, writer):
        peer = writer.get_extra_info("peername")
        ip = peer[0] if peer else "?"
        conn = None
        counted = None
        try:
            try:
                req, headers = await read_http_head(reader)
            except (asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                return
            ip = headers.get("x-forwarded-for", ip).split(",")[0].strip() or ip   # atrás de proxy (Render, Fly, Caddy...)
            is_ws = headers.get("upgrade", "").lower() == "websocket" and "sec-websocket-key" in headers
            if not is_ws:
                http_reply(writer, "200 OK", "POOL 8 relay ok\n")
                await writer.drain()
                return
            if self.per_ip.get(ip, 0) >= MAX_CONNS_PER_IP:
                http_reply(writer, "429 Too Many Requests", "muitas conexões\n")
                await writer.drain()
                return
            self.per_ip[ip] = self.per_ip.get(ip, 0) + 1
            counted = ip
            accept = base64.b64encode(hashlib.sha1(headers["sec-websocket-key"].encode() + GUID).digest()).decode()
            writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                          "Sec-WebSocket-Accept: %s\r\n\r\n" % accept).encode())
            conn = Conn(reader, writer, ip)
            await self.session(conn)
        except (asyncio.IncompleteReadError, ConnectionError, ProtocolError, asyncio.TimeoutError, OSError) as e:
            log.debug("conexão de %s encerrada: %r", ip, e)
        finally:
            if conn is not None:
                self.relay.leave(conn)
                conn.closed = True
            if counted is not None:
                self.per_ip[counted] -= 1
            try:
                writer.close()
            except Exception:
                pass

    async def session(self, conn):
        frag_op, frag = None, b""
        while not conn.closed:
            try:
                fin, op, data = await asyncio.wait_for(read_frame(conn.reader), timeout=PING_SECS)
            except asyncio.TimeoutError:
                if time.monotonic() - conn.last_rx > IDLE_SECS:
                    conn.close(1001)
                    return
                conn.send_frame(0x9, b"")
                continue
            conn.last_rx = time.monotonic()
            if op == 0x8:                       # close
                conn.close()
                return
            if op == 0x9:                       # ping -> pong
                conn.send_frame(0xA, data)
                continue
            if op == 0xA:                       # pong
                continue
            if op in (0x1, 0x2):
                frag_op, frag = op, data
            elif op == 0x0 and frag_op is not None:
                frag += data
                if len(frag) > MAX_FRAME:
                    raise ProtocolError("mensagem grande demais")
            else:
                raise ProtocolError("frame inesperado")
            if not fin:
                continue
            payload, frag_op, frag = frag, None, b""
            try:
                msg = json.loads(payload.decode("utf-8"))
            except ValueError:
                continue
            if isinstance(msg, dict):
                self.relay.handle(conn, msg)

    async def janitor(self):
        while True:
            await asyncio.sleep(60)
            self.relay.expire(time.monotonic())


async def serve(host="0.0.0.0", port=8765):
    srv = Server()
    server = await asyncio.start_server(srv.handle, host, port, limit=16 * 1024)
    asyncio.get_running_loop().create_task(srv.janitor())
    log.info("POOL 8 relay ouvindo em %s:%d", host, port)
    return srv, server


def main():
    logging.basicConfig(level=os.environ.get("LOG", "INFO"), format="%(asctime)s %(message)s")
    port = int(os.environ.get("PORT", "8765"))

    async def run():
        _, server = await serve("0.0.0.0", port)
        async with server:
            await server.serve_forever()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
