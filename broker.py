"""
Minimal, self-contained MQTT 3.1.1 broker (asyncio, pure Python).

Supports the subset needed by this cloud-edge monitoring demo:
  - CONNECT / CONNACK
  - PUBLISH (QoS 0 and QoS 1), PUBACK
  - SUBSCRIBE / SUBACK  (topic filters with + and # wildcards)
  - UNSUBSCRIBE / UNSUBACK
  - PINGREQ / PINGRESP
  - DISCONNECT
  - Anonymous access (sufficient for a localhost demo; production should use mTLS/ACL)

This avoids depending on an external broker (Mosquitto) or an incompatible
Python broker library, so the system deploys with zero native installs.
"""
import asyncio
import logging
import struct
import time
import uuid

logger = logging.getLogger("broker")

# MQTT control packet types
CONNECT = 1
CONNACK = 2
PUBLISH = 3
PUBACK = 4
SUBSCRIBE = 8
SUBACK = 9
UNSUBSCRIBE = 10
UNSUBACK = 11
PINGREQ = 12
PINGRESP = 13
DISCONNECT = 14


def _varint_encode(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _varint_decode(buf, pos) -> tuple[int, int]:
    shift = 0
    result = 0
    while True:
        if pos >= len(buf):
            raise ValueError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            break
        shift += 7
    return result, pos


def _utf8_encode(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def _utf8_decode(buf, pos) -> tuple[str, int]:
    (length,) = struct.unpack("!H", buf[pos:pos + 2])
    pos += 2
    s = buf[pos:pos + length].decode("utf-8")
    return s, pos + length


def topic_matches(filter: str, topic: str) -> bool:
    fparts = filter.split("/")
    tparts = topic.split("/")
    i = 0
    while i < len(fparts):
        fp = fparts[i]
        if fp == "#":
            return True
        if i >= len(tparts):
            return False
        if fp != "+" and fp != tparts[i]:
            return False
        i += 1
    return i == len(tparts)


class Session:
    def __init__(self, reader, writer, cid):
        self.reader = reader
        self.writer = writer
        self.cid = cid
        self.subscriptions = set()
        self.alive = True


class Broker:
    def __init__(self, host="127.0.0.1", port=1883):
        self.host = host
        self.port = port
        self.sessions = {}            # cid -> Session
        self.pending_puback = {}      # cid -> {packet_id: time}
        self.server = None

    async def start(self):
        self.server = await asyncio.start_server(self._handle_client, self.host, self.port, reuse_address=True)
        logger.info("MQTT broker listening on %s:%s", self.host, self.port)

    async def stop(self):
        if self.server:
            self.server.close()
            await self.server.wait_closed()

    async def _handle_client(self, reader, writer):
        peer = writer.get_extra_info("peername")
        cid = None
        try:
            while True:
                header = await reader.readexactly(1)
                packet_type = header[0] >> 4
                flags = header[0] & 0x0F
                remaining, pos = _varint_decode(await self._read_all(reader), 0)
                # we already consumed header only; re-read full remaining via a helper
                payload = await reader.readexactly(remaining)
                if packet_type == CONNECT:
                    cid = await self._on_connect(reader, writer, flags, payload)
                elif packet_type == PUBLISH:
                    await self._on_publish(cid, flags, payload)
                elif packet_type == PUBACK:
                    await self._on_puback(cid, payload)
                elif packet_type == SUBSCRIBE:
                    await self._on_subscribe(cid, writer, payload)
                elif packet_type == UNSUBSCRIBE:
                    await self._on_unsubscribe(cid, writer, payload)
                elif packet_type == PINGREQ:
                    await self._send(writer, PINGRESP, 0, b"")
                elif packet_type == DISCONNECT:
                    break
                else:
                    logger.debug("ignoring packet type %s", packet_type)
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            if cid and cid in self.sessions:
                del self.sessions[cid]
            try:
                writer.close()
            except Exception:
                pass
            logger.info("client %s disconnected", cid)

    async def _read_all(self, reader):
        # reads remaining length field only (1-4 bytes); the caller then reads payload
        out = bytearray()
        while True:
            b = await reader.readexactly(1)
            out.append(b[0])
            if not (b[0] & 0x80):
                break
        return bytes(out)

    async def _on_connect(self, reader, writer, flags, payload):
        # protocol name
        proto, pos = _utf8_decode(payload, 0)
        if proto not in ("MQTT", "MQIsdp"):
            await self._send_connack(writer, 0x02)
            return None
        level = payload[pos]; pos += 1
        connect_flags = payload[pos]; pos += 1
        keepalive = struct.unpack("!H", payload[pos:pos + 2])[0]; pos += 2
        cid, pos = _utf8_decode(payload, pos)
        session = Session(reader, writer, cid)
        self.sessions[cid] = session
        await self._send_connack(writer, 0x00)
        logger.info("client connected: %s (keepalive=%s)", cid, keepalive)
        return cid

    async def _send_connack(self, writer, code):
        body = struct.pack("!BB", 0, code)
        await self._send(writer, CONNACK, 0, body)

    async def _on_publish(self, cid, flags, payload):
        dup = (flags & 0x08) >> 3
        qos = (flags & 0x06) >> 1
        retain = flags & 0x01
        topic, pos = _utf8_decode(payload, 0)
        packet_id = None
        if qos:
            (packet_id,) = struct.unpack("!H", payload[pos:pos + 2])
            pos += 2
        message = payload[pos:].decode("utf-8", errors="replace")
        # distribute to all matching subscribers (forward at QoS 0 to avoid
        # cross-subscriber PUBACK bookkeeping; the publisher still gets its PUBACK)
        for sess in list(self.sessions.values()):
            if topic in sess.subscriptions or any(topic_matches(f, topic) for f in sess.subscriptions):
                try:
                    await self._send(sess.writer, PUBLISH, 0, _utf8_encode(topic) + message.encode("utf-8"))
                except Exception:
                    pass
        if qos == 1:
            sess = self.sessions.get(cid)
            if sess is None:
                return  # publisher already disconnected; skip the PUBACK
            await self._send(sess.writer, PUBACK, 0, struct.pack("!H", packet_id))

    async def _on_puback(self, cid, payload):
        pass  # broker-side ack bookkeeping omitted for demo

    async def _on_subscribe(self, cid, writer, payload):
        (packet_id,) = struct.unpack("!H", payload[0:2])
        pos = 2
        granted = []
        if cid in self.sessions:
            while pos < len(payload):
                topic, pos = _utf8_decode(payload, pos)
                qos = payload[pos]; pos += 1
                self.sessions[cid].subscriptions.add(topic)
                granted.append(qos)
        body = struct.pack("!H", packet_id) + bytes(granted)
        await self._send(writer, SUBACK, 0, body)

    async def _on_unsubscribe(self, cid, writer, payload):
        (packet_id,) = struct.unpack("!H", payload[0:2])
        pos = 2
        if cid in self.sessions:
            while pos < len(payload):
                topic, pos = _utf8_decode(payload, pos)
                self.sessions[cid].subscriptions.discard(topic)
        await self._send(writer, UNSUBACK, 0, struct.pack("!H", packet_id))

    async def _send(self, writer, packet_type, flags, body):
        packet = bytes([(packet_type << 4) | (flags & 0x0F)]) + _varint_encode(len(body)) + body
        writer.write(packet)
        await writer.drain()


def main():
    import config
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [broker] %(message)s")
    broker = Broker(config.BROKER_HOST, config.BROKER_PORT)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(broker.start())
        loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        loop.run_until_complete(broker.stop())


if __name__ == "__main__":
    main()
