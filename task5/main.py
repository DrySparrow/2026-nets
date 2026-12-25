import random
import selectors
import socket
import struct
import sys
import time

class DNSResolver:

    def __init__(self, selector, dns_addr, dns_port):
        print("init resolver")
        self.selector = selector
        self.dns_addr = dns_addr
        self.dns_port = dns_port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setblocking(False)
        self.selector.register(self.sock, selectors.EVENT_READ, self)
        self.pending = {}

    def resolve(self, domain, client):
        txid = random.randint(0, 65535)
        while txid in self.pending:
            txid = random.randint(0, 65535)

        query = self._build_query(domain, txid)
        self.pending[txid] = {
            "client": client,
            "query": query,
            "attempts": 1,
            "time": time.time(),
        }
        self.sock.sendto(query, (self.dns_addr, self.dns_port))

    def handle_read(self, sock):
        try:
            data, _ = self.sock.recvfrom(512)
        except Exception:
            return

        if len(data) < 2:
            return
        txid = struct.unpack("!H", data[:2])[0]
        if txid not in self.pending:
            return

        req = self.pending.pop(txid)
        ip = self._parse_response(data, txid)
        if ip:
            req["client"].on_resolved(ip)
        else:
            req["client"].on_resolve_error()

    def check_timeouts(self):
        now = time.time()
        expired = []
        for txid, req in self.pending.items():
            if now - req["time"] > 2.0:
                if req["attempts"] < 3:
                    req["attempts"] += 1
                    req["time"] = now
                    self.sock.sendto(req["query"], (self.dns_addr, self.dns_port))
                else:
                    expired.append(txid)

        for txid in expired:
            req = self.pending.pop(txid)
            req["client"].on_resolve_error()

    def _build_query(self, domain, txid):
        parts = domain.encode("idna").split(b".")
        qname = b"".join(bytes([len(p)]) + p for p in parts) + b"\x00"
        header = struct.pack("!HHHHHH", txid, 0x0100, 1, 0, 0, 0)
        return header + qname + struct.pack("!HH", 1, 1)

    def _parse_response(self, data, txid):
        if len(data) < 12:
            return None
        resp_txid, flags, qdcount, ancount, _, _ = struct.unpack("!HHHHHH", data[:12])
        if resp_txid != txid or not (flags & 0x8000):
            return None
        pos = 12
        for _ in range(qdcount):
            while pos < len(data):
                length = data[pos]
                pos += 1
                if length == 0:
                    break
                if (length & 0xC0) == 0xC0:
                    pos += 1
                    break
                pos += length
            pos += 4
        for _ in range(ancount):
            if pos >= len(data):
                break
            if (data[pos] & 0xC0) == 0xC0:
                pos += 2
            else:
                while pos < len(data):
                    length = data[pos]
                    pos += 1
                    if length == 0:
                        break
                    pos += length
            if pos + 10 > len(data):
                break
            rtype, rclass, _, rdlength = struct.unpack("!HHIH", data[pos : pos + 10])
            pos += 10
            if rtype == 1 and rclass == 1 and rdlength == 4:
                if pos + 4 <= len(data):
                    return socket.inet_ntoa(data[pos : pos + 4])
            pos += rdlength
        return None


class ProxyClient:

    def __init__(self, selector, client_sock, server):
        print(f"connected {client_sock}")
        self.selector = selector
        self.client_sock = client_sock
        self.server = server
        self.target_sock = None
        self.state = "GREETING"
        self.client_buf = b""
        self.target_buf = b""
        self.target_port = 0
        self.client_sock.setblocking(False)
        self.selector.register(self.client_sock, selectors.EVENT_READ, self)

    def handle_read(self, sock):
        if sock is self.client_sock:
            try:
                data = self.client_sock.recv(4096)
                print(f'recieved')
            except Exception:
                self.close()
                return
            if not data:
                self.close()
                return

            if self.state == "GREETING":
                self.client_buf += data
                self._process_greeting()
            elif self.state == "REQUEST":
                self.client_buf += data
                self._process_request()
            elif self.state == "PROXY":
                self.target_buf += data
                self._update_events()
        elif sock is self.target_sock:
            try:
                data = self.target_sock.recv(4096)
            except Exception:
                self.close()
                return
            if not data:
                self.close()
                return
            self.client_buf += data
            self._update_events()

    def handle_write(self, sock):
        if sock is self.client_sock:
            try:
                sent = self.client_sock.send(self.client_buf)
                self.client_buf = self.client_buf[sent:]
            except Exception:
                self.close()
                return
        elif sock is self.target_sock:
            if self.state == "CONNECTING":
                err = self.target_sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if err == 0:
                    self.state = "PROXY"
                    reply = b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"
                    self.client_buf = reply + self.client_buf
                    self._update_events()
                else:
                    self._send_error(0x04)
                return
            try:
                sent = self.target_sock.send(self.target_buf)
                self.target_buf = self.target_buf[sent:]
            except Exception:
                self.close()
                return
        self._update_events()

    def _process_greeting(self):
        if len(self.client_buf) < 2:
            return
        ver = self.client_buf[0]
        nmethods = self.client_buf[1]
        if len(self.client_buf) < 2 + nmethods:
            return

        methods = self.client_buf[2 : 2 + nmethods]
        self.client_buf = self.client_buf[2 + nmethods :]

        if ver == 0x05 and 0x00 in methods:
            try:
                self.client_sock.sendall(b"\x05\x00")
            except Exception:
                self.close()
                return
            self.state = "REQUEST"
        else:
            try:
                self.client_sock.sendall(b"\x05\xff")
            except Exception:
                pass
            self.close()

    def _process_request(self):
        if len(self.client_buf) < 4:
            return
        ver, cmd, _, atyp = self.client_buf[:4]
        if ver != 0x05 or cmd != 0x01:
            self._send_error(0x07)
            return

        pos = 4
        target_addr = None
        if atyp == 0x01:
            if len(self.client_buf) < pos + 4 + 2:
                return
            target_addr = socket.inet_ntoa(self.client_buf[pos : pos + 4])
            pos += 4
        elif atyp == 0x03:
            if len(self.client_buf) < pos + 1:
                return
            domain_len = self.client_buf[pos]
            pos += 1
            if len(self.client_buf) < pos + domain_len + 2:
                return
            target_addr = self.client_buf[pos : pos + domain_len].decode("idna")
            pos += domain_len
        else:
            self._send_error(0x08)
            return

        if len(self.client_buf) < pos + 2:
            return
        target_port = struct.unpack("!H", self.client_buf[pos : pos + 2])[0]
        self.client_buf = self.client_buf[pos + 2 :]

        if atyp == 0x03:
            self.state = "RESOLVING"
            self.target_port = target_port
            self.server.dns_resolver.resolve(target_addr, self)
        else:
            self._connect_target(target_addr, target_port)

    def on_resolved(self, ip):
        self._connect_target(ip, self.target_port)

    def on_resolve_error(self):
        self._send_error(0x04)

    def _connect_target(self, addr, port):
        self.state = "CONNECTING"
        try:
            self.target_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.target_sock.setblocking(False)
            self.target_sock.connect_ex((addr, port))
            self.selector.register(self.target_sock, selectors.EVENT_WRITE, self)
        except Exception:
            self._send_error(0x01)

    def _send_error(self, rep):
        try:
            self.client_sock.sendall(
                b"\x05" + bytes([rep]) + b"\x00\x01\x00\x00\x00\x00\x00\x00"
            )
        except Exception:
            pass
        self.close()

    def _update_events(self):
        if self.state == "CLOSED":
            return
        if self.client_sock:
            c_events = selectors.EVENT_READ
            if self.client_buf:
                c_events |= selectors.EVENT_WRITE
            try:
                self.selector.modify(self.client_sock, c_events, self)
            except Exception:
                pass

        if self.target_sock and self.state in ("PROXY", "CONNECTING"):
            t_events = selectors.EVENT_READ if self.state == "PROXY" else 0
            if self.state == "CONNECTING" or self.target_buf:
                t_events |= selectors.EVENT_WRITE
            try:
                self.selector.modify(self.target_sock, t_events, self)
            except Exception:
                pass

    def close(self):
        self.state = "CLOSED"
        for s in (self.client_sock, self.target_sock):
            if s:
                try:
                    self.selector.unregister(s)
                except Exception:
                    pass
                try:
                    s.close()
                except Exception:
                    pass


class SocksProxyServer:

    def __init__(self, port, dns_addr, dns_port):

        self.selector = selectors.DefaultSelector()
        self.dns_resolver = DNSResolver(self.selector, dns_addr, dns_port)
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind(("0.0.0.0", port))
        self.server_sock.listen(128)
        self.server_sock.setblocking(False)
        self.selector.register(self.server_sock, selectors.EVENT_READ, self)

    def handle_read(self, sock):
        try:
            client_sock, _ = self.server_sock.accept()
            ProxyClient(self.selector, client_sock, self)
        except Exception:
            pass

    def run(self):
        while True:
            events = self.selector.select(timeout=0.1)
            self.dns_resolver.check_timeouts()
            for key, mask in events:
                callback = key.data
                if callback is self:
                    self.handle_read(key.fileobj)
                else:
                    if mask & selectors.EVENT_READ:
                        callback.handle_read(key.fileobj)
                    if mask & selectors.EVENT_WRITE:
                        callback.handle_write(key.fileobj)


def get_system_dns():
    try:
        with open("/etc/resolv.conf", "r") as f:
            for line in f:
                if line.strip().startswith("nameserver"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return parts[1], 53
    except Exception:
        pass
    return "1.1.1.1", 53


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(1)
    port = int(sys.argv[1])
    if len(sys.argv) >= 3:
        parts = sys.argv[2].split(":")
        dns_addr = parts[0]
        dns_port = int(parts[1])
    else:
        dns_addr, dns_port = get_system_dns()

    server = SocksProxyServer(port, dns_addr, dns_port)
    server.run()