"""MicMic: use your phone as a Wi-Fi microphone on Linux (single-file Python server)."""

import base64
from collections import deque
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import socket
import ssl
import struct
import subprocess
import threading
from typing import BinaryIO

PORT = int(os.environ.get("PORT", "8443"))
BASE_DIR = Path(__file__).resolve().parent
INDEX_FILE = BASE_DIR / "index.html"
CERT_DIR = BASE_DIR / "certs"

SINK_NAME = "micmic_sink"
SOURCE_NAME = "micmic_source"
PREFILL_CHUNKS = 2
MAX_BUFFER_CHUNKS = 8
WS_MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def get_lan_ips() -> list[str]:
    """Return non-loopback IPv4 addresses on this machine."""
    ips: set[str] = set()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            if ip and not ip.startswith("127."):
                ips.add(ip)
    except OSError:
        pass

    try:
        out = subprocess.check_output(
            ["hostname", "-I"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        for token in out.split():
            if "." in token and not token.startswith("127."):
                ips.add(token)
    except (OSError, subprocess.SubprocessError):
        pass

    return sorted(ips)


def ensure_certificates(cert_dir: Path) -> tuple[Path, Path, list[str]]:
    """Ensure a self-signed TLS cert exists for localhost and current LAN IPs."""
    cert_dir.mkdir(parents=True, exist_ok=True)
    key_path = cert_dir / "key.pem"
    cert_path = cert_dir / "cert.pem"
    ips_path = cert_dir / "ips.txt"

    ips = get_lan_ips()
    ip_sig = ",".join(ips)

    has_files = key_path.exists() and cert_path.exists() and ips_path.exists()
    same_ips = has_files and ips_path.read_text(encoding="utf-8").strip() == ip_sig

    if not same_ips:
        san_entries = ["DNS:localhost", "IP:127.0.0.1", *[f"IP:{ip}" for ip in ips]]
        conf_path = cert_dir / "openssl.cnf"
        conf_path.write_text(
            "\n".join([
                "[req]",
                "default_bits = 2048",
                "prompt = no",
                "default_md = sha256",
                "x509_extensions = v3_req",
                "distinguished_name = dn",
                "[dn]",
                "CN = MicMic Local",
                "[v3_req]",
                f"subjectAltName = {','.join(san_entries)}",
            ]),
            encoding="utf-8",
        )

        subprocess.run(
            [
                "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", str(key_path), "-out", str(cert_path),
                "-days", "365", "-config", str(conf_path),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        ips_path.write_text(ip_sig, encoding="utf-8")

    return key_path, cert_path, ips


class AudioBridge:
    """Creates a virtual PipeWire/PulseAudio microphone with a bounded jitter buffer."""

    def __init__(self) -> None:
        self.sink_module_id: str | None = None
        self.source_module_id: str | None = None
        self.loopback_module_id: str | None = None
        self.pacat: subprocess.Popen[bytes] | None = None
        self.sample_rate: int = 48000
        self._cleaned_up = False

        self._queue: deque[bytes] = deque()
        self._cond = threading.Condition()
        self._prefilling = True
        self._streaming = False
        self._writer_thread: threading.Thread | None = None

    def init(self) -> None:
        """Create the virtual null-sink and remapped microphone source."""
        self._unload_existing()

        self.sink_module_id = subprocess.check_output(
            [
                "pactl", "load-module", "module-null-sink",
                f"sink_name={SINK_NAME}",
                'sink_properties=device.description="MicMic_Internal_Sink"',
            ],
            text=True,
        ).strip()

        self.source_module_id = subprocess.check_output(
            [
                "pactl", "load-module", "module-remap-source",
                f"master={SINK_NAME}.monitor",
                f"source_name={SOURCE_NAME}",
                'source_properties=device.description="MicMic_(Phone)"',
            ],
            text=True,
        ).strip()

    def _unload_existing(self) -> None:
        try:
            output = subprocess.check_output(["pactl", "list", "short", "modules"], text=True)
        except (OSError, subprocess.SubprocessError):
            return

        for line in output.splitlines():
            if SOURCE_NAME in line or SINK_NAME in line:
                mod_id = line.split("\t")[0].strip()
                if mod_id:
                    subprocess.run(
                        ["pactl", "unload-module", mod_id],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )

    def set_monitor(self, enabled: bool) -> None:
        """Enable or disable listening to the virtual mic on the notebook headphones."""
        if enabled:
            if self.loopback_module_id is not None:
                return
            try:
                self.loopback_module_id = subprocess.check_output(
                    [
                        "pactl", "load-module", "module-loopback",
                        f"source={SINK_NAME}.monitor", "latency_msec=25",
                    ],
                    text=True,
                    stderr=subprocess.DEVNULL,
                ).strip()
            except (OSError, subprocess.SubprocessError):
                self.loopback_module_id = None
        else:
            if self.loopback_module_id is not None:
                subprocess.run(
                    ["pactl", "unload-module", self.loopback_module_id],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                self.loopback_module_id = None

    def _spawn_pacat(self) -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            [
                "pacat", "--playback", f"--device={SINK_NAME}",
                "--format=s16le", f"--rate={self.sample_rate}",
                "--channels=1", "--latency-msec=25",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )

    def _start_stream_locked(self) -> None:
        self.pacat = self._spawn_pacat()
        self._queue.clear()
        self._prefilling = True
        self._streaming = True
        self._writer_thread = threading.Thread(target=self._writer_loop, daemon=True)
        self._writer_thread.start()

    def start_stream(self, sample_rate: int = 48000) -> None:
        """Start or restart the pacat playback stream and jitter buffer consumer."""
        valid_rate = sample_rate if 8000 <= sample_rate <= 96000 else 48000
        with self._cond:
            if (
                self._streaming
                and self.pacat is not None
                and self.pacat.poll() is None
                and self.sample_rate == valid_rate
            ):
                return

        self.stop_stream()

        with self._cond:
            self.sample_rate = valid_rate
            self._start_stream_locked()

    def write_audio(self, pcm_bytes: bytes) -> None:
        """Enqueue PCM s16le mono audio bytes into the bounded jitter buffer."""
        with self._cond:
            if not self._streaming:
                self._start_stream_locked()

            while len(self._queue) >= MAX_BUFFER_CHUNKS:
                self._queue.popleft()

            self._queue.append(pcm_bytes)
            if self._prefilling and len(self._queue) >= PREFILL_CHUNKS:
                self._prefilling = False
            self._cond.notify()

    def _next_chunk(self) -> tuple[subprocess.Popen[bytes] | None, bytes] | None:
        with self._cond:
            while self._streaming and (self._prefilling or not self._queue):
                if not self._queue and not self._prefilling:
                    self._prefilling = True
                self._cond.wait(timeout=0.1)

            if not self._streaming:
                return None

            chunk = self._queue.popleft()
            if self.pacat is None or self.pacat.poll() is not None:
                self.pacat = self._spawn_pacat()
            return self.pacat, chunk

    def _writer_loop(self) -> None:
        while True:
            item = self._next_chunk()
            if item is None:
                break
            pacat, chunk = item
            if not pacat or not pacat.stdin:
                continue
            try:
                pacat.stdin.write(chunk)
                pacat.stdin.flush()
            except (BrokenPipeError, OSError, ValueError):
                with self._cond:
                    self._stop_pacat_locked()

    def stop_stream(self) -> None:
        """Stop the active pacat stream without destroying the virtual device."""
        thread: threading.Thread | None = None
        with self._cond:
            self._streaming = False
            self._queue.clear()
            self._prefilling = True
            self._cond.notify_all()
            thread = self._writer_thread
            self._writer_thread = None

        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

        with self._cond:
            self._stop_pacat_locked()

    def _stop_pacat_locked(self) -> None:
        if self.pacat is not None:
            try:
                if self.pacat.stdin:
                    self.pacat.stdin.close()
                self.pacat.terminate()
                self.pacat.wait(timeout=1)
            except (OSError, subprocess.SubprocessError):
                try:
                    self.pacat.kill()
                except OSError:
                    pass
            self.pacat = None

    def cleanup(self) -> None:
        """Stop streaming and unload virtual audio modules."""
        if self._cleaned_up:
            return
        self._cleaned_up = True

        self.set_monitor(False)
        self.stop_stream()
        for mod_id in (self.source_module_id, self.sink_module_id):
            if mod_id:
                subprocess.run(
                    ["pactl", "unload-module", mod_id],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
        self.source_module_id = None
        self.sink_module_id = None


def compute_accept_key(ws_key: str) -> str:
    """Compute Sec-WebSocket-Accept header value from Sec-WebSocket-Key."""
    digest = hashlib.sha1((ws_key + WS_MAGIC).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _unmask_payload(payload: bytes, mask_key: bytes) -> bytes:
    """Unmask a WebSocket payload using a single C-level integer XOR."""
    n = len(payload)
    repeated_mask = (mask_key * ((n + 3) // 4))[:n]
    return (
        int.from_bytes(payload, "little") ^ int.from_bytes(repeated_mask, "little")
    ).to_bytes(n, "little")


def _read_exact(stream: BinaryIO, n: int) -> bytes | None:
    chunks: list[bytes] = []
    remaining = n
    while remaining > 0:
        data = stream.read(remaining)
        if not data:
            return None
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


class WebSocketClient:
    """Reads and writes RFC 6455 frames on an upgraded socket stream."""

    def __init__(self, rfile: BinaryIO, wfile: BinaryIO, conn: socket.socket | None = None) -> None:
        self.rfile = rfile
        self.wfile = wfile
        self.conn = conn
        self._write_lock = threading.Lock()
        self.closed = False

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def close(self, force: bool = False) -> None:
        if not self.closed:
            self.closed = True
            try:
                self._send_frame(0x8, b"")
            except OSError:
                pass
        if force and self.conn is not None:
            try:
                self.conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        length = len(payload)
        if length < 126:
            header = struct.pack("!BB", 0x80 | opcode, length)
        elif length < 65536:
            header = struct.pack("!BBH", 0x80 | opcode, 126, length)
        else:
            header = struct.pack("!BBQ", 0x80 | opcode, 127, length)

        with self._write_lock:
            self.wfile.write(header + payload)
            self.wfile.flush()

    def _read_payload_length(self, raw_len: int) -> int | None:
        if raw_len < 126:
            return raw_len
        fmt, size = ("!H", 2) if raw_len == 126 else ("!Q", 8)
        ext = _read_exact(self.rfile, size)
        if ext is None:
            return None
        (length,) = struct.unpack(fmt, ext)
        return None if length > 16 * 1024 * 1024 else length

    def _read_frame(self) -> tuple[bool, int, bytes] | None:
        hdr = _read_exact(self.rfile, 2)
        if hdr is None:
            return None

        fin = (hdr[0] & 0x80) != 0
        opcode = hdr[0] & 0x0F
        masked = (hdr[1] & 0x80) != 0
        length = self._read_payload_length(hdr[1] & 0x7F)
        if length is None:
            return None

        mask_key = _read_exact(self.rfile, 4) if masked else None
        if masked and mask_key is None:
            return None

        payload = _read_exact(self.rfile, length) if length > 0 else b""
        if payload is None:
            return None

        if masked and mask_key is not None and length > 0:
            payload = _unmask_payload(payload, mask_key)

        return fin, opcode, payload

    def iter_messages(self):
        """Yield (payload_bytes_or_str, is_binary) tuples until the connection closes."""
        frag_chunks: list[bytes] = []
        frag_opcode: int | None = None

        while not self.closed:
            frame = self._read_frame()
            if frame is None:
                break

            fin, opcode, payload = frame
            if opcode == 0x8:
                self.close()
                break
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:
                continue

            if opcode != 0x0:
                frag_opcode = opcode
                frag_chunks = [payload]
            else:
                frag_chunks.append(payload)

            if fin:
                full_payload = b"".join(frag_chunks)
                msg_opcode = frag_opcode
                frag_chunks = []
                frag_opcode = None

                is_binary = msg_opcode == 0x2
                yield (full_payload if is_binary else full_payload.decode("utf-8", errors="replace")), is_binary


class MicMicHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address, RequestHandlerClass, audio_bridge: AudioBridge):
        super().__init__(server_address, RequestHandlerClass)
        self.audio_bridge = audio_bridge
        self.client_lock = threading.Lock()
        self.active_client: WebSocketClient | None = None


class MicMicHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args) -> None:
        pass

    def do_GET(self) -> None:
        upgrade = (self.headers.get("Upgrade") or "").lower()
        ws_key = self.headers.get("Sec-WebSocket-Key")

        if upgrade == "websocket" and ws_key:
            self._handle_websocket(ws_key)
            return

        url_path = self.path.split("?", 1)[0]
        if url_path not in ("/", "/index.html"):
            self.send_error(404, "Not found")
            return

        if not INDEX_FILE.is_file():
            self.send_error(500, "index.html not found")
            return

        data = INDEX_FILE.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()

    def _handle_websocket(self, ws_key: str) -> None:
        accept_key = compute_accept_key(ws_key)
        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key}\r\n"
            "\r\n"
        ).encode("ascii")

        self.wfile.write(response)
        self.wfile.flush()
        self.close_connection = True

        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

        remote = self.client_address[0]
        print(f"[WS] Phone connected: {remote}")

        client = WebSocketClient(self.rfile, self.wfile, self.connection)
        server: MicMicHTTPServer = self.server  # type: ignore[assignment]

        with server.client_lock:
            if server.active_client is not None and server.active_client is not client:
                print("[WS] Replacing previous connection.")
                server.active_client.close(force=True)
            server.active_client = client

        try:
            client.send_text(json.dumps({"type": "ready", "message": "Connected to MicMic"}))
            for payload, is_binary in client.iter_messages():
                if is_binary:
                    server.audio_bridge.write_audio(payload)
                else:
                    self._handle_text_message(server, client, payload)
        except (OSError, ValueError):
            pass
        finally:
            print(f"[WS] Phone disconnected: {remote}")
            with server.client_lock:
                if server.active_client is client:
                    server.active_client = None
                    server.audio_bridge.set_monitor(False)
                    server.audio_bridge.stop_stream()
            client.close()

    @staticmethod
    def _handle_text_message(server: MicMicHTTPServer, client: WebSocketClient, payload: str) -> None:
        try:
            msg = json.loads(payload)
        except json.JSONDecodeError:
            return

        msg_type = msg.get("type")
        if msg_type == "config" and msg.get("sampleRate"):
            rate = int(msg["sampleRate"])
            print(f"[Audio] Phone sample rate: {rate} Hz")
            server.audio_bridge.start_stream(rate)
        elif msg_type == "ping":
            client.send_text(json.dumps({"type": "pong", "ts": msg.get("ts")}))
        elif msg_type == "monitor":
            server.audio_bridge.set_monitor(bool(msg.get("enabled")))
        elif msg_type == "stop":
            server.audio_bridge.set_monitor(False)
            server.audio_bridge.stop_stream()


def main() -> None:
    key_path, cert_path, ips = ensure_certificates(CERT_DIR)

    audio_bridge = AudioBridge()
    audio_bridge.init()

    httpd = MicMicHTTPServer(("0.0.0.0", PORT), MicMicHandler, audio_bridge)
    ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
    httpd.socket = ssl_ctx.wrap_socket(httpd.socket, server_side=True)

    shutdown_event = threading.Event()

    def handle_signal(_signum, _frame) -> None:
        if shutdown_event.is_set():
            return
        shutdown_event.set()
        print("\nShutting down MicMic and removing virtual microphone...")
        with httpd.client_lock:
            if httpd.active_client is not None:
                httpd.active_client.close(force=True)
        audio_bridge.cleanup()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    print("\n=== MicMic (Wi-Fi Microphone) running! ===")
    print('Virtual microphone created: "MicMic (Phone)"')
    print("\nOpen one of these URLs in your phone's browser (on the same Wi-Fi network):")
    if not ips:
        print(f"  https://localhost:{PORT}")
    else:
        for ip in ips:
            print(f"  https://{ip}:{PORT}")
    print("\nTip: on first visit, accept the self-signed certificate warning in your browser.")
    print("Press Ctrl+C to stop.\n")

    try:
        httpd.serve_forever()
    finally:
        audio_bridge.cleanup()
        httpd.server_close()


if __name__ == "__main__":
    main()
