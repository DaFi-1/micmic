"""Unit tests for micmic.py targeting 100% coverage."""

import io
import json
import runpy
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import micmic


def make_ws_frame(opcode: int, payload: bytes, masked: bool = True, fin: bool = True) -> bytes:
    """Build a raw RFC 6455 WebSocket frame for testing."""
    b0 = (0x80 if fin else 0x00) | opcode
    length = len(payload)
    mask_bit = 0x80 if masked else 0x00
    if length < 126:
        hdr = struct.pack("!BB", b0, mask_bit | length)
    elif length < 65536:
        hdr = struct.pack("!BBH", b0, mask_bit | 126, length)
    else:
        hdr = struct.pack("!BBQ", b0, mask_bit | 127, length)

    if not masked:
        return hdr + payload

    mask = b"\x12\x34\x56\x78"
    masked_payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return hdr + mask + masked_payload


class TestCertsAndNetwork(unittest.TestCase):
    def test_get_lan_ips_success_and_loopback(self):
        mock_sock = MagicMock()
        mock_sock.__enter__.return_value = mock_sock
        mock_sock.getsockname.return_value = ("192.168.1.50", 12345)

        with patch("micmic.socket.socket", return_value=mock_sock), patch(
            "micmic.subprocess.check_output", return_value="127.0.0.1 10.0.0.5 fe80::1\n"
        ):
            ips = micmic.get_lan_ips()
        self.assertEqual(ips, ["10.0.0.5", "192.168.1.50"])

    def test_get_lan_ips_errors(self):
        with patch("micmic.socket.socket", side_effect=OSError("no net")), patch(
            "micmic.subprocess.check_output", side_effect=OSError("no hostname")
        ):
            self.assertEqual(micmic.get_lan_ips(), [])

    def test_ensure_certificates_generates_and_reuses(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert_dir = Path(tmp) / "certs"
            with patch("micmic.get_lan_ips", return_value=["192.168.1.10"]), patch(
                "micmic.subprocess.run"
            ) as mock_run:
                def create_dummy_certs(*_args, **_kwargs):
                    (cert_dir / "key.pem").write_text("KEY", encoding="utf-8")
                    (cert_dir / "cert.pem").write_text("CERT", encoding="utf-8")

                mock_run.side_effect = create_dummy_certs
                key_p, cert_p, ips = micmic.ensure_certificates(cert_dir)
                self.assertEqual(ips, ["192.168.1.10"])
                self.assertTrue(key_p.exists() and cert_p.exists())
                self.assertEqual(mock_run.call_count, 1)

                # Calling again with same IP should reuse certs without openssl
                micmic.ensure_certificates(cert_dir)
                self.assertEqual(mock_run.call_count, 1)


class TestAudioBridge(unittest.TestCase):
    def test_init_and_unload_existing(self):
        bridge = micmic.AudioBridge()
        modules_out = "10\tmodule-null-sink\t sink_name=micmic_sink\n11\tmodule-other\tfoo\n"
        with patch(
            "micmic.subprocess.check_output",
            side_effect=[modules_out, "20\n", "21\n"],
        ), patch("micmic.subprocess.run") as mock_run:
            bridge.init()
        self.assertEqual(bridge.sink_module_id, "20")
        self.assertEqual(bridge.source_module_id, "21")
        mock_run.assert_called_once()

    def test_unload_existing_handles_error(self):
        bridge = micmic.AudioBridge()
        with patch("micmic.subprocess.check_output", side_effect=OSError("no pactl")):
            bridge._unload_existing()

    def test_set_monitor_lifecycle(self):
        bridge = micmic.AudioBridge()
        with patch("micmic.subprocess.check_output", return_value="99\n"):
            bridge.set_monitor(True)
            self.assertEqual(bridge.loopback_module_id, "99")
            # Idempotent enable
            bridge.set_monitor(True)

        with patch("micmic.subprocess.run") as mock_run:
            bridge.set_monitor(False)
            self.assertIsNone(bridge.loopback_module_id)
            mock_run.assert_called_once()
            # Idempotent disable
            bridge.set_monitor(False)

        with patch("micmic.subprocess.check_output", side_effect=OSError("fail")):
            bridge.set_monitor(True)
            self.assertIsNone(bridge.loopback_module_id)

    def test_stream_jitter_buffer_and_cleanup(self):
        bridge = micmic.AudioBridge()
        bridge.sink_module_id = "1"
        bridge.source_module_id = "2"

        def make_proc(*_args, **_kwargs):
            p = MagicMock()
            p.poll.return_value = None
            p.stdin = io.BytesIO()
            return p

        with patch("micmic.subprocess.Popen", side_effect=make_proc):
            bridge.start_stream(44100)
            self.assertEqual(bridge.sample_rate, 44100)
            # Same rate returns early
            bridge.start_stream(44100)
            # Invalid rate clamps to 48000
            bridge.start_stream(100)
            self.assertEqual(bridge.sample_rate, 48000)

            # Overflow queue beyond MAX_BUFFER_CHUNKS
            for i in range(micmic.MAX_BUFFER_CHUNKS + 3):
                bridge.write_audio(b"\x01\x02" * 4)

            # Let writer thread drain and flush
            for _ in range(20):
                if not bridge._queue:
                    break
                threading.Event().wait(0.02)
            threading.Event().wait(0.02)

        with patch("micmic.subprocess.run"):
            bridge.cleanup()
            # Idempotent cleanup
            bridge.cleanup()

    def test_write_audio_auto_starts_and_handles_broken_pipe(self):
        bridge = micmic.AudioBridge()
        bad_stdin = MagicMock()
        bad_stdin.write.side_effect = BrokenPipeError("broken")
        proc = MagicMock()
        proc.poll.side_effect = [1, None]
        proc.stdin = bad_stdin
        proc.wait.side_effect = subprocess.SubprocessError("timeout")
        proc.kill.side_effect = OSError("already dead")

        with patch("micmic.subprocess.Popen", return_value=proc):
            for _ in range(micmic.PREFILL_CHUNKS):
                bridge.write_audio(b"\x00\x01")
            threading.Event().wait(0.05)
            bridge.stop_stream()

    def test_next_chunk_waits_and_writer_skips_missing_stdin(self):
        bridge = micmic.AudioBridge()
        proc_no_stdin = MagicMock()
        proc_no_stdin.poll.return_value = None
        proc_no_stdin.stdin = None

        with patch("micmic.subprocess.Popen", return_value=proc_no_stdin):
            bridge.start_stream(48000)
            # Push 1 chunk (< PREFILL_CHUNKS) so writer_loop hits wait timeout once
            bridge.write_audio(b"\x00\x01")
            threading.Event().wait(0.15)
            # Push 2nd chunk -> _next_chunk returns proc_no_stdin, _writer_loop skips missing stdin
            bridge.write_audio(b"\x00\x02")
            threading.Event().wait(0.05)
            # Empty queue triggers _prefilling = True branch in _next_chunk
            threading.Event().wait(0.12)
            bridge.stop_stream()


class TestWebSocketClient(unittest.TestCase):
    def test_compute_accept_key_and_read_exact(self):
        key = "dGhlIHNhbXBsZSBub25jZQ=="
        self.assertEqual(micmic.compute_accept_key(key), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        self.assertIsNone(micmic._read_exact(io.BytesIO(b"a"), 2))

    def test_send_frames_all_lengths_and_close(self):
        wfile = io.BytesIO()
        conn = MagicMock()
        conn.shutdown.side_effect = OSError("closed")
        ws = micmic.WebSocketClient(io.BytesIO(), wfile, conn)

        ws.send_text("hi")
        ws._send_frame(0x2, b"x" * 200)
        ws._send_frame(0x2, b"x" * 70000)
        self.assertGreater(len(wfile.getvalue()), 70200)

        # Simulate write error on close
        ws.wfile = MagicMock()
        ws.wfile.write.side_effect = OSError("broken")
        ws.close(force=True)
        # Second close is noop on frame sending
        ws.close(force=False)

    def test_read_payload_length_variants(self):
        ws = micmic.WebSocketClient(io.BytesIO(struct.pack("!H", 300)), io.BytesIO())
        self.assertEqual(ws._read_payload_length(126), 300)

        ws_big = micmic.WebSocketClient(io.BytesIO(struct.pack("!Q", 20 * 1024 * 1024)), io.BytesIO())
        self.assertIsNone(ws_big._read_payload_length(127))

        ws_eof = micmic.WebSocketClient(io.BytesIO(b""), io.BytesIO())
        self.assertIsNone(ws_eof._read_payload_length(126))
        self.assertIsNone(ws_eof._read_payload_length(127))

    def test_read_frame_error_cases(self):
        # Empty stream
        self.assertIsNone(micmic.WebSocketClient(io.BytesIO(b""), io.BytesIO())._read_frame())
        # Invalid length (127 with >16MB)
        bad_len = struct.pack("!BBQ", 0x82, 127, 20 * 1024 * 1024)
        self.assertIsNone(micmic.WebSocketClient(io.BytesIO(bad_len), io.BytesIO())._read_frame())
        # Truncated mask
        trunc_mask = struct.pack("!BB", 0x82, 0x81) + b"\x01"
        self.assertIsNone(micmic.WebSocketClient(io.BytesIO(trunc_mask), io.BytesIO())._read_frame())
        # Truncated payload
        trunc_pay = struct.pack("!BB", 0x82, 0x05) + b"ab"
        self.assertIsNone(micmic.WebSocketClient(io.BytesIO(trunc_pay), io.BytesIO())._read_frame())

    def test_iter_messages_ping_pong_fragmented_and_close(self):
        frames = b"".join([
            make_ws_frame(0x9, b"p", masked=False),          # ping -> pong
            make_ws_frame(0xA, b"", masked=False),           # pong -> ignore
            make_ws_frame(0x1, b"hel", masked=True, fin=False),
            make_ws_frame(0x0, b"lo", masked=True, fin=True),
            make_ws_frame(0x2, b"\x01\x02", masked=True, fin=True),
            make_ws_frame(0x8, b"", masked=False),           # close
        ])
        wfile = io.BytesIO()
        ws = micmic.WebSocketClient(io.BytesIO(frames), wfile)
        msgs = list(ws.iter_messages())
        self.assertEqual(msgs, [("hello", False), (b"\x01\x02", True)])
        self.assertIn(struct.pack("!BB", 0x8A, 1) + b"p", wfile.getvalue())

        # EOF without close frame
        ws_eof = micmic.WebSocketClient(io.BytesIO(b""), io.BytesIO())
        self.assertEqual(list(ws_eof.iter_messages()), [])


class TestHTTPHandlerAndMain(unittest.TestCase):
    def _make_handler(self, path: str, headers: dict[str, str], rfile_data: bytes = b""):
        bridge = MagicMock()
        server = MagicMock(spec=micmic.MicMicHTTPServer)
        server.audio_bridge = bridge
        server.client_lock = threading.Lock()
        server.active_client = None

        handler = micmic.MicMicHandler.__new__(micmic.MicMicHandler)
        handler.path = path
        handler.headers = headers
        handler.rfile = io.BytesIO(rfile_data)
        handler.wfile = io.BytesIO()
        handler.client_address = ("127.0.0.1", 55555)
        handler.connection = MagicMock()
        handler.server = server
        handler.close_connection = False
        handler.send_error = MagicMock()
        handler.send_response = MagicMock()
        handler.send_header = MagicMock()
        handler.end_headers = MagicMock()
        return handler, server, bridge

    def test_static_get_routes_and_log_message(self):
        handler, _, _ = self._make_handler("/", {})
        handler.log_message("ignored %s", "arg")
        handler.do_GET()
        handler.send_response.assert_called_with(200)

        handler_404, _, _ = self._make_handler("/other", {})
        handler_404.do_GET()
        handler_404.send_error.assert_called_with(404, "Not found")

        handler_500, _, _ = self._make_handler("/index.html", {})
        with patch.object(micmic, "INDEX_FILE", Path("/nonexistent/index.html")):
            handler_500.do_GET()
        handler_500.send_error.assert_called_with(500, "index.html not found")

    def test_websocket_handler_full_flow(self):
        frames = b"".join([
            make_ws_frame(0x1, b"{bad json"),
            make_ws_frame(0x1, json.dumps({"type": "config", "sampleRate": 48000}).encode()),
            make_ws_frame(0x1, json.dumps({"type": "ping", "ts": 99}).encode()),
            make_ws_frame(0x1, json.dumps({"type": "monitor", "enabled": True}).encode()),
            make_ws_frame(0x2, b"\x01\x02\x03\x04"),
            make_ws_frame(0x1, json.dumps({"type": "stop"}).encode()),
            make_ws_frame(0x8, b""),
        ])
        headers = {"Upgrade": "websocket", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}
        handler, server, bridge = self._make_handler("/", headers, frames)
        prev_client = MagicMock()
        server.active_client = prev_client
        handler.connection.setsockopt.side_effect = OSError("no opt")

        handler.do_GET()
        prev_client.close.assert_called_once_with(force=True)
        bridge.start_stream.assert_called_once_with(48000)
        bridge.write_audio.assert_called_once_with(b"\x01\x02\x03\x04")
        bridge.set_monitor.assert_any_call(True)
        bridge.set_monitor.assert_any_call(False)
        bridge.stop_stream.assert_called()

    def test_websocket_handler_oserror(self):
        headers = {"Upgrade": "websocket", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}
        handler, _, _ = self._make_handler("/", headers, b"")
        with patch.object(micmic.WebSocketClient, "send_text", side_effect=OSError("boom")):
            handler.do_GET()

    def test_main_and_signal_handler(self):
        for ips in ([], ["192.168.1.5"]):
            mock_httpd = MagicMock()
            mock_httpd.client_lock = threading.Lock()
            mock_httpd.active_client = MagicMock()
            mock_bridge = MagicMock()
            captured_signals = {}

            def fake_signal(sig, fn):
                captured_signals[sig] = fn

            def fake_serve():
                captured_signals[signal.SIGINT](signal.SIGINT, None)
                # Second signal call tests shutdown_event.is_set()
                captured_signals[signal.SIGINT](signal.SIGINT, None)

            mock_httpd.serve_forever.side_effect = fake_serve

            with patch("micmic.ensure_certificates", return_value=(Path("k"), Path("c"), ips)), patch(
                "micmic.AudioBridge", return_value=mock_bridge
            ), patch("micmic.MicMicHTTPServer", return_value=mock_httpd), patch(
                "micmic.ssl.SSLContext"
            ), patch("micmic.signal.signal", side_effect=fake_signal):
                micmic.main()

            mock_bridge.init.assert_called_once()
            mock_bridge.cleanup.assert_called()
            mock_httpd.server_close.assert_called_once()

    def test_entrypoint_dunder_main(self):
        with patch("ssl.SSLContext"), patch("signal.signal"), patch(
            "http.server.ThreadingHTTPServer.server_bind"
        ), patch("http.server.ThreadingHTTPServer.server_activate"), patch(
            "http.server.ThreadingHTTPServer.serve_forever"
        ), patch("http.server.ThreadingHTTPServer.server_close"), patch(
            "subprocess.check_output", return_value="1"
        ), patch("subprocess.run"), patch("pathlib.Path.mkdir"), patch(
            "pathlib.Path.exists", return_value=True
        ), patch("pathlib.Path.read_text", return_value=""), patch("pathlib.Path.write_text"):
            runpy.run_path(str(Path(micmic.__file__)), run_name="__main__")


if __name__ == "__main__":
    unittest.main()
