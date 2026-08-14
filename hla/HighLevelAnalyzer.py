"""
Saleae Logic 2 High Level Analyzer.

Wraps any lower-level analyzer (I2C, SPI, UART, etc.) and forwards every
decoded frame as a JSON line over a TCP socket to an independent viewer
process, so the data can be graphed live outside of Logic 2.

This HLA acts as the *client*: it connects out to a viewer process that is
listening (see viewer/viewer_server.py). It reconnects automatically in the
background if the viewer isn't running yet or drops the connection, so you
can start Logic 2's capture and the viewer in either order.
"""

import json
import socket
import threading
import time

from saleae.analyzers import HighLevelAnalyzer, AnalyzerFrame, StringSetting, NumberSetting


class SocketStreamHLA(HighLevelAnalyzer):
    # Settings shown in the Logic 2 UI when you attach this HLA.
    # Saleae's Setting classes have no built-in default_value, so these
    # fields render blank in the UI -- but leaving them blank is fine: the
    # code below falls back to 127.0.0.1:9123 automatically.
    host = StringSetting(label='Viewer Host (default: 127.0.0.1)')
    port = NumberSetting(label='Viewer Port (default: 9123)', min_value=1, max_value=65535)

    DEFAULT_HOST = '127.0.0.1'
    DEFAULT_PORT = 9123

    result_types = {
        'measurement': {
            'format': '{{data.value}}'
        }
    }

    def __init__(self):
        print('[SocketStreamHLA] loaded HighLevelAnalyzer.py version 0.1.1 (relative-time fix)')

        host_str = self.host.strip() if isinstance(self.host, str) else ''
        self.host_value = host_str if host_str else self.DEFAULT_HOST

        try:
            port_num = int(self.port) if self.port else 0
        except (TypeError, ValueError):
            port_num = 0
        self.port_value = port_num if port_num > 0 else self.DEFAULT_PORT

        print(f'[SocketStreamHLA] connecting to viewer at {self.host_value}:{self.port_value}')

        self._sock = None
        self._lock = threading.Lock()
        self._stop = False
        self._frames_seen = 0
        self._frames_sent = 0

        # frame.start_time / end_time are `SaleaeTime` -- an absolute
        # wall-clock time that deliberately has no float() conversion.
        # Only the *difference* of two SaleaeTimes (a SaleaeTimeDelta)
        # converts to float seconds. We record the first frame's time as a
        # reference point and report everything relative to it, which is
        # also what you want for a live plot (starts near 0, not at a huge
        # UNIX epoch value).
        self._t0 = None

        # Try hard to connect *right now*, blocking briefly. This matters a
        # lot when reprocessing an already-finished capture: Logic 2 can
        # call decode() for every frame almost instantly, much faster than
        # a background reconnect loop that only tries once a second -- so
        # without this, the whole capture can get decoded and dropped
        # before the socket ever connects.
        self._connect_blocking(timeout_total=5.0)

        self._connect_thread = threading.Thread(target=self._connection_worker, daemon=True)
        self._connect_thread.start()

    def _connect_blocking(self, timeout_total=5.0):
        deadline = time.time() + timeout_total
        attempt = 0
        while time.time() < deadline:
            attempt += 1
            try:
                s = socket.create_connection((self.host_value, self.port_value), timeout=0.5)
                with self._lock:
                    self._sock = s
                print(f'[SocketStreamHLA] connected to viewer at '
                      f'{self.host_value}:{self.port_value} (attempt {attempt})')
                return
            except OSError:
                time.sleep(0.2)
        print(f'[SocketStreamHLA] WARNING: could not connect to viewer at '
              f'{self.host_value}:{self.port_value} within {timeout_total}s. '
              f'Make sure viewer_server.py is already running before attaching this HLA / '
              f'starting the capture. Will keep retrying in the background.')

    def _connection_worker(self):
        """Background loop: keeps a live connection to the viewer, reconnecting as needed."""
        while not self._stop:
            with self._lock:
                have_socket = self._sock is not None
            if not have_socket:
                try:
                    s = socket.create_connection((self.host_value, self.port_value), timeout=1.0)
                    with self._lock:
                        self._sock = s
                except OSError:
                    time.sleep(1.0)
                    continue
            time.sleep(1.0)

    def _send(self, payload: dict):
        """Best-effort send; silently drops data if the viewer isn't connected."""
        self._frames_seen += 1
        line = (json.dumps(payload) + '\n').encode('utf-8')
        with self._lock:
            if self._sock is None:
                if self._frames_seen % 50 == 1:
                    print(f'[SocketStreamHLA] dropped frame #{self._frames_seen} '
                          f'-- no viewer connected at {self.host_value}:{self.port_value}')
                return
            try:
                self._sock.sendall(line)
                self._frames_sent += 1
                if self._frames_sent % 50 == 1:
                    print(f'[SocketStreamHLA] sent frame #{self._frames_sent} '
                          f'(seen {self._frames_seen} total): {payload}')
            except OSError:
                try:
                    self._sock.close()
                except OSError:
                    pass
                self._sock = None

    def _extract_value(self, frame):
        """Pulls a representative value out of whatever the upstream analyzer produced."""
        if not frame.data:
            return None
        for key in ('value', 'data', 'mosi', 'miso', 'error'):
            if key in frame.data:
                raw = frame.data[key]
                if isinstance(raw, (bytes, bytearray)):
                    return raw.hex()
                return raw
        return None

    def _time_to_seconds(self, t):
        """
        Converts a Logic 2 `SaleaeTime` to a plain float, as seconds elapsed
        since the first frame this HLA has seen (self._t0).

        `SaleaeTime` is an absolute wall-clock time and has no float()
        conversion. Subtracting two SaleaeTimes produces a SaleaeTimeDelta,
        which *does* support float(). So we lazily latch the first time we
        see as a zero point and convert everything else relative to it.
        """
        if t is None:
            return None
        if isinstance(t, (int, float)):
            return float(t)
        if self._t0 is None:
            self._t0 = t
        try:
            delta = t - self._t0
            return float(delta)
        except (TypeError, ValueError):
            pass
        # Fallback for older/newer SDKs where the type differs.
        try:
            return float(t)
        except (TypeError, ValueError):
            pass
        for attr in ('as_float', 'total_seconds', 'get_time'):
            fn = getattr(t, attr, None)
            if callable(fn):
                try:
                    return float(fn())
                except (TypeError, ValueError):
                    continue
        try:
            return float(str(t))
        except (TypeError, ValueError):
            return None

    def decode(self, frame):
        value = None
        try:
            value = self._extract_value(frame)
            payload = {
                'start_time': self._time_to_seconds(frame.start_time),
                'end_time': self._time_to_seconds(frame.end_time),
                'type': frame.type,
                'value': value,
            }
            # Carry the channel through if the underlying analyzer provides
            # one (e.g. I2S reports channel 0/1 for left/right). Without
            # this, multi-channel data gets merged into a single series on
            # the viewer side, which looks like noise even when the
            # underlying signal is perfectly clean.
            if frame.data and 'channel' in frame.data:
                payload['channel'] = frame.data['channel']
            self._send(payload)
        except Exception as exc:
            # Never let a single bad frame take down the whole decode pipeline.
            self._send({'error': f'{type(exc).__name__}: {exc}'})

        # Also surface it back into Logic 2's own analyzer track.
        return AnalyzerFrame('measurement', frame.start_time, frame.end_time, {'value': value})

    def __del__(self):
        self._stop = True
        with self._lock:
            if self._sock is not None:
                try:
                    self._sock.close()
                except OSError:
                    pass
