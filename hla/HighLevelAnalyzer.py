"""
Saleae Logic 2 High Level Analyzer.

Wraps any lower-level analyzer (I2S, I2C, SPI, UART, etc.) and forwards every
decoded frame as a JSON line over a TCP socket to an independent viewer
process, so the data can be graphed live outside of Logic 2.

This HLA acts as the *client*: it connects out to a viewer process that is
listening (see viewer/viewer_server.py).

Design notes
------------
* decode() never touches the network. It only formats one JSON line and
  appends it to an in-memory buffer, so the capture/decode pipeline can't be
  stalled by a slow, missing or hung viewer.
* A background sender thread owns the socket. It (re)connects as needed and
  ships buffered lines in large batches, which is what makes high frame rates
  (e.g. 48 kHz stereo I2S, ~96k frames/s) practical.
* Frames decoded before the viewer is reachable are kept in the buffer (up to
  MAX_BUFFERED_LINES) and sent once it connects, so reprocessing a finished
  capture works even if the viewer is started a little late.
* The sender thread holds no reference to the HLA object. When Logic 2
  discards this instance (settings change, re-analysis), it gets garbage
  collected normally and its sender is told to flush and shut down, instead
  of leaking a thread + socket per re-run.
* Each instance announces itself with a unique session id. The viewer uses
  that to start a fresh plot when Logic 2 re-runs the analyzer, since the
  new instance's timestamps start again from 0.
"""

import collections
import json
import select
import socket
import threading
import time
import uuid
import weakref

from saleae.analyzers import HighLevelAnalyzer, AnalyzerFrame, StringSetting, NumberSetting

HLA_VERSION = '0.2.0'

# Upper bound on lines waiting to be sent (~100 bytes each). If the viewer is
# absent or can't keep up, the *oldest* lines are discarded beyond this.
MAX_BUFFERED_LINES = 500000
# Max lines per sendall() call.
SEND_BATCH_LINES = 4096
# How long a stopping sender keeps trying to flush what's left.
SHUTDOWN_FLUSH_SECONDS = 2.0
# Interval for progress messages in Logic 2's console.
REPORT_INTERVAL_SECONDS = 5.0

_JSON_SEPARATORS = (',', ':')


def _encode_line(payload):
    return (json.dumps(payload, separators=_JSON_SEPARATORS, default=str) + '\n').encode('utf-8')


class _Sender(object):
    """
    Owns the socket and the background thread for one HLA instance.

    Deliberately holds no reference back to the HLA, so the HLA can be
    garbage collected while this thread is still running.
    """

    def __init__(self, host, port, session_id, max_buffered):
        self.host = host
        self.port = port
        self._hello = _encode_line({
            'type': '__session__',
            'session': session_id,
            'hla_version': HLA_VERSION,
        })
        self._max_buffered = max_buffered
        # deque.append / popleft are thread-safe in CPython; maxlen makes
        # append discard the oldest line when full, so put() never blocks.
        self._queue = collections.deque(maxlen=max_buffered)
        self._stop_event = threading.Event()
        self.lines_sent = 0
        self.lines_dropped = 0
        self._thread = threading.Thread(target=self._run,
                                        name='SocketStreamHLA-sender-' + session_id[:8])
        self._thread.daemon = True
        self._thread.start()

    def put(self, line):
        """Queue one encoded line. Called from decode(); never blocks."""
        if len(self._queue) >= self._max_buffered:
            self.lines_dropped += 1  # append below evicts the oldest line
        self._queue.append(line)

    def stop(self):
        """Ask the thread to flush what it can and exit. Safe to call repeatedly."""
        self._stop_event.set()

    def _connect(self):
        try:
            sock = socket.create_connection((self.host, self.port), timeout=1.0)
        except OSError:
            return None
        # Generous timeout for sends: this thread is the only one that waits
        # on it, so a slow viewer delays delivery but never stalls decode().
        sock.settimeout(10.0)
        try:
            sock.sendall(self._hello)
        except OSError:
            sock.close()
            return None
        print('[SocketStreamHLA] connected to viewer at {}:{}'.format(self.host, self.port))
        return sock

    @staticmethod
    def _peer_closed(sock):
        """
        The viewer never sends anything, so if the socket is readable the
        viewer has closed (or reset) the connection. Checking this before
        each send catches a restarted viewer *before* a batch is written into
        a dead connection, where it would silently vanish.
        """
        try:
            readable, _, _ = select.select([sock], [], [], 0)
            if not readable:
                return False
            return sock.recv(4096) == b''
        except (OSError, ValueError):
            return True

    def _run(self):
        sock = None
        warned_unreachable = False
        flush_deadline = None
        next_report = time.monotonic() + REPORT_INTERVAL_SECONDS
        last_reported = (0, 0)
        queue = self._queue

        while True:
            if self._stop_event.is_set():
                if flush_deadline is None:
                    flush_deadline = time.monotonic() + SHUTDOWN_FLUSH_SECONDS
                if not queue or time.monotonic() > flush_deadline:
                    break

            now = time.monotonic()
            if now >= next_report:
                next_report = now + REPORT_INTERVAL_SECONDS
                current = (self.lines_sent, self.lines_dropped)
                if current != last_reported:
                    last_reported = current
                    print('[SocketStreamHLA] sent {} frames, dropped {}, {} waiting'.format(
                        self.lines_sent, self.lines_dropped, len(queue)))

            if sock is None:
                sock = self._connect()
                if sock is None:
                    if self._stop_event.is_set():
                        break  # don't wait around for a viewer while shutting down
                    if not warned_unreachable:
                        warned_unreachable = True
                        print('[SocketStreamHLA] viewer not reachable at {}:{} yet; '
                              'buffering up to {} frames and retrying in the background. '
                              'Start viewer_server.py to receive them.'.format(
                                  self.host, self.port, self._max_buffered))
                    self._stop_event.wait(0.5)
                    continue
                warned_unreachable = False

            batch = []
            try:
                while len(batch) < SEND_BATCH_LINES:
                    batch.append(queue.popleft())
            except IndexError:
                pass

            if not batch:
                self._stop_event.wait(0.01)
                continue

            error = 'viewer closed the connection' if self._peer_closed(sock) else None
            if error is None:
                try:
                    sock.sendall(b''.join(batch))
                    self.lines_sent += len(batch)
                except OSError as exc:
                    error = str(exc)
            if error is not None:
                # Put the batch back so it goes out on the next connection
                # instead of being lost.
                queue.extendleft(reversed(batch))
                print('[SocketStreamHLA] lost connection to viewer ({}); '
                      'will reconnect'.format(error))
                try:
                    sock.close()
                except OSError:
                    pass
                sock = None

        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        print('[SocketStreamHLA] sender stopped: sent {} frames, dropped {}'.format(
            self.lines_sent, self.lines_dropped + len(queue)))


class SocketStreamHLA(HighLevelAnalyzer):
    # Settings shown in the Logic 2 UI when you attach this HLA.
    # Saleae's Setting classes have no built-in default_value, so these
    # fields render blank in the UI -- leaving them blank is fine: the code
    # below falls back to the defaults.
    host = StringSetting(label='Viewer Host (default: 127.0.0.1)')
    port = NumberSetting(label='Viewer Port (default: 9123)', min_value=1, max_value=65535)
    sign_bits = NumberSetting(
        label='Treat values as signed N-bit (blank/0 = as reported; e.g. 16 or 24 for I2S)',
        min_value=0, max_value=64)

    DEFAULT_HOST = '127.0.0.1'
    DEFAULT_PORT = 9123

    result_types = {
        'measurement': {
            'format': '{{data.value}}'
        }
    }

    def __init__(self):
        print('[SocketStreamHLA] loaded HighLevelAnalyzer.py version ' + HLA_VERSION)

        host_str = self.host.strip() if isinstance(self.host, str) else ''
        self.host_value = host_str if host_str else self.DEFAULT_HOST
        self.port_value = self._positive_int(self.port) or self.DEFAULT_PORT
        self.sign_bits_value = self._positive_int(self.sign_bits)

        # frame.start_time / end_time are `SaleaeTime` -- an absolute time
        # that has no float() conversion. Only the *difference* of two
        # SaleaeTimes (a SaleaeTimeDelta) converts to float seconds, so the
        # first frame's time is latched as a zero point.
        self._t0 = None

        self._session_id = uuid.uuid4().hex
        self._sender = _Sender(self.host_value, self.port_value,
                               self._session_id, MAX_BUFFERED_LINES)
        # Stop the sender when this instance is garbage collected (or at
        # interpreter exit). The callback is bound to the sender, not to
        # self, so it doesn't keep this instance alive.
        try:
            self._finalizer = weakref.finalize(self, self._sender.stop)
        except TypeError:
            self._finalizer = None

        print('[SocketStreamHLA] streaming to viewer at {}:{} (session {}{})'.format(
            self.host_value, self.port_value, self._session_id[:8],
            ', signed {}-bit'.format(self.sign_bits_value) if self.sign_bits_value else ''))

    @staticmethod
    def _positive_int(setting_value):
        try:
            n = int(setting_value) if setting_value else 0
        except (TypeError, ValueError):
            n = 0
        return n if n > 0 else 0

    def _to_signed(self, value):
        bits = self.sign_bits_value
        if not bits or isinstance(value, bool) or not isinstance(value, int):
            return value
        full = 1 << bits
        if (full >> 1) <= value < full:
            return value - full
        return value

    def _extract_value(self, frame):
        """Pulls a representative value out of whatever the upstream analyzer produced."""
        if not frame.data:
            return None
        for key in ('value', 'data', 'mosi', 'miso', 'error'):
            if key in frame.data:
                raw = frame.data[key]
                if isinstance(raw, (bytes, bytearray)):
                    # Send bytes as a real integer (big-endian), not a bare
                    # hex string -- "10" is ambiguous between 10 and 0x10.
                    raw = int.from_bytes(bytes(raw), 'big') if raw else None
                return self._to_signed(raw)
        return None

    def _time_to_seconds(self, t):
        """Converts a Logic 2 `SaleaeTime` to float seconds since this instance's first frame."""
        if t is None:
            return None
        if isinstance(t, (int, float)):
            return float(t)
        if self._t0 is None:
            self._t0 = t
        try:
            return float(t - self._t0)
        except (TypeError, ValueError):
            pass
        # Fallbacks for SDK versions where the type differs.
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
            # one (e.g. I2S reports channel 0/1 for left/right), so the viewer
            # can plot each channel as its own series.
            if frame.data and 'channel' in frame.data:
                payload['channel'] = frame.data['channel']
            line = _encode_line(payload)
        except Exception as exc:
            # Never let a single bad frame take down the whole decode pipeline.
            line = _encode_line({'error': '{}: {}'.format(type(exc).__name__, exc)})
        self._sender.put(line)

        # Also surface it back into Logic 2's own analyzer track.
        return AnalyzerFrame('measurement', frame.start_time, frame.end_time, {'value': value})

    def __del__(self):
        sender = getattr(self, '_sender', None)
        if sender is not None:
            sender.stop()
