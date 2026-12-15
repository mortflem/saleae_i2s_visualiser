"""
Standalone viewer process for the Saleae Socket Stream HLA.

This is a completely separate process from Logic 2. It listens on a TCP
port, accepts the connection opened by the HLA plugin, and plots incoming
measurements live as they arrive.

Usage:
    python viewer_server.py --host 127.0.0.1 --port 9123

You can start this before or after you begin a capture in Logic 2 -- the
HLA buffers frames and reconnects automatically until this process is
listening.

Performance notes
-----------------
* A network thread parses incoming JSON and hands over *batches* of samples
  per channel; the GUI thread drains everything that's waiting on every tick,
  so the display doesn't fall behind at high frame rates (e.g. I2S audio).
* Samples are stored in fixed-size numpy buffers (--max-points per channel),
  so memory stays bounded and per-tick work only touches the visible window.
* When the visible window holds more points than the screen has pixels, a
  channel is drawn as a filled min/max band (one bucket per pixel), like an
  audio editor's zoomed-out waveform. Peaks stay visible and it renders in
  milliseconds instead of stroking hundreds of thousands of segments.
"""

import argparse
import json
import os
import queue
import socket
import sys
import threading
import time

import numpy as np
import matplotlib

DEFAULT_CHANNEL = '(none)'
# Cycle of colors for however many distinct channels show up (e.g. I2S's 0/1
# for left/right).
CHANNEL_COLORS = ['#1f77b4', '#d62728', '#2ca02c', '#9467bd', '#ff7f0e']

# When a channel has more than this many visible points per horizontal screen
# pixel, it is drawn as a filled min/max band instead of a line.
BAND_POINTS_PER_PIXEL = 2
# Draw point markers only when zoomed in this far (points per channel).
MARKER_MAX_POINTS = 600
# Max time the GUI thread spends ingesting queued data per tick.
INGEST_BUDGET_SECONDS = 0.15
# The FFT uses all stored samples, averaging up to this many Hann-windowed
# segments spread across them (Welch's method), recomputed at most this often
# while data is still arriving.
FFT_MAX_SEGMENTS = 64
FFT_MIN_INTERVAL_SECONDS = 0.5


# ---------------------------------------------------------------------------
# GUI backend selection
# ---------------------------------------------------------------------------

def select_interactive_backend():
    """
    Picks a GUI backend that can actually open a window.

    matplotlib.use() called before pyplot is imported only *records* the
    choice -- it never checks the toolkit is installed -- so it can't be used
    to probe for a working backend. plt.switch_backend() really imports the
    backend and raises ImportError if it can't load, so try each candidate
    with that. Honors MPLBACKEND if the user set it explicitly.
    """
    import matplotlib.pyplot as plt

    if os.environ.get('MPLBACKEND'):
        return plt, matplotlib.get_backend()

    candidates = ['MacOSX'] if sys.platform == 'darwin' else []
    candidates += ['TkAgg', 'QtAgg', 'Qt5Agg', 'GTK3Agg', 'WXAgg']
    errors = []
    for name in candidates:
        try:
            plt.switch_backend(name)
            return plt, name
        except Exception as exc:  # ImportError, or a toolkit-specific error
            errors.append('  {}: {}'.format(name, exc))

    print('[viewer] ERROR: no interactive GUI backend could be loaded, so no window can be shown.\n'
          + '\n'.join(errors) + '\n'
          '         Install one, e.g.: sudo apt-get install python3-tk\n'
          '         or: pip install PyQt5\n'
          '         (and make sure a display is available, e.g. $DISPLAY on Linux).',
          file=sys.stderr)
    return plt, None


# ---------------------------------------------------------------------------
# Network side
# ---------------------------------------------------------------------------

def numeric_value(v):
    """
    Converts a measurement value to a float for plotting, or None.

    Accepts numbers, decimal strings, and hex strings *with* a 0x prefix.
    Bare hex strings are not accepted because they are ambiguous ("10").
    """
    if isinstance(v, bool):
        return float(v)
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip()
        try:
            if s.lower().lstrip('+-').startswith('0x'):
                return float(int(s, 16))
            return float(s)
        except ValueError:
            return None
    return None


class StreamServer:
    """
    Accepts TCP connections from the HLA, parses newline-delimited JSON on a
    background thread and queues it up in batches for the GUI thread.

    Queue items:
      ('data', {channel: ([times], [values])}, n_received, [skipped_payloads], n_skipped)
      ('session', session_id, peer)
      ('error', message)
    """

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.data_queue = queue.Queue()
        self._server_sock = None
        self._stop = False
        self._conns = set()
        self._conns_lock = threading.Lock()
        self.ready = threading.Event()
        self.bind_error = None

    def start(self):
        t = threading.Thread(target=self._accept_loop, daemon=True)
        t.start()

    def _accept_loop(self):
        try:
            self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._server_sock.bind((self.host, self.port))
            self._server_sock.listen(8)
        except OSError as exc:
            self.bind_error = exc
            print('[viewer] ERROR: cannot listen on {}:{}: {}'.format(self.host, self.port, exc),
                  file=sys.stderr)
            self.ready.set()
            return
        print('[viewer] listening on {}:{}'.format(self.host, self.port))
        self.ready.set()

        while not self._stop:
            try:
                conn, addr = self._server_sock.accept()
            except OSError:
                break
            print('[viewer] HLA connected from {}'.format(addr))
            threading.Thread(target=self._client_loop, args=(conn, addr), daemon=True).start()

    def _client_loop(self, conn, addr):
        with self._conns_lock:
            self._conns.add(conn)
        try:
            self._receive(conn, addr)
        finally:
            with self._conns_lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    def _receive(self, conn, addr):
        buf = b''
        while not self._stop:
            try:
                chunk = conn.recv(262144)
            except OSError:
                break
            if not chunk:
                print('[viewer] HLA disconnected ({})'.format(addr))
                break
            buf += chunk
            if b'\n' not in chunk:
                continue
            lines = buf.split(b'\n')
            buf = lines.pop()  # incomplete trailing line, if any
            self._parse_lines(lines, addr)

    def _parse_lines(self, lines, addr):
        per_channel = {}
        received = 0
        skipped = 0
        skipped_examples = []

        def flush():
            if received:
                self.data_queue.put(('data', per_channel, received, skipped_examples, skipped))

        for line in lines:
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except ValueError:
                continue  # e.g. a line cut in half by a dropped connection
            if not isinstance(payload, dict):
                continue

            if payload.get('type') == '__session__':
                # Keep ordering: data before the marker belongs to the old session.
                flush()
                per_channel, received, skipped, skipped_examples = {}, 0, 0, []
                self.data_queue.put(('session', payload.get('session'), addr))
                continue

            received += 1
            if 'error' in payload:
                self.data_queue.put(('error', payload['error']))
                continue

            t = payload.get('start_time')
            v = numeric_value(payload.get('value'))
            if not isinstance(t, (int, float)) or v is None:
                skipped += 1
                if len(skipped_examples) < 3:
                    skipped_examples.append(payload)
                continue

            ch = payload.get('channel', DEFAULT_CHANNEL)
            try:
                hash(ch)
            except TypeError:
                ch = str(ch)
            entry = per_channel.get(ch)
            if entry is None:
                entry = per_channel[ch] = ([], [])
            entry[0].append(float(t))
            entry[1].append(v)

        flush()

    def drain(self):
        """Discards everything currently queued; returns the last session id seen (if any)."""
        last_session = None
        while True:
            try:
                item = self.data_queue.get_nowait()
            except queue.Empty:
                return last_session
            if item[0] == 'session':
                last_session = item[1]

    def stop(self):
        """
        Stops listening and drops all HLA connections. shutdown() is needed
        because, on Linux, close() alone doesn't wake a thread blocked in
        accept()/recv(), which keeps the port open.
        """
        self._stop = True
        with self._conns_lock:
            conns = list(self._conns)
        socks = conns + ([self._server_sock] if self._server_sock else [])
        for s in socks:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Data storage / processing
# ---------------------------------------------------------------------------

class SeriesBuffer:
    """
    Bounded, time-sorted sample store for one channel, backed by numpy.

    Keeps at least the newest `max_points` samples. Data is always contiguous
    and sorted by time, so the visible window is found with a binary search.
    Samples older than the newest one already stored are dropped (counted in
    `out_of_order`) to keep that guarantee.
    """

    def __init__(self, max_points):
        self.max_points = int(max_points)
        capacity = self.max_points + max(self.max_points // 4, 1024)
        self._t = np.empty(capacity, dtype=np.float64)
        self._v = np.empty(capacity, dtype=np.float64)
        self.n = 0
        self.out_of_order = 0
        # Bumped on every change to the stored samples (including old ones
        # scrolling out of a full buffer, where `n` stays the same), so
        # callers can cache derived results such as the FFT.
        self.version = 0

    def clear(self):
        self.n = 0
        self.version += 1

    def append(self, times, values):
        ts = np.asarray(times, dtype=np.float64)
        vs = np.asarray(values, dtype=np.float64)
        if ts.size == 0:
            return

        # Enforce non-decreasing time order.
        prev = self._t[self.n - 1] if self.n else -np.inf
        running = np.maximum.accumulate(np.concatenate(([prev], ts)))[:-1]
        keep = ts >= running
        if not keep.all():
            self.out_of_order += int((~keep).sum())
            ts, vs = ts[keep], vs[keep]
        k = ts.size
        if k == 0:
            return
        self.version += 1

        if k >= self.max_points:
            self._t[:self.max_points] = ts[-self.max_points:]
            self._v[:self.max_points] = vs[-self.max_points:]
            self.n = self.max_points
            return

        if self.n + k > self._t.size:
            keep_old = self.max_points - k
            start = self.n - keep_old
            self._t[:keep_old] = self._t[start:self.n].copy()
            self._v[:keep_old] = self._v[start:self.n].copy()
            self.n = keep_old

        self._t[self.n:self.n + k] = ts
        self._v[self.n:self.n + k] = vs
        self.n += k

    def times(self):
        return self._t[:self.n]

    def values(self):
        return self._v[:self.n]

    def window(self, xmin, xmax):
        t = self._t[:self.n]
        i0 = int(np.searchsorted(t, xmin, side='left'))
        i1 = int(np.searchsorted(t, xmax, side='right'))
        return t[i0:i1], self._v[i0:i1]


def minmax_band(t, v, n_buckets):
    """
    Splits a long trace into `n_buckets` consecutive buckets (about one per
    screen pixel) and returns (x, lo, hi): each bucket's start time, minimum
    and maximum. Drawn as a filled band, this shows the signal's full
    amplitude and every spike when zoomed out, and it is far cheaper to
    render than a polyline that zig-zags through thousands of points.
    """
    n = t.size
    n_buckets = max(1, min(n_buckets, n))
    per = n // n_buckets
    m = per * n_buckets
    vv = v[:m].reshape(n_buckets, per)
    lo = vv.min(axis=1)
    hi = vv.max(axis=1)
    x = t[:m:per].copy()
    if m < n:  # fold the leftover tail into the last bucket
        lo[-1] = min(lo[-1], v[m:].min())
        hi[-1] = max(hi[-1], v[m:].max())
    # Close the band at the last sample's time.
    x = np.append(x, t[-1])
    lo = np.append(lo, lo[-1])
    hi = np.append(hi, hi[-1])
    return x, lo, hi


def band_polygon_xy(x, lo, hi):
    return np.column_stack((np.concatenate((x, x[::-1])), np.concatenate((hi, lo[::-1]))))


def compute_spectrum(t, v, nfft_max=8192, max_segments=16, min_points=16):
    """
    Amplitude spectrum (dB) of one channel's visible samples.

    * Sample interval = median spacing of the timestamps.
    * Evenly spaced data (the normal case, e.g. I2S) is used as-is. Irregular
      data is resampled onto a uniform grid at that *same* rate -- never at a
      lower one, which would alias high frequencies down into the plot.
    * Long windows are handled by averaging up to `max_segments` Hann-windowed
      segments of `nfft_max` samples (Welch's method) rather than squeezing
      the whole window into one FFT, so nothing gets decimated without a
      low-pass filter.

    Scaled so a sine of amplitude A reads about 20*log10(A) dB.
    """
    n = t.size
    if n < min_points:
        return None, None
    d = np.diff(t)
    step = max(1, d.size // 200000)
    dt = float(np.median(d[::step]))
    if not dt > 0:
        return None, None

    uniform = float(np.max(np.abs(d - dt))) <= 0.01 * dt
    if uniform:
        total = n
    else:
        total = int((t[-1] - t[0]) / dt) + 1
    nseg = min(nfft_max, total)
    if nseg < min_points:
        return None, None
    n_segments = max(1, min(max_segments, total // nseg))

    window = np.hanning(nseg)
    acc = np.zeros(nseg // 2 + 1)
    if uniform:
        starts = np.linspace(0, n - nseg, n_segments).astype(int)
        segments = (v[s:s + nseg] for s in starts)
    else:
        offsets = np.arange(nseg) * dt
        starts = np.linspace(t[0], t[-1] - offsets[-1], n_segments)
        segments = (np.interp(s + offsets, t, v) for s in starts)
    for seg in segments:
        seg = seg - seg.mean()
        acc += np.abs(np.fft.rfft(seg * window)) ** 2
    amplitude = np.sqrt(acc / n_segments) * 2.0 / window.sum()
    freqs = np.fft.rfftfreq(nseg, d=dt)
    # Skip the 0 Hz bin: the mean was removed, so it only shows window leakage.
    return freqs[1:], 20.0 * np.log10(amplitude[1:] + 1e-12)


def seconds_to_label(s):
    if s < 1e-3:
        return '{:.1f}us'.format(s * 1e6)
    if s < 1:
        return '{:.1f}ms'.format(s * 1e3)
    if s < 10:
        return '{:.2f}s'.format(s)
    return '{:.0f}s'.format(s)


# ---------------------------------------------------------------------------
# GUI
# ---------------------------------------------------------------------------

class LiveViewer:
    def __init__(self, plt, server, window, min_window, max_points, auto_clear):
        from matplotlib.widgets import Button, CheckButtons
        from matplotlib.patches import Polygon
        self._CheckButtons = CheckButtons
        self._Polygon = Polygon

        self.plt = plt
        self.server = server
        self.max_points = max_points
        self.auto_clear = auto_clear
        self.initial_window = window
        self.min_width = max(min_window, 1e-9)

        # channel_key -> {'buf': SeriesBuffer, 'line', 'fft_line', 'visible'}
        self.series = {}
        self.session = None
        self.stats = {'received': 0, 'skipped': 0, 'skipped_printed': 0}
        self._rate_window = []  # (monotonic time, received) samples for the rate display

        # While `auto_follow` is True the visible window tracks the newest
        # data. Scrolling or dragging turns it off and freezes the view, like
        # scrubbing Saleae's own timeline; double-click snaps back to live.
        self.state = {
            'xmin': None,
            'xmax': None,
            'width': window,
            'auto_follow': True,
            'dragging': False,
            'press_xdata': None,
            'press_xlim': None,
        }

        fig = self.fig = plt.figure(figsize=(11, 8))
        self.ax = fig.add_axes([0.09, 0.45, 0.70, 0.47])
        self.ax_fft = fig.add_axes([0.09, 0.08, 0.70, 0.24])
        self.check_ax = fig.add_axes([0.83, 0.55, 0.15, 0.35])
        self.check_ax.set_axis_off()
        self.check_widget = None

        ax = self.ax
        ax.set_xlabel('Time (s)')
        ax.set_ylabel('Value')
        ax.set_title('Saleae Live Measurement Stream  '
                     '(scroll to zoom, drag to pan, double-click to follow live)')
        ax.grid(True, alpha=0.3)
        self.status_text = ax.text(0.01, 0.98, 'Waiting for HLA connection...',
                                   transform=ax.transAxes, va='top', fontsize=9, color='gray')

        self.ax_fft.set_xlabel('Frequency (Hz)')
        self.ax_fft.set_ylabel('Magnitude (dB)')
        self.ax_fft.set_title('FFT of all captured data (independent of zoom)', fontsize=10)
        self.ax_fft.grid(True, alpha=0.3)

        fig.canvas.mpl_connect('scroll_event', self.on_scroll)
        fig.canvas.mpl_connect('button_press_event', self.on_press)
        fig.canvas.mpl_connect('motion_notify_event', self.on_motion)
        fig.canvas.mpl_connect('button_release_event', self.on_release)

        ax_clear = fig.add_axes([0.83, 0.02, 0.12, 0.06])
        self.clear_button = Button(ax_clear, 'Clear')
        self.clear_button.on_clicked(lambda _e: self.clear(drain_queue=True, reason='Cleared'))

    # -- series management --------------------------------------------------

    @staticmethod
    def _label(key):
        return 'channel {}'.format(key) if key != DEFAULT_CHANNEL else 'value'

    def get_series(self, key):
        s = self.series.get(key)
        if s is None:
            color = CHANNEL_COLORS[len(self.series) % len(CHANNEL_COLORS)]
            label = self._label(key)
            (line,) = self.ax.plot([], [], linewidth=1, color=color, label=label,
                                   marker='o', markersize=3)
            band = self._Polygon(np.zeros((1, 2)), closed=True, facecolor=color, edgecolor=color,
                           linewidth=0.8, alpha=0.55, visible=False)
            self.ax.add_patch(band)
            (fft_line,) = self.ax_fft.plot([], [], linewidth=1, color=color, label=label)
            s = {'buf': SeriesBuffer(self.max_points), 'line': line, 'band': band,
                 'fft_line': fft_line, 'visible': True,
                 'fft_version': -1, 'fft_data': (None, None), 'fft_time': 0.0}
            self.series[key] = s
            self.rebuild_checkboxes()
        return s

    def rebuild_checkboxes(self):
        """
        CheckButtons can't grow, and channels only become known as data
        arrives, so the widget is recreated whenever a new channel appears.
        """
        self.check_ax.clear()
        self.check_ax.set_axis_off()
        keys = list(self.series.keys())
        if not keys:
            self.check_widget = None
            return
        labels = [self._label(k) for k in keys]
        widget = self._CheckButtons(self.check_ax, labels, [self.series[k]['visible'] for k in keys])
        for i, key in enumerate(keys):
            widget.labels[i].set_color(self.series[key]['line'].get_color())
        label_to_key = dict(zip(labels, keys))

        def on_check_clicked(label):
            key = label_to_key[label]
            self.series[key]['visible'] = not self.series[key]['visible']
            self.refresh()

        widget.on_clicked(on_check_clicked)
        self.check_widget = widget  # keep a reference so it isn't GC'd
        self.fig.canvas.draw_idle()

    def clear(self, drain_queue=False, reason='Cleared'):
        if drain_queue:
            session = self.server.drain()
            if session is not None:
                self.session = session
        for s in self.series.values():
            s['buf'].clear()
            s['line'].set_data([], [])
            s['band'].set_visible(False)
            s['fft_line'].set_data([], [])
            s['fft_version'] = -1
            s['fft_data'] = (None, None)
        self.stats['received'] = 0
        self.stats['skipped'] = 0
        self.stats['skipped_printed'] = 0
        self._rate_window = []
        self.state.update(xmin=None, xmax=None, width=self.initial_window, auto_follow=True)
        self.status_text.set_text(reason + '. Waiting for more data...')
        self.fig.canvas.draw_idle()

    # -- ingest ----------------------------------------------------------------

    def ingest(self):
        deadline = time.monotonic() + INGEST_BUDGET_SECONDS
        q = self.server.data_queue
        while time.monotonic() < deadline:
            try:
                item = q.get_nowait()
            except queue.Empty:
                break
            kind = item[0]
            if kind == 'data':
                _, per_channel, received, skipped_examples, skipped = item
                self.stats['received'] += received
                self.stats['skipped'] += skipped
                for p in skipped_examples:
                    if self.stats['skipped_printed'] < 5:
                        self.stats['skipped_printed'] += 1
                        print('[viewer] skipped frame (not plottable as a number): {}'.format(p))
                for key, (ts, vs) in per_channel.items():
                    self.get_series(key)['buf'].append(ts, vs)
            elif kind == 'session':
                _, session, addr = item
                if self.session is not None and session != self.session and self.auto_clear:
                    print('[viewer] new HLA session from {} -- clearing previous data'.format(addr))
                    self.clear(reason='New capture/analysis session')
                self.session = session
            elif kind == 'error':
                print('[viewer] HLA reported an error: {}'.format(item[1]))

    def _rate(self):
        now = time.monotonic()
        self._rate_window.append((now, self.stats['received']))
        while len(self._rate_window) > 2 and now - self._rate_window[0][0] > 2.0:
            self._rate_window.pop(0)
        (t0, r0), (t1, r1) = self._rate_window[0], self._rate_window[-1]
        return (r1 - r0) / (t1 - t0) if t1 > t0 else 0.0

    # -- drawing ---------------------------------------------------------------

    def refresh(self):
        """Recompute the visible window and redraw the time-domain and FFT plots."""
        st = self.state
        visible_series = [s for s in self.series.values() if s['visible'] and s['buf'].n]
        for s in self.series.values():
            if not s['visible']:
                s['line'].set_data([], [])
                s['band'].set_visible(False)
                s['fft_line'].set_data([], [])
        pixel_width = int(max(200, min(8000, self.ax.bbox.width)))

        rate = self._rate()
        backlog = self.server.data_queue.qsize()

        if visible_series:
            if st['auto_follow'] or st['xmin'] is None:
                tmax = max(float(s['buf'].times()[-1]) for s in visible_series)
                tmin = min(float(s['buf'].times()[0]) for s in visible_series)
                st['xmax'] = tmax
                st['xmin'] = max(tmin, tmax - st['width'])
            xmin, xmax = st['xmin'], st['xmax']
            if not xmax > xmin:
                xmax = xmin + self.min_width

            ymin, ymax = np.inf, -np.inf
            any_fft = False
            total_visible = 0
            for s in visible_series:
                t, v = s['buf'].window(xmin, xmax)
                total_visible += t.size
                if t.size:
                    ymin = min(ymin, float(v.min()))
                    ymax = max(ymax, float(v.max()))
                if t.size > BAND_POINTS_PER_PIXEL * pixel_width:
                    s['band'].set_xy(band_polygon_xy(*minmax_band(t, v, pixel_width)))
                    s['band'].set_visible(True)
                    s['line'].set_data([], [])
                else:
                    s['band'].set_visible(False)
                    s['line'].set_data(t, v)
                    s['line'].set_marker('o' if t.size <= MARKER_MAX_POINTS else 'None')

                freqs, mag_db = self.spectrum_of_all_data(s)
                if freqs is not None:
                    s['fft_line'].set_data(freqs, mag_db)
                    any_fft = True
                else:
                    s['fft_line'].set_data([], [])

            stored = sum(s['buf'].n for s in visible_series)
            self.status_text.set_text(
                '{} points in view, {} stored | {} frames received ({:.0f}/s), {} skipped'
                '{} | view: {}{}'.format(
                    total_visible, stored, self.stats['received'], rate, self.stats['skipped'],
                    ', backlog {}'.format(backlog) if backlog > 2 else '',
                    seconds_to_label(xmax - xmin),
                    ' [live]' if st['auto_follow'] else ' [paused]'))

            if ymax >= ymin:
                pad = (ymax - ymin) * 0.1 or 1.0
                self.ax.set_ylim(ymin - pad, ymax + pad)
            self.ax.set_xlim(xmin, xmax)
            if any_fft:
                self.ax_fft.relim(visible_only=True)
                self.ax_fft.autoscale_view()
        elif self.stats['received'] > 0:
            self.status_text.set_text('{} frames received, but none were plottable as numbers '
                                      '(see console)'.format(self.stats['received']))
        self.fig.canvas.draw_idle()

    def spectrum_of_all_data(self, s):
        """
        Spectrum of EVERY stored sample of this channel, deliberately
        independent of the zoom/pan window. Cached against the buffer's
        version, so zooming and panning cost nothing. While data is still
        streaming in it is recomputed at most every FFT_MIN_INTERVAL_SECONDS,
        and once more as soon as the data stops changing.
        """
        buf = s['buf']
        now = time.monotonic()
        if s['fft_version'] != buf.version and now - s['fft_time'] >= FFT_MIN_INTERVAL_SECONDS:
            s['fft_data'] = compute_spectrum(buf.times(), buf.values(),
                                             max_segments=FFT_MAX_SEGMENTS)
            s['fft_version'] = buf.version
            s['fft_time'] = now
        return s['fft_data']

    def tick(self, _frame_num=None):
        self.ingest()
        self.refresh()
        artists = [self.status_text]
        for s in self.series.values():
            artists.extend((s['line'], s['band'], s['fft_line']))
        return artists

    # -- mouse-driven zoom/pan, matching Saleae's own timeline controls ---------

    def on_scroll(self, event):
        st = self.state
        if event.inaxes != self.ax or event.xdata is None:
            return
        st['auto_follow'] = False
        if st['xmin'] is None:
            st['xmin'], st['xmax'] = self.ax.get_xlim()
        xmin, xmax = st['xmin'], st['xmax']
        width = xmax - xmin
        # Scroll up/away = zoom in; scroll down/toward = zoom out.
        factor = 0.8 if event.button == 'up' else 1.25
        new_width = max(width * factor, self.min_width)
        # Keep the point under the cursor fixed in place while zooming.
        rel = (event.xdata - xmin) / width if width > 0 else 0.5
        new_xmin = event.xdata - rel * new_width
        st['xmin'], st['xmax'] = new_xmin, new_xmin + new_width
        st['width'] = new_width
        self.refresh()

    def on_press(self, event):
        st = self.state
        if event.inaxes != self.ax or event.button != 1:
            return
        if event.dblclick:
            # Double-click: snap back to following the live edge.
            st['auto_follow'] = True
            st['dragging'] = False
            self.refresh()
            return
        if st['xmin'] is None:
            st['xmin'], st['xmax'] = self.ax.get_xlim()
        st['auto_follow'] = False
        st['dragging'] = True
        st['press_xdata'] = event.xdata
        st['press_xlim'] = (st['xmin'], st['xmax'])

    def on_motion(self, event):
        st = self.state
        if not st['dragging'] or event.xdata is None or event.inaxes != self.ax:
            return
        dx = st['press_xdata'] - event.xdata
        xmin0, xmax0 = st['press_xlim']
        st['xmin'], st['xmax'] = xmin0 + dx, xmax0 + dx
        self.refresh()

    def on_release(self, _event):
        self.state['dragging'] = False


def main():
    parser = argparse.ArgumentParser(description='Live viewer for the Saleae Socket Stream HLA')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9123)
    parser.add_argument('--window', type=float, default=20.0,
                        help='Initial seconds of history to keep visible on screen')
    parser.add_argument('--min-window', type=float, default=0.0001,
                        help='Smallest x-axis span (seconds) you can zoom in to')
    parser.add_argument('--max-points', type=int, default=2000000,
                        help='Samples kept in memory per channel (default 2,000,000, '
                             'about 40 s of 48 kHz audio; ~20 MB per channel)')
    parser.add_argument('--no-auto-clear', action='store_true',
                        help="Don't clear the plot when Logic 2 starts a new analysis session")
    args = parser.parse_args()

    plt, backend = select_interactive_backend()
    if backend is None:
        sys.exit(1)

    server = StreamServer(args.host, args.port)
    server.start()
    server.ready.wait(5.0)
    if server.bind_error is not None:
        sys.exit(1)

    import matplotlib.animation as animation

    viewer = LiveViewer(plt, server, window=args.window, min_window=args.min_window,
                        max_points=max(args.max_points, 1000), auto_clear=not args.no_auto_clear)
    ani = animation.FuncAnimation(viewer.fig, viewer.tick, interval=200, cache_frame_data=False)
    # Keep a hard reference so the animation isn't garbage-collected before it starts.
    viewer.fig._socket_stream_anim_ref = ani
    plt.show()
    server.stop()


if __name__ == '__main__':
    main()
