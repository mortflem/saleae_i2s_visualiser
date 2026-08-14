"""
Standalone viewer process for the Saleae Socket Stream HLA.

This is a completely separate process from Logic 2. It listens on a TCP
port, accepts the connection opened by the HLA plugin, and plots incoming
measurements live as they arrive.

Usage:
    python viewer_server.py --host 127.0.0.1 --port 9123

You can start this before or after you begin a capture in Logic 2 -- the
HLA reconnects automatically until this process is listening.
"""

import argparse
import json
import queue
import socket
import sys
import threading

import matplotlib

# Explicitly pick an interactive GUI backend. Without this, some environments
# silently fall back to a non-interactive backend (e.g. 'Agg'), in which case
# plt.show() returns immediately without ever rendering a window, and the
# animation object gets garbage-collected -- which is what produces the
# "Animation was deleted without rendering anything" warning.
_BACKEND_CANDIDATES = ['TkAgg', 'Qt5Agg', 'QtAgg']
_backend_set = False
for _backend in _BACKEND_CANDIDATES:
    try:
        matplotlib.use(_backend)
        _backend_set = True
        break
    except Exception:
        continue
if not _backend_set:
    print('[viewer] WARNING: no interactive GUI backend (Tk/Qt) available.\n'
          '         Install one, e.g.: sudo apt-get install python3-tk\n'
          '         or: pip install PyQt5', file=sys.stderr)

import matplotlib.pyplot as plt
import matplotlib.animation as animation
from matplotlib.widgets import Button, CheckButtons
import numpy as np

DEFAULT_CHANNEL = '(none)'
# Cycle of colors for however many distinct channels show up (e.g. I2S's 0/1
# for left/right). Falls back to matplotlib's default cycle if there are more
# channels than colors listed here.
CHANNEL_COLORS = ['#1f77b4', '#d62728', '#2ca02c', '#9467bd', '#ff7f0e']


class StreamServer:
    """Accepts a TCP connection from the HLA and queues up newline-delimited JSON payloads."""

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.data_queue = queue.Queue()
        self._server_sock = None
        self._stop = False

    def start(self):
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(1)
        print(f'[viewer] listening on {self.host}:{self.port}')

        while not self._stop:
            try:
                conn, addr = self._server_sock.accept()
            except OSError:
                break
            print(f'[viewer] HLA connected from {addr}')
            threading.Thread(target=self._client_loop, args=(conn,), daemon=True).start()

    def _client_loop(self, conn):
        buf = b''
        with conn:
            while not self._stop:
                try:
                    chunk = conn.recv(4096)
                except OSError:
                    break
                if not chunk:
                    print('[viewer] HLA disconnected')
                    break
                buf += chunk
                while b'\n' in buf:
                    line, buf = buf.split(b'\n', 1)
                    if not line.strip():
                        continue
                    try:
                        payload = json.loads(line.decode('utf-8'))
                    except json.JSONDecodeError:
                        continue
                    self.data_queue.put(payload)

    def stop(self):
        self._stop = True
        if self._server_sock:
            self._server_sock.close()


def numeric_value(v):
    """Best-effort conversion of a measurement value to a float, for plotting."""
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            try:
                return float(int(v, 16))
            except (ValueError, TypeError):
                return None
    return None


def compute_fft(times, values, xmin, xmax, max_points=4096, min_points=8):
    """
    Computes the magnitude spectrum (in dB) of whatever's currently visible
    for one channel. Samples arrive at irregular real-world timestamps, so
    this resamples onto a uniform time grid via linear interpolation before
    running the FFT -- a real FFT needs evenly-spaced samples.
    """
    pts = [(t, v) for t, v in zip(times, values) if xmin <= t <= xmax]
    if len(pts) < min_points:
        return None, None
    pts.sort(key=lambda p: p[0])
    ts = np.array([p[0] for p in pts], dtype=float)
    vs = np.array([p[1] for p in pts], dtype=float)
    span = ts[-1] - ts[0]
    if span <= 0:
        return None, None

    n = min(max_points, len(ts))
    if n < min_points:
        return None, None

    uniform_t = np.linspace(ts[0], ts[-1], n)
    uniform_v = np.interp(uniform_t, ts, vs)
    uniform_v = uniform_v - np.mean(uniform_v)  # drop DC offset
    windowed = uniform_v * np.hanning(n)        # reduce spectral leakage

    spectrum = np.fft.rfft(windowed)
    dt = span / (n - 1)
    freqs = np.fft.rfftfreq(n, d=dt)
    magnitude_db = 20 * np.log10(np.abs(spectrum) + 1e-9)
    return freqs, magnitude_db


def main():
    parser = argparse.ArgumentParser(description='Live viewer for the Saleae Socket Stream HLA')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9123)
    parser.add_argument('--window', type=float, default=20.0,
                         help='Initial seconds of history to keep visible on screen')
    parser.add_argument('--min-window', type=float, default=0.0001,
                         help='Smallest x-axis span (seconds) you can zoom in to')
    args = parser.parse_args()

    server = StreamServer(args.host, args.port)
    server.start()

    # Per-channel series. Most protocols only ever use one implicit channel
    # (key DEFAULT_CHANNEL), but multi-channel ones like I2S report channel
    # 0/1 (left/right) -- keeping those separate instead of merging them
    # into one line is the difference between seeing the real signal and
    # seeing what looks like noise (interleaved L/R samples).
    series = {}  # channel_key -> {'times': [...], 'values': [...], 'line': Line2D}
    min_width = max(args.min_window, 1e-9)

    # View state. While `auto_follow` is True, the visible window tracks the
    # newest data (same as before). Scrolling or dragging turns it off and
    # freezes the view where you left it, like scrubbing Saleae's own
    # timeline; double-clicking snaps back to following the live edge.
    state = {
        'xmin': None,
        'xmax': None,
        'width': args.window,
        'auto_follow': True,
        'dragging': False,
        'press_xdata': None,
        'press_xlim': None,
    }

    fig = plt.figure(figsize=(11, 8))
    # Time-domain plot (top-left, tall), FFT plot (bottom-left, short),
    # channel toggle checkboxes (right column, spans both rows).
    ax = fig.add_axes([0.07, 0.42, 0.72, 0.50])
    ax_fft = fig.add_axes([0.07, 0.10, 0.72, 0.24])
    check_ax = fig.add_axes([0.83, 0.55, 0.15, 0.35])
    check_ax.set_axis_off()

    ax.set_xlabel('Time (s)')
    ax.set_ylabel('Value')
    ax.set_title('Saleae Live Measurement Stream  '
                 '(scroll to zoom, drag to pan, double-click to follow live)')
    ax.grid(True, alpha=0.3)
    status_text = ax.text(0.01, 0.98, 'Waiting for HLA connection...', transform=ax.transAxes,
                           va='top', fontsize=9, color='gray')

    ax_fft.set_xlabel('Frequency (Hz)')
    ax_fft.set_ylabel('Magnitude (dB)')
    ax_fft.set_title('FFT of visible signal', fontsize=10)
    ax_fft.grid(True, alpha=0.3)

    stats = {'received': 0, 'skipped': 0}
    check_widget = {'widget': None}  # mutable box so nested funcs can replace it

    def rebuild_checkboxes():
        """
        Rebuilds the channel toggle checkboxes. Channels aren't known ahead
        of time (they show up as data arrives), and CheckButtons doesn't
        support adding entries to an existing widget, so this just tears
        down and recreates it each time a new channel first appears --
        cheap, since that only happens a handful of times per run.
        """
        check_ax.clear()
        check_ax.set_axis_off()
        keys = list(series.keys())
        if not keys:
            check_widget['widget'] = None
            return

        labels = [f'channel {k}' if k != DEFAULT_CHANNEL else 'value' for k in keys]
        actives = [series[k]['visible'] for k in keys]
        widget = CheckButtons(check_ax, labels, actives)
        for i, key in enumerate(keys):
            color = series[key]['line'].get_color()
            widget.labels[i].set_color(color)

        label_to_key = dict(zip(labels, keys))

        def on_check_clicked(label):
            key = label_to_key[label]
            series[key]['visible'] = not series[key]['visible']
            refresh_plot()

        widget.on_clicked(on_check_clicked)
        check_widget['widget'] = widget  # keep a reference so it isn't GC'd
        fig.canvas.draw_idle()

    def get_series(channel_key):
        """Get (or lazily create) the buffers + plotted lines for a channel."""
        s = series.get(channel_key)
        if s is None:
            color = CHANNEL_COLORS[len(series) % len(CHANNEL_COLORS)]
            label = f'channel {channel_key}' if channel_key != DEFAULT_CHANNEL else 'value'
            (line,) = ax.plot([], [], marker='o', markersize=3, linewidth=1,
                               color=color, label=label)
            (fft_line,) = ax_fft.plot([], [], linewidth=1, color=color, label=label)
            s = {
                'times': [], 'values': [],
                'line': line, 'fft_line': fft_line,
                'visible': True,
            }
            series[channel_key] = s
            rebuild_checkboxes()
        return s

    def seconds_to_label(s):
        if s < 1e-3:
            return f'{s * 1e6:.1f}us'
        if s < 1:
            return f'{s * 1e3:.1f}ms'
        if s < 10:
            return f'{s:.2f}s'
        return f'{s:.0f}s'

    def refresh_plot():
        """Recompute the visible window and redraw both the time-domain and
        FFT plots. Called on every animation tick, and immediately (bypassing
        the ~200ms tick delay) after any scroll/drag/double-click/checkbox
        toggle so the view responds instantly to input."""
        visible_series = [s for s in series.values() if s['visible']]
        all_times = [t for s in visible_series for t in s['times']]

        for s in series.values():
            if not s['visible']:
                s['line'].set_data([], [])
                s['fft_line'].set_data([], [])

        if all_times:
            total_points = sum(len(s['times']) for s in visible_series)
            status_text.set_text(f'{total_points} points plotted '
                                  f'({stats["received"]} frames received, '
                                  f'{stats["skipped"]} skipped)  |  '
                                  f'view: {seconds_to_label(state["width"])}'
                                  + (' [live]' if state['auto_follow'] else ' [paused]'))

            if state['auto_follow'] or state['xmin'] is None:
                xmax = max(all_times)
                xmin = max(min(all_times), xmax - state['width'])
                state['xmin'], state['xmax'] = xmin, xmax

            xmin, xmax = state['xmin'], state['xmax']
            all_visible_y = []
            all_mag = []
            for s in visible_series:
                visible = [(t, v) for t, v in zip(s['times'], s['values']) if xmin <= t <= xmax]
                if visible:
                    vx, vy = zip(*visible)
                    s['line'].set_data(vx, vy)
                    all_visible_y.extend(vy)
                else:
                    s['line'].set_data([], [])

                freqs, mag_db = compute_fft(s['times'], s['values'], xmin, xmax)
                if freqs is not None:
                    s['fft_line'].set_data(freqs, mag_db)
                    all_mag.extend(mag_db)
                else:
                    s['fft_line'].set_data([], [])

            if all_visible_y:
                pad = (max(all_visible_y) - min(all_visible_y)) * 0.1 or 1
                ax.set_ylim(min(all_visible_y) - pad, max(all_visible_y) + pad)
            ax.set_xlim(xmin, xmax)

            if all_mag:
                ax_fft.relim()
                ax_fft.autoscale_view()
        elif stats['received'] > 0:
            status_text.set_text(f'{stats["received"]} frames received, but none were '
                                  f'plottable as numbers (see console)')
        fig.canvas.draw_idle()

    # -- Mouse-driven zoom/pan, matching Saleae's own timeline controls --

    def on_scroll(event):
        if event.inaxes != ax or event.xdata is None:
            return
        state['auto_follow'] = False
        if state['xmin'] is None:
            state['xmin'], state['xmax'] = ax.get_xlim()

        xmin, xmax = state['xmin'], state['xmax']
        width = xmax - xmin
        # Scroll up/away = zoom in; scroll down/toward = zoom out.
        factor = 0.8 if event.button == 'up' else 1.25
        new_width = max(width * factor, min_width)

        # Keep the point under the cursor fixed in place while zooming.
        rel = (event.xdata - xmin) / width if width > 0 else 0.5
        new_xmin = event.xdata - rel * new_width
        new_xmax = new_xmin + new_width

        state['xmin'], state['xmax'] = new_xmin, new_xmax
        state['width'] = new_width
        refresh_plot()

    def on_press(event):
        if event.inaxes != ax or event.button != 1:
            return
        if event.dblclick:
            # Double-click: snap back to following the live edge.
            state['auto_follow'] = True
            refresh_plot()
            return
        if state['xmin'] is None:
            state['xmin'], state['xmax'] = ax.get_xlim()
        state['auto_follow'] = False
        state['dragging'] = True
        state['press_xdata'] = event.xdata
        state['press_xlim'] = (state['xmin'], state['xmax'])

    def on_motion(event):
        if not state['dragging'] or event.xdata is None or event.inaxes != ax:
            return
        dx = state['press_xdata'] - event.xdata
        xmin0, xmax0 = state['press_xlim']
        state['xmin'], state['xmax'] = xmin0 + dx, xmax0 + dx
        refresh_plot()

    def on_release(_event):
        state['dragging'] = False

    fig.canvas.mpl_connect('scroll_event', on_scroll)
    fig.canvas.mpl_connect('button_press_event', on_press)
    fig.canvas.mpl_connect('motion_notify_event', on_motion)
    fig.canvas.mpl_connect('button_release_event', on_release)

    # -- Clear button --
    ax_clear = fig.add_axes([0.83, 0.02, 0.12, 0.06])
    clear_button = Button(ax_clear, 'Clear')

    def on_clear(_event):
        for s in series.values():
            s['times'].clear()
            s['values'].clear()
            s['line'].set_data([], [])
            s['fft_line'].set_data([], [])
        stats['received'] = 0
        stats['skipped'] = 0
        state['xmin'] = None
        state['xmax'] = None
        state['width'] = args.window
        state['auto_follow'] = True
        ax.relim()
        ax.autoscale_view()
        ax_fft.relim()
        ax_fft.autoscale_view()
        status_text.set_text('Cleared. Waiting for more data...')
        fig.canvas.draw_idle()

    clear_button.on_clicked(on_clear)

    def update(_frame_num):
        drained = 0
        while not server.data_queue.empty() and drained < 500:
            payload = server.data_queue.get_nowait()
            drained += 1
            stats['received'] += 1

            if 'error' in payload:
                print(f'[viewer] HLA reported an error: {payload["error"]}')
                continue

            t = payload.get('start_time')
            v = numeric_value(payload.get('value'))
            if t is None or v is None:
                stats['skipped'] += 1
                if stats['skipped'] <= 5 or stats['skipped'] % 100 == 0:
                    print(f'[viewer] skipped frame (not plottable as a number): {payload}')
                continue

            channel_key = payload.get('channel', DEFAULT_CHANNEL)
            s = get_series(channel_key)
            s['times'].append(t)
            s['values'].append(v)

        refresh_plot()
        artists = [status_text]
        for s in series.values():
            artists.append(s['line'])
            artists.append(s['fft_line'])
        return artists

    ani = animation.FuncAnimation(fig, update, interval=200, cache_frame_data=False)
    # Keep a hard reference on the figure itself too, belt-and-suspenders
    # against the animation being garbage-collected before it starts.
    fig._socket_stream_anim_ref = ani
    plt.show()
    server.stop()


if __name__ == '__main__':
    main()
