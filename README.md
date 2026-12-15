# Saleae Socket Stream Plugin

Streams decoded measurements from a Saleae Logic 2 capture out to an
**independent process** over a plain TCP socket, so that process can
display the data graphically in real time. Fast enough for I2S audio
(48 kHz stereo is ~96,000 frames/s).

Two pieces, two processes:

```
Logic 2 (capture + your protocol analyzer, e.g. I2S/I2C/SPI/UART)
        │
        ▼
  hla/HighLevelAnalyzer.py   <-- runs inside Logic 2, TCP *client*
        │  JSON lines over TCP (batched)
        ▼
  viewer/viewer_server.py    <-- separate Python process, TCP *server*, live plot
```

The HLA never does network I/O inside `decode()`: each frame is formatted
and appended to an in-memory buffer, and a background thread sends the
buffer in large batches and handles (re)connecting. A slow, missing or
restarted viewer can't stall the capture. You can start the viewer before
or after the capture. Frames decoded while no viewer is listening are kept
(up to 500,000) and delivered when it connects, and older ones are
dropped beyond that.

## 1. Install the HLA into Logic 2

1. Open Logic 2 → **Extensions** panel → **Load Existing Extension**.
2. Point it at the `hla/` folder (the one containing `extension.json`).
3. Add a low-level analyzer to your capture as usual (I2S, I2C, SPI, UART, etc.).
4. Add the **Socket Stream HLA** on top of it, attached to that analyzer.
5. In the HLA's settings (all optional; leave blank for the defaults):
   - **Viewer Host**: `127.0.0.1` (or the IP of the machine running the viewer)
   - **Viewer Port**: `9123` (must match the viewer)
   - **Treat values as signed N-bit**: set to your sample width (e.g. `16`
     or `24`) if the underlying analyzer reports samples as *unsigned*.
     Without this, negative audio samples show up as large positive numbers
     and the waveform looks wrapped/clipped. Leave blank if the analyzer
     already reports signed values.

If you update the HLA files, reload the extension in Logic 2 (or restart
Logic 2) so the new code is picked up. The console prints the loaded version.

## 2. Run the viewer process

This runs completely outside Logic 2, in its own Python environment:

```bash
cd viewer
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python viewer_server.py --host 127.0.0.1 --port 9123
```

A window opens showing "Waiting for HLA connection...". Once a capture with
the HLA attached is running (or reprocessed) in Logic 2, the plot updates
live as frames stream in.

The viewer needs a GUI toolkit. It tries macOS native, Tk, Qt, GTK and wx in
turn and exits with a clear message if none can open a window. On Debian/Ubuntu
the usual fix is `sudo apt-get install python3-tk` (or `pip install PyQt5`).
To force one, set `MPLBACKEND`, e.g. `MPLBACKEND=QtAgg python viewer_server.py`.

Controls:
- **Scroll** over the waveform to zoom (around the cursor), **drag** to pan.
  Either one pauses following the live edge; **double-click** resumes it.
- Zoomed out, each channel is drawn as a filled min/max band (like an audio
  editor). Zoomed in, you get the actual samples with point markers.
- The checkboxes on the right show/hide channels (e.g. I2S left/right).
- The FFT panel shows the spectrum of **all** captured data for each visible
  channel. It does not change when you zoom or pan, and is recomputed only
  when new samples arrive (at most every 0.5 s).
- **Clear** empties the plot, including anything still queued.

Useful flags:
- `--port <n>`: must match the HLA's "Viewer Port" setting.
- `--window <seconds>`: initial visible history (default 20 s).
- `--max-points <n>`: samples kept per channel (default 2,000,000 ≈ 40 s of
  48 kHz audio, ~20 MB per channel). Older samples are discarded beyond this.
- `--no-auto-clear`: by default the plot is cleared when Logic 2 starts a new
  analysis (reprocess, settings change), because each run's timestamps start
  again from 0. Use this flag to keep old data instead.

## Wire protocol

Newline-delimited JSON. On every (re)connect the HLA first sends a session
marker. Its `session` id is unique per analyzer run, and the viewer clears
the plot when it changes:

```json
{"type":"__session__","session":"3f2a…","hla_version":"0.2.0"}
```

Then each decoded frame is one line:

```json
{"start_time":1.234567,"end_time":1.234570,"type":"data","value":42,"channel":0}
```

- `start_time` / `end_time`: seconds since the first frame of this analyzer
  run (Logic 2's absolute time is made relative).
- `type`: the frame type reported by the underlying analyzer.
- `value`: best-effort extracted value, pulled from whichever of
  `value`/`data`/`mosi`/`miso`/`error` the underlying analyzer populated.
  Raw bytes are sent as an integer (big-endian), not a hex string.
- `channel` (optional): passed through when the underlying analyzer provides
  one (e.g. I2S left/right). The viewer plots each channel separately.
- If a frame fails to convert, `{"error": "..."}` is sent instead and the
  viewer prints it.

The viewer accepts numbers, decimal strings, and hex strings **with** a `0x`
prefix. Bare hex like `"10"` is read as decimal, so other senders should
prefix hex values with `0x`. Within a channel, timestamps must not go
backwards; out-of-order samples are dropped.

Because it's just newline-delimited JSON over TCP, you can swap
`viewer_server.py` for anything else that speaks that protocol: a web
dashboard, a logging service, another language entirely, etc.

## Customizing what gets extracted

If your protocol analyzer's frames use a field name other than
`value`/`data`/`mosi`/`miso`/`error`, edit `_extract_value()` in
`hla/HighLevelAnalyzer.py` to pull out whatever field(s) matter for your
measurement (e.g. a decoded temperature, voltage, or register value).
