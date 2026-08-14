# Saleae Socket Stream Plugin

Streams decoded measurements from a Saleae Logic 2 capture out to an
**independent process** over a plain TCP socket, so that process can
display the data graphically in real time.

Two pieces, two processes:

```
Logic 2 (capture + your protocol analyzer, e.g. I2C/SPI/UART)
        │
        ▼
  hla/HighLevelAnalyzer.py   <-- runs inside Logic 2, TCP *client*
        │  JSON lines over TCP
        ▼
  viewer/viewer_server.py    <-- separate Python process, TCP *server*, live plot
```

The HLA never blocks on I/O in a way that could stall the capture: sends are
best-effort, and (re)connection happens on a background thread, so it's safe
to start the viewer before, after, or never (frames are just dropped if
nobody is listening).

## 1. Install the HLA into Logic 2

1. Open Logic 2 → **Extensions** panel → **Load Existing Extension**.
2. Point it at the `hla/` folder (the one containing `extension.json`).
3. Add a low-level analyzer to your capture as usual (I2C, SPI, UART, etc.).
4. Add the **Socket Stream HLA** on top of it, attached to that analyzer.
5. In the HLA's settings, set:
   - **Viewer Host**: `127.0.0.1` (or the IP of the machine running the viewer)
   - **Viewer Port**: `9123` (or any port you like — must match the viewer)

## 2. Run the viewer process

This runs completely outside Logic 2, in its own Python environment:

```bash
cd viewer
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python viewer_server.py --host 127.0.0.1 --port 9123
```

A window opens showing "Waiting for HLA connection...". Once you start (or
already have) a capture running in Logic 2 with the HLA attached, the plot
updates live as frames stream in.

Useful flags:
- `--port <n>` — must match the HLA's "Viewer Port" setting.
- `--window <seconds>` — how much recent history stays visible (default 20s).

## Wire protocol

Each decoded frame is sent as one newline-delimited JSON object:

```json
{"start_time": 1.234567, "end_time": 1.234570, "type": "data", "value": 42}
```

- `start_time` / `end_time`: seconds, from Logic 2's capture clock.
- `type`: the frame type reported by the underlying analyzer.
- `value`: best-effort extracted value (numeric, string, or hex string for
  raw bytes) — pulled from whichever of `value`/`data`/`mosi`/`miso`/`error`
  the underlying analyzer populated.

Because it's just newline-delimited JSON over TCP, you can swap
`viewer_server.py` for anything else that speaks that protocol — a web
dashboard, a logging service, another language entirely, etc. Multiple
viewers aren't required to be Python; the HLA side doesn't care what's on
the other end of the socket.

## Customizing what gets extracted

If your protocol analyzer's frames use a field name other than
`value`/`data`/`mosi`/`miso`/`error`, edit `_extract_value()` in
`hla/HighLevelAnalyzer.py` to pull out whatever field(s) matter for your
measurement (e.g. a decoded temperature, voltage, or register value).
