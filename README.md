# EdgeWake ASR service

The service accepts ESP32 audio on `/stream` and broadcasts status and
transcripts to the Command Centre on `/dashboard`.

## Local run

```powershell
$env:DEEPGRAM_API_KEY="your-key"
python ws_asr_server.py --host 127.0.0.1 --port 8770 --asr deepgram --out-dir=
```

## Render deployment

Create a Render Blueprint from this repository. `render.yaml` installs the
dependencies and starts the service on Render's assigned `PORT`. When prompted,
set `DEEPGRAM_API_KEY` in Render; it is intentionally excluded from this repo.

After deployment, point the dashboard's `NEXT_PUBLIC_EDGEWAKE_WS_URL` to:

```text
wss://YOUR-RENDER-SERVICE.onrender.com/dashboard
```
