"""Exercise production WebSocket routing on an ephemeral loopback port."""

import asyncio
import json
import unittest

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from asr_backend import NullBackend
from test_client import load_pcm, one_device
from ws_asr_server import make_handler


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        handler = make_handler(NullBackend(), out_dir=None, idle_finalize_s=3)
        server = await self.enterAsyncContext(serve(handler, "127.0.0.1", 0))
        self.url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async def event(self, ws):
        return json.loads(await asyncio.wait_for(ws.recv(), timeout=3))

    async def test_reconnect_replays_only_active_devices(self):
        async with connect(self.url + "/dashboard", proxy=None) as dashboard:
            self.assertEqual(await self.event(dashboard), {"type": "devices_snapshot", "devices": []})
            devices = []
            for _ in range(2):
                stream = await self.enterAsyncContext(connect(self.url + "/stream", proxy=None))
                device_id = f"127.0.0.1:{stream.local_address[1]}"
                devices.append((stream, device_id))
                self.assertEqual(await self.event(dashboard),
                                 {"type": "device_connected", "device": device_id})

        # The two device sockets stay open while the dashboard reloads.
        async with connect(self.url + "/dashboard", proxy=None) as reloaded:
            self.assertEqual(await self.event(reloaded), {
                "type": "devices_snapshot", "devices": sorted(d for _, d in devices)
            })
            await devices[0][0].close()
            self.assertEqual(await self.event(reloaded),
                             {"type": "device_disconnected", "device": devices[0][1]})

        async with connect(self.url + "/dashboard", proxy=None) as again:
            self.assertEqual(await self.event(again),
                             {"type": "devices_snapshot", "devices": [devices[1][1]]})
            await devices[1][0].close()
            self.assertEqual(await self.event(again),
                             {"type": "device_disconnected", "device": devices[1][1]})

        async with connect(self.url + "/dashboard", proxy=None) as empty:
            self.assertEqual(await self.event(empty), {"type": "devices_snapshot", "devices": []})

    async def test_simulated_tone_reaches_dashboard(self):
        async with connect(self.url + "/dashboard", proxy=None) as dashboard:
            self.assertEqual(await self.event(dashboard), {"type": "devices_snapshot", "devices": []})
            await asyncio.wait_for(
                one_device(self.url + "/stream", load_pcm(None, 1), index=0, realtime=False),
                timeout=5,
            )
            connected = await self.event(dashboard)
            self.assertEqual(connected["type"], "device_connected")
            device = connected["device"]
            self.assertEqual(await self.event(dashboard),
                             {"type": "stream_started", "device": device, "seq": 1})
            self.assertEqual(await self.event(dashboard), {
                "type": "final", "device": device, "durationMs": 1000,
                "text": "<no ASR configured: 1.00 s captured>",
            })
            self.assertEqual(await self.event(dashboard),
                             {"type": "device_disconnected", "device": device})
