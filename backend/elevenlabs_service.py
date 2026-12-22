"""ElevenLabs text-to-speech.

Uzbek works on eleven_v4_turbo; eleven_v3, flash v2.5 and multilingual v2 reject or lack it.
"""

from __future__ import annotations

import logging

import httpx2

log = logging.getLogger(__name__)
BASE_URL = "https://api.elevenlabs.io/v1/text-to-speech"


class ElevenLabsError(RuntimeError):
    pass


class ElevenLabsService:
    def __init__(self, api_key: str, voice_id: str, model: str = "eleven_v4_turbo") -> None:
        self.voice_id = voice_id
        self.model = model
        self.enabled = bool(api_key and voice_id and voice_id.isalnum())
        self._client = httpx2.AsyncClient(timeout=30, headers={"xi-api-key": api_key})

    async def close(self) -> None:
        await self._client.aclose()

    async def speak(self, text: str) -> bytes:
        """MP3 audio for `text`."""
        chunks = bytearray()
        try:
            async with self._client.stream(
                "POST",
                f"{BASE_URL}/{self.voice_id}/stream",
                params={"output_format": "mp3_44100_128"},
                json={"text": text, "model_id": self.model, "language_code": "uz"},
            ) as response:
                if response.status_code != 200:
                    detail = (await response.aread()).decode(errors="replace")[:300]
                    log.warning("ElevenLabs %s: %s", response.status_code, detail)
                    raise ElevenLabsError(f"ElevenLabs xatosi ({response.status_code})")
                async for chunk in response.aiter_bytes():
                    chunks += chunk
        except httpx2.HTTPError as exc:
            raise ElevenLabsError("ElevenLabs bilan aloqa yo'q") from exc
        return bytes(chunks)
