from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urlparse

import httpx

from memory_core.config import VALID_TIERS, MemoryConfig

VALID_PURPOSES: tuple[str, ...] = ("extract", "compile", "recall_qa")

_LOCAL_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1"})
_CODE_FENCE_RE = re.compile(r"```(?:json)?\s*\n?(.*?)```", re.IGNORECASE | re.DOTALL)


class VaultCloudBlockedError(RuntimeError):
    """Raised when vault or non-cloud-allowed data is blocked from direct cloud LLM calls."""


def _is_local_url(url: str) -> bool:
    """Return True when the URL host is localhost, 127.0.0.1, or ::1."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").strip().lower()
    return host in _LOCAL_HOSTS


def extract_json_object(raw_text: str) -> dict[str, Any]:
    """Extract the first valid JSON object (dict) from raw text or markdown code fences."""
    if not isinstance(raw_text, str):
        raise ValueError(f"Expected string LLM response, got {type(raw_text).__name__}")
    text = raw_text.strip()
    if not text:
        raise ValueError("Empty LLM response; expected JSON object")

    # 1. Direct JSON parse
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    # 2. Markdown code fences (```json ... ``` or ``` ... ```)
    for match in _CODE_FENCE_RE.finditer(text):
        block = match.group(1).strip()
        if not block:
            continue
        try:
            parsed = json.loads(block)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    # 3. Balanced scan with JSONDecoder.raw_decode across '{' positions
    decoder = json.JSONDecoder()
    pos = 0
    while True:
        start = text.find("{", pos)
        if start == -1:
            break
        try:
            obj, _ = decoder.raw_decode(text, start)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
        pos = start + 1

    raise ValueError("No valid JSON object found in LLM response")


class LlmGatewayClient:
    """Gateway-ready OpenAI-compatible JSON chat client with hard vault cloud guard."""

    def __init__(
        self,
        config: MemoryConfig,
        http_client: httpx.Client | None = None,
        timeout: float = 60.0,
    ) -> None:
        self.config = config
        self._http_client = http_client
        self.timeout = float(timeout)

    def _guard_tier_and_purpose(self, *, tier: str, purpose: str) -> None:
        if tier not in VALID_TIERS:
            raise ValueError(
                f"Invalid sensitivity tier {tier!r}; expected one of {VALID_TIERS}"
            )
        if purpose not in VALID_PURPOSES:
            raise ValueError(
                f"Invalid LLM purpose {purpose!r}; expected one of {VALID_PURPOSES}"
            )

        if tier == "vault" and self.config.llm_gateway_mode != "redacting":
            raise VaultCloudBlockedError(
                "Blocked LLM call for 'vault' tier while llm_gateway_mode != 'redacting'"
            )
        if (
            tier not in self.config.allow_cloud_tiers
            and self.config.llm_gateway_mode != "redacting"
        ):
            raise VaultCloudBlockedError(
                f"Blocked LLM call for tier {tier!r}: not in allow_cloud_tiers "
                f"{self.config.allow_cloud_tiers} under direct mode"
            )

    @staticmethod
    def _post_with_fallback(
        client: httpx.Client,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
    ) -> httpx.Response:
        resp = client.post(url, headers=headers, json=payload)
        if (
            resp.status_code == 400
            and "response_format" in payload
            and "response_format" in resp.text.lower()
        ):
            retry_payload = {k: v for k, v in payload.items() if k != "response_format"}
            resp = client.post(url, headers=headers, json=retry_payload)
        resp.raise_for_status()
        return resp

    @staticmethod
    def _extract_message_content(data: Any) -> str:
        if not isinstance(data, dict):
            raise ValueError("LLM HTTP response JSON must be an object")
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ValueError("LLM HTTP response missing non-empty 'choices'")
        first = choices[0]
        if not isinstance(first, dict):
            raise ValueError("LLM choice entry must be an object")
        message = first.get("message")
        if not isinstance(message, dict):
            raise ValueError("LLM choice entry missing 'message' object")
        content = message.get("content", "")
        if isinstance(content, list):
            parts: list[str] = []
            for item in content:
                if isinstance(item, dict):
                    parts.append(str(item.get("text") or ""))
                else:
                    parts.append(str(item))
            return "".join(parts)
        return str(content or "")

    def chat_json(
        self,
        system_prompt: str,
        user_prompt: str,
        *,
        tier: str,
        purpose: str,
    ) -> dict[str, Any]:
        """Send a tier-tagged OpenAI-compatible chat completion request expecting a JSON object."""
        self._guard_tier_and_purpose(tier=tier, purpose=purpose)

        base_url = self.config.llm_base_url.strip()
        if not base_url:
            raise ValueError("llm_base_url must be configured before calling chat_json")

        url = f"{base_url.rstrip('/')}/chat/completions"
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "X-Memory-Sensitivity-Tier": tier,
            "X-Memory-Purpose": purpose,
        }
        api_key = self.config.llm_api_key.strip()
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        payload: dict[str, Any] = {
            "model": self.config.llm_model.strip() or "gpt-4o-mini",
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "response_format": {"type": "json_object"},
        }

        if self._http_client is not None:
            resp = self._post_with_fallback(self._http_client, url, headers, payload)
        else:
            trust_env = not _is_local_url(base_url)
            with httpx.Client(trust_env=trust_env, timeout=self.timeout) as client:
                resp = self._post_with_fallback(client, url, headers, payload)

        raw_content = self._extract_message_content(resp.json())
        return extract_json_object(raw_content)
