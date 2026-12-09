from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TIER_ORDER: dict[str, int] = {
    "public": 0,
    "work": 1,
    "personal": 2,
    "vault": 3,
}

VALID_TIERS: tuple[str, ...] = ("public", "work", "personal", "vault")

VALID_KINDS: tuple[str, ...] = (
    "profile_rule",
    "fact",
    "decision",
    "commitment",
    "preference",
    "lesson",
    "financial_summary",
)

VALID_STATES: tuple[str, ...] = ("active", "superseded", "done", "archived")

VALID_NODE_TYPES: tuple[str, ...] = (
    "self",
    "person",
    "org",
    "project",
    "event",
    "location",
    "topic",
    "skill",
    "asset",
    "goal",
)

DEFAULT_DOMAINS: tuple[dict[str, Any], ...] = (
    {
        "code": "work",
        "name": "工作与事业",
        "description": "项目、客户、职场协作与职业发展",
        "parent_code": None,
        "sort_order": 10,
    },
    {
        "code": "finance_invest",
        "name": "财务与投资",
        "description": "收支账单、资产配置、投资研究与财务目标",
        "parent_code": None,
        "sort_order": 20,
    },
    {
        "code": "growth",
        "name": "成长与学习",
        "description": "个人原则、复盘教训、知识体系与技能提升",
        "parent_code": None,
        "sort_order": 30,
    },
    {
        "code": "relationships",
        "name": "人脉与关系",
        "description": "家人、朋友、同事与重要人际往来",
        "parent_code": None,
        "sort_order": 40,
    },
    {
        "code": "life_health",
        "name": "生活与健康",
        "description": "作息习惯、饮食运动、医疗健康与日常安排",
        "parent_code": None,
        "sort_order": 50,
    },
    {
        "code": "design_creative",
        "name": "设计与创意",
        "description": "视觉审美、产品设计、内容创作与灵感素材",
        "parent_code": None,
        "sort_order": 60,
    },
    {
        "code": "tools_ai",
        "name": "工具与 AI",
        "description": "AI 工作流、效率工具、自动化与软件工程",
        "parent_code": None,
        "sort_order": 70,
    },
)

DEFAULT_PG_DSN = "postgresql://postgres:313131@127.0.0.1:5432/personal_memory"
DEFAULT_HTTP_HOST = "127.0.0.1"
DEFAULT_HTTP_PORT = 8200
DEFAULT_LLM_GATEWAY_MODE = "direct"
DEFAULT_ALLOW_CLOUD_TIERS: tuple[str, ...] = ("public", "work", "personal")


def tier_rank(tier: str) -> int:
    """Return numeric security rank for a sensitivity tier."""
    if tier not in TIER_ORDER:
        raise ValueError(
            f"Invalid sensitivity_tier {tier!r}; expected one of {VALID_TIERS}"
        )
    return TIER_ORDER[tier]


def tiers_up_to(max_tier: str) -> list[str]:
    """Return ordered list of all tiers whose rank <= tier_rank(max_tier)."""
    limit = tier_rank(max_tier)
    return [t for t in VALID_TIERS if TIER_ORDER[t] <= limit]


def _default_data_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "data"


@dataclass(frozen=True)
class MemoryConfig:
    pg_dsn: str = DEFAULT_PG_DSN
    http_host: str = DEFAULT_HTTP_HOST
    http_port: int = DEFAULT_HTTP_PORT
    llm_base_url: str = ""
    llm_api_key: str = ""
    llm_model: str = ""
    llm_gateway_mode: str = DEFAULT_LLM_GATEWAY_MODE
    allow_cloud_tiers: tuple[str, ...] = DEFAULT_ALLOW_CLOUD_TIERS
    data_dir: Path = field(default_factory=_default_data_dir)

    @classmethod
    def from_env(cls) -> MemoryConfig:
        pg_dsn = os.environ.get("MEMORY_PG_DSN", DEFAULT_PG_DSN).strip() or DEFAULT_PG_DSN
        http_host = (
            os.environ.get("MEMORY_HTTP_HOST", DEFAULT_HTTP_HOST).strip()
            or DEFAULT_HTTP_HOST
        )
        raw_port = os.environ.get("MEMORY_HTTP_PORT", str(DEFAULT_HTTP_PORT)).strip()
        http_port = int(raw_port) if raw_port else DEFAULT_HTTP_PORT

        llm_base_url = os.environ.get("MEMORY_LLM_BASE_URL", "").strip()
        llm_api_key = os.environ.get("MEMORY_LLM_API_KEY", "").strip()
        llm_model = os.environ.get("MEMORY_LLM_MODEL", "").strip()
        llm_gateway_mode = (
            os.environ.get("MEMORY_LLM_GATEWAY_MODE", DEFAULT_LLM_GATEWAY_MODE)
            .strip()
            .lower()
            or DEFAULT_LLM_GATEWAY_MODE
        )
        if llm_gateway_mode not in ("direct", "redacting"):
            raise ValueError(
                f"Invalid MEMORY_LLM_GATEWAY_MODE {llm_gateway_mode!r}; expected 'direct' or 'redacting'"
            )

        raw_cloud_tiers = os.environ.get("MEMORY_ALLOW_CLOUD_TIERS", "").strip()
        if raw_cloud_tiers:
            parsed: list[str] = []
            for item in raw_cloud_tiers.split(","):
                t = item.strip().lower()
                if not t:
                    continue
                tier_rank(t)
                if t not in parsed:
                    parsed.append(t)
            allow_cloud_tiers = tuple(parsed)
        else:
            allow_cloud_tiers = DEFAULT_ALLOW_CLOUD_TIERS

        # Hard defense-in-depth: while in direct mode, vault is NEVER cloud-allowed
        if llm_gateway_mode == "direct":
            allow_cloud_tiers = tuple(t for t in allow_cloud_tiers if t != "vault")

        raw_data_dir = os.environ.get("MEMORY_DATA_DIR", "").strip()
        data_dir = Path(raw_data_dir) if raw_data_dir else _default_data_dir()

        return cls(
            pg_dsn=pg_dsn,
            http_host=http_host,
            http_port=http_port,
            llm_base_url=llm_base_url,
            llm_api_key=llm_api_key,
            llm_model=llm_model,
            llm_gateway_mode=llm_gateway_mode,
            allow_cloud_tiers=allow_cloud_tiers,
            data_dir=data_dir,
        )
