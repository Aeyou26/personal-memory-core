from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from memory_core.config import tier_rank
from memory_core.store import MemoryCoreStore

DEFAULT_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent.parent
    / "config"
    / "ai_workspaces.example.yaml"
)

MAX_FILE_BYTES = 2 * 1024 * 1024  # 2 MB
DEFAULT_CHUNK_CHARS = 3000

DENIED_DIR_NAMES: frozenset[str] = frozenset(
    {
        ".git",
        "node_modules",
        "cache",
        "caches",
        ".cache",
        "blobs",
        "__pycache__",
        ".venv",
        "venv",
        ".mypy_cache",
        ".pytest_cache",
        "dist",
        "build",
        "target",
        ".next",
        ".nuxt",
        "coverage",
        "secrets",
        ".secrets",
        "credentials",
        "tokens",
        "npm",
        "binaries",
        "site-packages",
        "offline_wheels",
        "connectors-marketplace",
        "connectors-marketplace-sources",
        "skills-marketplace",
        "app",
        "extensions",
    }
)

DENIED_FILENAME_PATTERNS: tuple[str, ...] = (
    ".env*",
    "*.env",
    "*.env.*",
    "*secret*",
    "*key*",
    "*token*",
    "*credential*",
    "*.pem",
    "*.p12",
    "*.pfx",
    "*.jks",
    "id_rsa*",
    "id_ed25519*",
)

DENIED_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".exe",
        ".dll",
        ".zip",
        ".rar",
        ".7z",
        ".tar",
        ".gz",
        ".bz2",
        ".xz",
        ".so",
        ".dylib",
        ".bin",
        ".dat",
        ".db",
        ".sqlite",
        ".sqlite3",
        ".pyc",
        ".pyo",
        ".whl",
        ".egg",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".ico",
        ".pdf",
        ".mp3",
        ".mp4",
        ".wav",
        ".avi",
        ".mov",
        ".class",
        ".jar",
        ".o",
        ".obj",
        ".lib",
        ".pdb",
        ".msi",
        ".bat",
        ".cmd",
    }
)

_SKIP_ROLES: frozenset[str] = frozenset(
    {"tool", "function", "system", "developer"}
)

_SKIP_RECORD_TYPES: frozenset[str] = frozenset(
    {
        "tool",
        "tool_call",
        "tool_use",
        "tool_result",
        "tool_output",
        "function",
        "function_call",
        "function_call_output",
        "function_response",
        "custom_tool_call",
        "stdout",
        "stderr",
        "exec_output",
        "progress",
        "file-history-snapshot",
        "system",
        "reasoning",
        "thinking",
    }
)

_TEXT_CONTENT_BLOCK_TYPES: frozenset[str] = frozenset(
    {"text", "input_text", "output_text", "markdown"}
)

_MAX_SINGLE_TURN_CHARS = 4000


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _is_denied_dir(dirname: str) -> bool:
    return dirname.lower() in DENIED_DIR_NAMES


def is_excluded_path(
    rel_path: Path,
    file_size: int | None = None,
    max_file_bytes: int = MAX_FILE_BYTES,
) -> bool:
    """Return True if a relative file path must be excluded by secret/noise/size policy."""
    if file_size is not None and file_size > max_file_bytes:
        return True

    for part in rel_path.parts[:-1]:
        if _is_denied_dir(part):
            return True

    name_lower = rel_path.name.lower()
    if rel_path.suffix.lower() in DENIED_EXTENSIONS:
        return True

    for pattern in DENIED_FILENAME_PATTERNS:
        if fnmatch.fnmatchcase(name_lower, pattern):
            return True

    return False


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    pat = pattern.replace("\\", "/")
    while pat.startswith("./"):
        pat = pat[2:]
    pat = pat.lstrip("/")
    out: list[str] = ["^"]
    i = 0
    n = len(pat)
    while i < n:
        c = pat[i]
        if c == "*":
            if i + 1 < n and pat[i + 1] == "*":
                if i + 2 < n and pat[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                else:
                    out.append(".*")
                    i += 2
            else:
                out.append("[^/]*")
                i += 1
        elif c == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(c))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def _matches_any_glob(rel_posix: str, compiled_globs: list[re.Pattern[str]]) -> bool:
    return any(rx.match(rel_posix) is not None for rx in compiled_globs)


def _chunk_text(text: str, max_chars: int = DEFAULT_CHUNK_CHARS) -> list[str]:
    cleaned = text.strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    lines = cleaned.splitlines()
    chunks: list[str] = []
    buf: list[str] = []
    buf_len = 0
    for line in lines:
        line_len = len(line) + (1 if buf else 0)
        if buf and buf_len + line_len > max_chars:
            chunks.append("\n".join(buf).strip())
            buf = []
            buf_len = 0
        if len(line) > max_chars:
            for i in range(0, len(line), max_chars):
                part = line[i : i + max_chars].strip()
                if part:
                    chunks.append(part)
        else:
            buf.append(line)
            buf_len += line_len
    if buf:
        tail = "\n".join(buf).strip()
        if tail:
            chunks.append(tail)
    return chunks


def _decode_bytes(raw: bytes) -> str:
    for enc in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _parse_ts_iso(val: Any) -> str | None:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        ts = float(val)
        if ts > 1e12:
            ts /= 1000.0
        if ts > 0:
            try:
                return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
            except (OverflowError, OSError, ValueError):
                return None
        return None
    s = str(val).strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return _parse_ts_iso(float(s))
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.isoformat()
    except ValueError:
        return None


def _extract_text_from_content(content: Any) -> str:
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                s = block.strip()
                if s:
                    parts.append(s)
            elif isinstance(block, dict):
                btype = str(block.get("type") or "").strip().lower()
                if btype and btype not in _TEXT_CONTENT_BLOCK_TYPES:
                    continue
                txt = block.get("text") or block.get("content")
                if isinstance(txt, str) and txt.strip():
                    parts.append(txt.strip())
        return "\n".join(parts).strip()
    if isinstance(content, dict):
        btype = str(content.get("type") or "").strip().lower()
        if btype and btype not in _TEXT_CONTENT_BLOCK_TYPES:
            return ""
        txt = content.get("text") or content.get("content")
        if isinstance(txt, str):
            return txt.strip()
    return ""


def _clip_turn(text: str) -> str:
    cleaned = text.strip()
    if len(cleaned) <= _MAX_SINGLE_TURN_CHARS:
        return cleaned
    return cleaned[:_MAX_SINGLE_TURN_CHARS].rstrip() + " ...[truncated]"


def _extract_jsonl_transcript(text: str) -> tuple[str, str | None]:
    """Extract high-signal user prompts and assistant conclusions from AI JSONL transcripts."""
    turns: list[str] = []
    latest_ts: str | None = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if not isinstance(rec, dict):
            continue

        for ts_key in ("timestamp", "ts", "created_at", "time"):
            parsed_ts = _parse_ts_iso(rec.get(ts_key))
            if parsed_ts is not None:
                latest_ts = parsed_ts
                break

        rec_type = str(rec.get("type") or "").strip().lower()
        role = str(rec.get("role") or "").strip().lower()

        if rec_type in _SKIP_RECORD_TYPES or role in _SKIP_ROLES:
            continue

        # 1. Claude history.jsonl: {"display": "...", "project": "..."}
        if isinstance(rec.get("display"), str) and rec["display"].strip():
            proj = str(rec.get("project") or "").strip()
            prefix = f"[User ({proj})] " if proj else "[User] "
            turns.append(prefix + _clip_turn(rec["display"]))
            continue

        # 2. Codex event_msg / response_item wrappers
        payload = rec.get("payload")
        if isinstance(payload, dict):
            p_type = str(payload.get("type") or "").strip().lower()
            if p_type in _SKIP_RECORD_TYPES:
                continue
            if p_type in ("user_message", "agent_message"):
                msg_text = _extract_text_from_content(
                    payload.get("message") or payload.get("content") or payload.get("text")
                )
                if msg_text:
                    label = "User" if p_type == "user_message" else "Assistant"
                    turns.append(f"[{label}] {_clip_turn(msg_text)}")
                continue
            if p_type == "message":
                p_role = str(payload.get("role") or "").strip().lower()
                if p_role in _SKIP_ROLES:
                    continue
                msg_text = _extract_text_from_content(payload.get("content"))
                if msg_text:
                    label = "User" if p_role in ("user", "human") else "Assistant"
                    turns.append(f"[{label}] {_clip_turn(msg_text)}")
                continue

        # 3. Claude projects/**/*.jsonl: {"type": "user"|"assistant", "message": {"role": ..., "content": ...}}
        msg_obj = rec.get("message")
        if isinstance(msg_obj, dict):
            m_role = str(msg_obj.get("role") or rec_type).strip().lower()
            if m_role in _SKIP_ROLES:
                continue
            if m_role in ("user", "human", "assistant", "model"):
                msg_text = _extract_text_from_content(msg_obj.get("content"))
                if msg_text:
                    label = "User" if m_role in ("user", "human") else "Assistant"
                    turns.append(f"[{label}] {_clip_turn(msg_text)}")
                continue

        # 4. Antigravity / generic role-based or message-typed JSONL
        effective_role = role or rec_type
        if effective_role in ("user", "human", "user_message"):
            msg_text = _extract_text_from_content(
                rec.get("content") or rec.get("text") or rec.get("message")
            )
            if msg_text:
                turns.append(f"[User] {_clip_turn(msg_text)}")
            continue
        if effective_role in ("assistant", "model", "assistant_message", "agent_message"):
            msg_text = _extract_text_from_content(
                rec.get("content") or rec.get("text") or rec.get("message")
            )
            if msg_text:
                turns.append(f"[Assistant] {_clip_turn(msg_text)}")
            continue

        # 5. Simple prompt/response pair
        if isinstance(rec.get("prompt"), str) and rec["prompt"].strip():
            turns.append(f"[User] {_clip_turn(rec['prompt'])}")
        if isinstance(rec.get("response"), str) and rec["response"].strip():
            turns.append(f"[Assistant] {_clip_turn(rec['response'])}")

    return "\n\n".join(turns).strip(), latest_ts


def _load_workspace_config(
    config_path: Path | None,
) -> tuple[list[dict[str, Any]], int, int]:
    cfg_file = Path(config_path) if config_path is not None else DEFAULT_CONFIG_PATH
    if not cfg_file.is_file():
        raise FileNotFoundError(f"AI workspace config not found: {cfg_file}")
    loaded = yaml.safe_load(cfg_file.read_text(encoding="utf-8"))
    if isinstance(loaded, list):
        return loaded, MAX_FILE_BYTES, DEFAULT_CHUNK_CHARS
    if isinstance(loaded, dict):
        roots = loaded.get("roots") or []
        max_bytes = min(int(loaded.get("max_file_bytes") or MAX_FILE_BYTES), MAX_FILE_BYTES)
        chunk_chars = int(loaded.get("chunk_chars") or DEFAULT_CHUNK_CHARS)
        return list(roots), max_bytes, chunk_chars
    raise ValueError(f"Invalid AI workspace YAML structure in {cfg_file}")


def scan_ai_workspaces(
    store: MemoryCoreStore,
    config_path: Path | None = None,
    roots_override: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Scan configured AI workspaces incrementally and ingest high-signal docs & transcripts."""
    if roots_override is not None:
        roots = list(roots_override)
        max_file_bytes = MAX_FILE_BYTES
        chunk_chars = DEFAULT_CHUNK_CHARS
    else:
        roots, max_file_bytes, chunk_chars = _load_workspace_config(config_path)

    total_files_scanned = 0
    total_files_skipped_unchanged = 0
    total_events_inserted = 0
    total_events_skipped = 0

    for entry in roots:
        source_id = str(entry["source_id"]).strip()
        source_type = str(entry.get("source_type") or source_id).strip()
        tier = str(entry.get("tier") or "personal").strip()
        tier_rank(tier)
        domains = [str(d).strip() for d in (entry.get("domains") or []) if str(d).strip()]
        include_globs = list(
            entry.get("include_globs") or ["**/*.md", "**/*.txt", "**/*.jsonl"]
        )
        compiled_globs = [_glob_to_regex(g) for g in include_globs]

        raw_root = os.path.expandvars(os.path.expanduser(str(entry["root"])))
        root_dir = Path(raw_root)
        if not root_dir.is_dir():
            continue

        existing_source = store.get_source(source_id)
        prev_cursor = dict((existing_source or {}).get("cursor_json") or {})
        cursor_files: dict[str, dict[str, Any]] = dict(prev_cursor.get("files") or {})

        events: list[dict[str, Any]] = []
        source_files_scanned = 0

        for dirpath, dirnames, filenames in os.walk(root_dir):
            # Prune denied directories in-place so we never even descend into them
            dirnames[:] = sorted(d for d in dirnames if not _is_denied_dir(d))
            for fname in sorted(filenames):
                fpath = Path(dirpath) / fname
                rel_path = fpath.relative_to(root_dir)
                rel_posix = rel_path.as_posix()

                # Pre-stat secret/noise exclusion check
                if is_excluded_path(rel_path, max_file_bytes=max_file_bytes):
                    continue
                if not _matches_any_glob(rel_posix, compiled_globs):
                    continue

                try:
                    st = fpath.stat()
                except OSError:
                    continue

                size = int(st.st_size)
                if is_excluded_path(rel_path, file_size=size, max_file_bytes=max_file_bytes):
                    continue

                mtime_ns = int(st.st_mtime_ns)
                prev_meta = cursor_files.get(rel_posix)
                if (
                    prev_meta is not None
                    and prev_meta.get("mtime_ns") == mtime_ns
                    and prev_meta.get("size") == size
                ):
                    total_files_skipped_unchanged += 1
                    continue

                try:
                    raw_bytes = fpath.read_bytes()
                except OSError:
                    continue

                if len(raw_bytes) > max_file_bytes:
                    continue

                file_sha256 = hashlib.sha256(raw_bytes).hexdigest()
                if prev_meta is not None and prev_meta.get("sha256") == file_sha256:
                    cursor_files[rel_posix] = {
                        "mtime_ns": mtime_ns,
                        "size": size,
                        "sha256": file_sha256,
                    }
                    total_files_skipped_unchanged += 1
                    continue

                text = _decode_bytes(raw_bytes)
                mtime_iso = datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).isoformat()

                if fpath.suffix.lower() == ".jsonl":
                    extracted_text, transcript_ts = _extract_jsonl_transcript(text)
                    occurred_at = transcript_ts or mtime_iso
                else:
                    extracted_text = text.strip()
                    occurred_at = mtime_iso

                chunks = _chunk_text(extracted_text, max_chars=chunk_chars)
                total_chunks = len(chunks)
                for idx, chunk_text in enumerate(chunks):
                    dedup_hash = _sha256_hex(
                        f"{source_id}|{rel_posix}|{idx}|{chunk_text}"
                    )
                    part_suffix = f" ({idx + 1}/{total_chunks})" if total_chunks > 1 else ""
                    events.append(
                        {
                            "source_id": source_id,
                            "source_type": source_type,
                            "external_id": f"{rel_posix}#chunk-{idx}",
                            "title": f"{source_type} · {rel_posix}{part_suffix}",
                            "content_text": chunk_text,
                            "participants": [],
                            "occurred_at": occurred_at,
                            "sensitivity_tier": tier,
                            "dedup_hash": dedup_hash,
                            "metadata_json": {
                                "source_type": source_type,
                                "rel_path": rel_posix,
                                "file_sha256": file_sha256,
                                "domains": domains,
                                "chunk_index": idx,
                                "chunk_count": total_chunks,
                            },
                        }
                    )

                cursor_files[rel_posix] = {
                    "mtime_ns": mtime_ns,
                    "size": size,
                    "sha256": file_sha256,
                }
                source_files_scanned += 1
                total_files_scanned += 1

        if events:
            res = store.insert_raw_events(events)
            total_events_inserted += int(res["inserted"])
            total_events_skipped += int(res["skipped"])

        store.upsert_source(
            {
                "source_id": source_id,
                "source_type": source_type,
                "display_name": f"AI Workspace · {source_id}",
                "default_tier": tier,
                "config_json": {
                    "root": str(root_dir),
                    "domains": domains,
                    "include_globs": include_globs,
                },
                "cursor_json": {"files": cursor_files},
                "last_synced_at": _utc_now_iso(),
            }
        )

    return {
        "files_scanned": total_files_scanned,
        "files_skipped_unchanged": total_files_skipped_unchanged,
        "events_inserted": total_events_inserted,
        "events_skipped": total_events_skipped,
    }
