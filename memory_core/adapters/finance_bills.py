from __future__ import annotations

import copy
import csv
import hashlib
import io
import re
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import openpyxl
import yaml

from memory_core.store import MemoryCoreStore

_CST = timezone(timedelta(hours=8))
_DEFAULT_RULES_PATH = (
    Path(__file__).resolve().parent.parent.parent / "config" / "finance_rules.yaml"
)

PAYMENT_RAIL_KEYWORDS: tuple[str, ...] = (
    "支付宝",
    "财付通",
    "微信支付",
    "网联",
    "银联代扣",
    "财付通支付",
    "微信零钱",
)

VALID_TX_NATURES: tuple[str, ...] = (
    "expense",
    "income",
    "internal_transfer",
    "credit_repayment",
    "refund",
    "investment",
)

_CURRENCY_PREFIX_MAP: dict[str, str] = {
    "US$": "USD",
    "USD": "USD",
    "$": "USD",
    "HK$": "HKD",
    "HKD": "HKD",
    "EUR": "EUR",
    "€": "EUR",
    "GBP": "GBP",
    "£": "GBP",
    "JPY": "JPY",
    "CNY": "CNY",
    "RMB": "CNY",
    "¥": "CNY",
    "￥": "CNY",
}

_CURRENCY_NAME_MAP: dict[str, str] = {
    "人民币": "CNY",
    "CNY": "CNY",
    "RMB": "CNY",
    "¥": "CNY",
    "￥": "CNY",
    "美元": "USD",
    "美金": "USD",
    "USD": "USD",
    "US$": "USD",
    "$": "USD",
    "港币": "HKD",
    "港元": "HKD",
    "HKD": "HKD",
    "HK$": "HKD",
    "欧元": "EUR",
    "EUR": "EUR",
    "€": "EUR",
    "英镑": "GBP",
    "GBP": "GBP",
    "£": "GBP",
    "日元": "JPY",
    "JPY": "JPY",
    "新加坡元": "SGD",
    "SGD": "SGD",
    "澳元": "AUD",
    "AUD": "AUD",
    "加元": "CAD",
    "CAD": "CAD",
}

_AMOUNT_RE = re.compile(
    r"^(?P<sign1>[+-])?"
    r"\s*"
    r"(?P<ccy1>US\$|HK\$|CNY|RMB|USD|HKD|EUR|GBP|JPY|[¥￥$€£])?"
    r"\s*"
    r"(?P<sign2>[+-])?"
    r"\s*"
    r"(?P<num>(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)"
    r"\s*"
    r"(?P<ccy2>元|CNY|RMB|USD|HKD|EUR|GBP|JPY|[¥￥$€£])?$",
    re.IGNORECASE,
)

_YYYY_MM_RE = re.compile(r"^\d{4}-\d{2}$")

_DEFAULT_RULES: dict[str, Any] = {
    "payment_rail_keywords": list(PAYMENT_RAIL_KEYWORDS),
    "exclude_natures": ["internal_transfer", "credit_repayment"],
    "nature_rules": {
        "refund": {
            "keywords": [
                "退款",
                "退货",
                "原路退回",
                "已退款",
                "售后退款",
                "冲正",
                "refund",
            ]
        },
        "credit_repayment": {
            "keywords": [
                "信用卡还款",
                "还信用卡",
                "信用卡自动还款",
                "信用卡自动扣款",
                "花呗还款",
                "白条还款",
                "信用还款",
                "招商银行信用卡",
                "招行信用卡",
                "建行信用卡",
                "工行信用卡",
                "中行信用卡",
                "交行信用卡",
                "中信信用卡",
                "浦发信用卡",
                "广发信用卡",
                "兴业信用卡",
                "民生信用卡",
                "光大信用卡",
                "平安信用卡",
            ]
        },
        "internal_transfer": {
            "keywords": [
                "零钱提现",
                "提现到银行卡",
                "零钱充值",
                "余额提现",
                "余额宝转入",
                "余额宝转出",
                "转入余额宝",
                "转出到余额",
                "转入零钱通",
                "零钱通转出",
                "朝朝宝",
                "余利宝",
                "内部转账",
                "本人账户转账",
                "自有账户互转",
                "本人卡互转",
                "银行卡互转",
            ]
        },
        "investment": {
            "keywords": [
                "天天基金",
                "基金申购",
                "基金定投",
                "定投",
                "股票",
                "证券",
                "券商",
                "银证转账",
                "etf",
                "国债",
                "黄金积存",
                "理财产品",
                "富途",
                "盈透",
                "ibkr",
                "东方财富",
                "华泰证券",
                "招商证券",
                "中信证券",
                "申购",
                "赎回",
            ]
        },
    },
    "category_rules": [
        {
            "category_l1": "餐饮美食",
            "category_l2": "外卖餐饮",
            "keywords": [
                "美团外卖",
                "饿了么",
                "麦当劳",
                "肯德基",
                "海底捞",
                "必胜客",
                "餐饮",
                "饭店",
                "食堂",
                "火锅",
                "烧烤",
                "面馆",
                "快餐",
            ],
        },
        {
            "category_l1": "餐饮美食",
            "category_l2": "咖啡茶饮",
            "keywords": [
                "瑞幸",
                "星巴克",
                "霸王茶姬",
                "喜茶",
                "奈雪",
                "蜜雪冰城",
                "库迪",
                "manner",
                "咖啡",
                "奶茶",
                "茶饮",
            ],
        },
        {
            "category_l1": "餐饮美食",
            "category_l2": "生鲜超市",
            "keywords": [
                "盒马",
                "叮咚买菜",
                "山姆",
                "朴朴",
                "美团买菜",
                "小象超市",
                "永辉",
                "沃尔玛",
                "便利蜂",
                "全家",
                "罗森",
                "7-eleven",
                "超市",
                "便利店",
            ],
        },
        {
            "category_l1": "交通出行",
            "category_l2": "网约车与公交",
            "keywords": [
                "滴滴",
                "高德打车",
                "曹操出行",
                "t3出行",
                "地铁",
                "公交",
                "交通卡",
                "乘车码",
                "哈啰",
                "美团单车",
                "青桔",
            ],
        },
        {
            "category_l1": "交通出行",
            "category_l2": "差旅与开车",
            "keywords": [
                "12306",
                "铁路",
                "携程",
                "去哪儿",
                "飞猪",
                "国航",
                "东航",
                "南航",
                "航空",
                "机票",
                "中石化",
                "中石油",
                "加油",
                "停车",
                "etc",
                "充电桩",
                "特来电",
            ],
        },
        {
            "category_l1": "效率与AI订阅",
            "category_l2": "AI与软件服务",
            "keywords": [
                "openai",
                "chatgpt",
                "claude",
                "anthropic",
                "cursor",
                "github",
                "cloudflare",
                "aws",
                "阿里云",
                "腾讯云",
                "火山引擎",
                "百度网盘",
                "icloud",
                "microsoft",
                "微软",
                "notion",
                "figma",
                "jetbrains",
                "vercel",
                "google",
                "digitalocean",
            ],
        },
        {
            "category_l1": "居住物业",
            "category_l2": "房租水电通讯",
            "keywords": [
                "房租",
                "房贷",
                "按揭",
                "链家",
                "自如",
                "贝壳",
                "物业",
                "电费",
                "水费",
                "燃气",
                "国家电网",
                "南方电网",
                "宽带",
                "中国电信",
                "中国移动",
                "中国联通",
            ],
        },
        {
            "category_l1": "购物消费",
            "category_l2": "数码电子",
            "keywords": ["apple", "苹果", "华为", "小米", "数码", "电子"],
        },
        {
            "category_l1": "购物消费",
            "category_l2": "电商日用",
            "keywords": [
                "淘宝",
                "天猫",
                "京东",
                "拼多多",
                "抖音电商",
                "小红书",
                "优衣库",
                "宜家",
                "无印良品",
                "迪卡侬",
                "网易严选",
                "唯品会",
            ],
        },
        {
            "category_l1": "医疗健康",
            "category_l2": "医疗体检运动",
            "keywords": [
                "医院",
                "诊所",
                "药房",
                "药店",
                "叮当快药",
                "体检",
                "爱康",
                "美年",
                "医保",
                "保险",
                "挂号",
                "牙科",
                "健身",
                "keep",
            ],
        },
        {
            "category_l1": "文化娱乐",
            "category_l2": "影音游戏旅游",
            "keywords": [
                "腾讯视频",
                "爱奇艺",
                "优酷",
                "哔哩哔哩",
                "b站",
                "网易云音乐",
                "qq音乐",
                "spotify",
                "netflix",
                "steam",
                "playstation",
                "nintendo",
                "电影",
                "猫眼",
                "淘票票",
                "酒店",
                "民宿",
                "门票",
            ],
        },
        {
            "category_l1": "教育成长",
            "category_l2": "书籍课程",
            "keywords": [
                "得到",
                "极客时间",
                "微信读书",
                "书店",
                "当当",
                "课程",
                "培训",
                "考试",
                "coursera",
                "udemy",
            ],
        },
        {
            "category_l1": "人情往来",
            "category_l2": "红包礼金",
            "keywords": ["微信红包", "红包", "礼金", "份子钱", "亲属卡"],
        },
        {
            "category_l1": "职业与收入",
            "category_l2": "工资奖金",
            "directions": ["in"],
            "keywords": [
                "代发工资",
                "工资",
                "薪资",
                "薪酬",
                "奖金",
                "年终奖",
                "报销",
                "稿费",
                "咨询费",
                "劳务",
                "分红",
                "股息",
                "利息",
            ],
        },
    ],
    "raw_category_mapping": {
        "餐饮美食": {"category_l1": "餐饮美食", "category_l2": "日常餐饮"},
        "交通出行": {"category_l1": "交通出行", "category_l2": "日常出行"},
        "日用百货": {"category_l1": "购物消费", "category_l2": "日用百货"},
        "服饰装扮": {"category_l1": "购物消费", "category_l2": "服饰装扮"},
        "数码电器": {"category_l1": "购物消费", "category_l2": "数码电子"},
        "住房物业": {"category_l1": "居住物业", "category_l2": "住房物业"},
        "医疗健康": {"category_l1": "医疗健康", "category_l2": "医疗保健"},
        "文教娱乐": {"category_l1": "文化娱乐", "category_l2": "休闲娱乐"},
        "充值缴费": {"category_l1": "居住物业", "category_l2": "通讯缴费"},
        "转账红包": {"category_l1": "人情往来", "category_l2": "转账红包"},
        "投资理财": {"category_l1": "投资理财", "category_l2": "理财产品"},
        "信用借还": {"category_l1": "信用还款", "category_l2": "信用借还"},
    },
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _clean_cell(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(val, date):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, time):
        return val.strftime("%H:%M:%S")
    s = str(val).replace("\ufeff", "").replace("\u00a0", " ").replace("\u3000", " ").strip()
    if s.startswith("'") and len(s) > 1:
        s = s[1:].strip()
    return s


def _parse_amount_parts(raw: str | int | float | Decimal) -> tuple[Decimal, str | None, bool]:
    """Return (positive_decimal, detected_currency_or_none, is_negative)."""
    if isinstance(raw, bool) or raw is None:
        raise ValueError(f"Invalid amount value: {raw!r}")

    if isinstance(raw, (int, float, Decimal)):
        try:
            dec = raw if isinstance(raw, Decimal) else Decimal(str(raw))
        except InvalidOperation as exc:
            raise ValueError(f"Invalid numeric amount: {raw!r}") from exc
        if not dec.is_finite():
            raise ValueError(f"Non-finite amount: {raw!r}")
        return abs(dec), None, dec < 0

    if not isinstance(raw, str):
        raise ValueError(f"Unsupported amount type {type(raw).__name__}")

    cleaned = _clean_cell(raw)
    if not cleaned:
        raise ValueError("Amount string is empty")

    m = _AMOUNT_RE.match(cleaned)
    if not m:
        raise ValueError(f"Cannot parse amount from {raw!r}")

    sign1 = m.group("sign1")
    sign2 = m.group("sign2")
    if sign1 and sign2:
        raise ValueError(f"Ambiguous double sign in amount {raw!r}")

    is_negative = (sign1 == "-") or (sign2 == "-")
    num_str = m.group("num").replace(",", "")
    try:
        dec = Decimal(num_str)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal in amount {raw!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"Non-finite amount: {raw!r}")

    ccy_token = (m.group("ccy1") or m.group("ccy2") or "").upper()
    detected_ccy: str | None = None
    if ccy_token and ccy_token != "元":
        detected_ccy = _CURRENCY_PREFIX_MAP.get(ccy_token)
    elif ccy_token == "元":
        detected_ccy = "CNY"

    return abs(dec), detected_ccy, is_negative


def parse_amount_cents(raw: str | int | float) -> int:
    """Parse raw monetary amount to exact positive integer fen (1/100 unit) using Decimal."""
    magnitude, _, _ = _parse_amount_parts(raw)
    cents = (magnitude * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(cents)


def load_finance_rules(path: Path | None = None) -> dict[str, Any]:
    """Load local finance classification rules from YAML with built-in fallback."""
    rules = copy.deepcopy(_DEFAULT_RULES)
    target = Path(path) if path is not None else _DEFAULT_RULES_PATH
    if not target.exists() or not target.is_file():
        return rules
    with target.open("r", encoding="utf-8") as fh:
        loaded = yaml.safe_load(fh)
    if isinstance(loaded, dict):
        for key, value in loaded.items():
            if value is not None:
                rules[key] = value
    return rules


def _contains_any(haystack_lower: str, keywords: list[str] | tuple[str, ...]) -> bool:
    for kw in keywords:
        token = str(kw).strip().lower()
        if token and token in haystack_lower:
            return True
    return False


def classify_transaction(
    counterparty: str,
    memo: str,
    direction: str,
    raw_category: str = "",
    rules: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Deterministically classify a transaction using local rules (zero LLM calls)."""
    active_rules = rules if rules is not None else load_finance_rules()
    dir_norm = (direction or "out").strip().lower()
    if dir_norm not in ("out", "in", "neutral"):
        dir_norm = "out"

    combined = f"{counterparty or ''} {memo or ''} {raw_category or ''}".strip()
    combined_lower = combined.lower()

    nature_rules = active_rules.get("nature_rules") or {}
    exclude_natures = set(
        active_rules.get("exclude_natures") or ("internal_transfer", "credit_repayment")
    )

    refund_kws = (nature_rules.get("refund") or {}).get("keywords") or []
    repay_kws = (nature_rules.get("credit_repayment") or {}).get("keywords") or []
    transfer_kws = (nature_rules.get("internal_transfer") or {}).get("keywords") or []
    invest_kws = (nature_rules.get("investment") or {}).get("keywords") or []

    if _contains_any(combined_lower, refund_kws):
        tx_nature = "refund"
    elif _contains_any(combined_lower, repay_kws):
        tx_nature = "credit_repayment"
    elif _contains_any(combined_lower, transfer_kws):
        tx_nature = "internal_transfer"
    elif _contains_any(combined_lower, invest_kws):
        tx_nature = "investment"
    elif dir_norm == "neutral":
        tx_nature = "internal_transfer"
    elif dir_norm == "in":
        tx_nature = "income"
    else:
        tx_nature = "expense"

    exclude_from_totals = tx_nature in exclude_natures

    category_l1 = ""
    category_l2 = ""

    if tx_nature == "credit_repayment":
        category_l1 = "信用还款"
        category_l2 = "信用卡/信用还款"
    elif tx_nature == "internal_transfer":
        category_l1 = "内部转账"
        category_l2 = "账户互转/提现"
    elif tx_nature == "investment":
        category_l1 = "投资理财"
        category_l2 = "基金股票理财"
    else:
        for rule in active_rules.get("category_rules") or []:
            allowed_dirs = rule.get("directions")
            if allowed_dirs and dir_norm not in allowed_dirs:
                continue
            kws = rule.get("keywords") or []
            if _contains_any(combined_lower, kws):
                category_l1 = str(rule.get("category_l1") or "")
                category_l2 = str(rule.get("category_l2") or "")
                break

        if not category_l1 and raw_category:
            raw_map = active_rules.get("raw_category_mapping") or {}
            mapped = raw_map.get(raw_category.strip())
            if isinstance(mapped, dict):
                category_l1 = str(mapped.get("category_l1") or "")
                category_l2 = str(mapped.get("category_l2") or "")

        if not category_l1:
            if tx_nature == "refund":
                category_l1 = "退款"
            elif tx_nature == "income":
                category_l1 = "其他收入"
            else:
                category_l1 = "未分类"

    return {
        "tx_nature": tx_nature,
        "category_l1": category_l1,
        "category_l2": category_l2,
        "exclude_from_totals": exclude_from_totals,
    }


def _decode_csv_bytes(raw_bytes: bytes) -> str:
    last_err: Exception | None = None
    for enc in ("utf-8-sig", "gb18030", "gbk"):
        try:
            return raw_bytes.decode(enc)
        except UnicodeDecodeError as exc:
            last_err = exc
    raise ValueError(f"Unable to decode CSV bytes with utf-8-sig/gb18030/gbk: {last_err}")


def _read_table_rows(path: Path) -> list[list[Any]]:
    suffix = path.suffix.lower()
    if suffix in (".xlsx", ".xlsm"):
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            ws = wb.active
            if ws is None:
                return []
            return [list(row) for row in ws.iter_rows(values_only=True)]
        finally:
            wb.close()
    if suffix in (".csv", ".txt", ".tsv"):
        text = _decode_csv_bytes(path.read_bytes())
        delimiter = "\t" if suffix == ".tsv" else ","
        reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)
        return [list(row) for row in reader]
    raise ValueError(f"Unsupported bill file format: {path.suffix!r}")


_TIME_COL_CANDIDATES = (
    "交易时间",
    "付款时间",
    "交易创建时间",
    "交易日期",
    "记账日期",
    "发生日期",
    "日期",
    "时间",
    "date",
    "datetime",
    "time",
)

_AMOUNT_COL_CANDIDATES = (
    "金额(元)",
    "金额（元）",
    "交易金额(元)",
    "交易金额（元）",
    "交易金额",
    "金额",
    "发生额",
    "支出",
    "收入",
    "支出金额",
    "收入金额",
    "借方发生额",
    "贷方发生额",
    "借方金额",
    "贷方金额",
    "amount",
)


def _normalize_header_name(name: str) -> str:
    return _clean_cell(name).replace("（", "(").replace("）", ")").lower()


def _detect_header_and_provider(
    rows: list[list[Any]],
    requested_provider: str = "auto",
) -> tuple[int, list[str], str]:
    preamble_parts: list[str] = []
    scan_limit = min(len(rows), 60)

    for idx in range(scan_limit):
        cleaned_row = [_clean_cell(c) for c in rows[idx]]
        non_empty = [c for c in cleaned_row if c]
        if len(non_empty) < 3:
            preamble_parts.extend(non_empty)
            continue

        norm_cols = [_normalize_header_name(c) for c in cleaned_row]
        norm_set = {c for c in norm_cols if c}

        has_time = any(c in norm_set for c in _TIME_COL_CANDIDATES)
        has_amount = any(c in norm_set for c in _AMOUNT_COL_CANDIDATES)
        if not (has_time and has_amount):
            preamble_parts.extend(non_empty)
            continue

        preamble_text = " ".join(preamble_parts).lower()

        if requested_provider != "auto":
            detected = requested_provider.strip().lower()
            if detected not in ("alipay", "wechat_pay", "bank"):
                raise ValueError(
                    f"Unsupported provider {requested_provider!r}; expected 'auto', 'alipay', 'wechat_pay', or 'bank'"
                )
            return idx, cleaned_row, detected

        # Auto-detect provider from header + preamble signatures
        alipay_header_hits = (
            "交易订单号" in norm_set
            or "商家订单号" in norm_set
            or "交易号" in norm_set
            or "商品说明" in norm_set
            or "商品名称" in norm_set
            or "收/付款方式" in norm_set
            or "交易创建时间" in norm_set
        )
        wechat_header_hits = (
            ("交易单号" in norm_set or "商户单号" in norm_set or "当前状态" in norm_set)
            and ("商品" in norm_set or "交易类型" in norm_set or "支付方式" in norm_set)
        )
        bank_header_hits = (
            "对方户名" in norm_set
            or "交易摘要" in norm_set
            or "摘要" in norm_set
            or "余额" in norm_set
            or "账户余额" in norm_set
            or "记账日期" in norm_set
            or "借方发生额" in norm_set
            or "贷方发生额" in norm_set
            or "支出" in norm_set
            or "支出金额" in norm_set
            or "交易流水号" in norm_set
        )

        if "支付宝" in preamble_text or "alipay" in preamble_text or alipay_header_hits:
            detected = "alipay"
        elif "微信支付" in preamble_text or "wechat" in preamble_text or wechat_header_hits:
            detected = "wechat_pay"
        elif "银行" in preamble_text or "bank" in preamble_text or bank_header_hits:
            detected = "bank"
        else:
            detected = "bank"

        return idx, cleaned_row, detected

    raise ValueError("Could not locate a valid bill header row in file")


def _find_col(col_index: dict[str, int], candidates: tuple[str, ...]) -> int | None:
    for cand in candidates:
        key = _normalize_header_name(cand)
        if key in col_index:
            return col_index[key]
    return None


def _get_cell(row: list[Any], idx: int | None) -> Any:
    if idx is None or idx >= len(row):
        return None
    return row[idx]


def _normalize_currency(raw_ccy: str, detected_from_amount: str | None) -> str:
    cleaned = _clean_cell(raw_ccy)
    if cleaned and cleaned != "/":
        upper = cleaned.upper()
        if cleaned in _CURRENCY_NAME_MAP:
            return _CURRENCY_NAME_MAP[cleaned]
        if upper in _CURRENCY_NAME_MAP:
            return _CURRENCY_NAME_MAP[upper]
        if re.fullmatch(r"[A-Z]{3}", upper):
            return upper
    if detected_from_amount:
        return detected_from_amount
    return "CNY"


def _parse_time_of_day(raw_time: Any) -> time | None:
    if raw_time is None:
        return None
    if isinstance(raw_time, datetime):
        return raw_time.time().replace(microsecond=0)
    if isinstance(raw_time, time):
        return raw_time.replace(microsecond=0)

    s = _clean_cell(raw_time)
    if not s:
        return None
    try:
        return time.fromisoformat(s).replace(microsecond=0)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("/", "-"))
        return dt.time().replace(microsecond=0)
    except ValueError:
        pass
    for fmt in ("%H:%M:%S", "%H:%M", "%H%M%S", "%H%M"):
        try:
            return datetime.strptime(s, fmt).time()
        except ValueError:
            continue
    return None


def _parse_timestamp(raw_date: Any, raw_time: Any = None) -> str | None:
    if isinstance(raw_date, datetime):
        tz = raw_date.tzinfo if raw_date.tzinfo is not None else _CST
        tod = _parse_time_of_day(raw_time) if raw_time is not None else None
        if tod is not None and (
            (raw_date.hour == 0 and raw_date.minute == 0 and raw_date.second == 0)
            or (tod.hour != 0 or tod.minute != 0 or tod.second != 0)
        ):
            dt = datetime.combine(raw_date.date(), tod, tzinfo=tz)
        else:
            dt = raw_date if raw_date.tzinfo is not None else raw_date.replace(tzinfo=_CST)
        return dt.isoformat(timespec="seconds")
    if isinstance(raw_date, date):
        tod = _parse_time_of_day(raw_time) if raw_time is not None else None
        if tod is not None:
            dt = datetime.combine(raw_date, tod, tzinfo=_CST)
        else:
            dt = datetime(raw_date.year, raw_date.month, raw_date.day, tzinfo=_CST)
        return dt.isoformat(timespec="seconds")

    s_date = _clean_cell(raw_date)
    s_time = _clean_cell(raw_time) if raw_time is not None else ""
    if not s_date:
        return None
    if s_date.startswith(("-", "=", "共", "总计", "合计", "注", "特别提示", "收入", "支出")):
        return None

    combined: str
    if s_time:
        if s_date in s_time or re.match(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}", s_time):
            combined = s_time
        elif s_time in s_date:
            combined = s_date
        else:
            combined = f"{s_date} {s_time}"
    else:
        combined = s_date

    # Try ISO 8601 directly first
    try:
        iso_candidate = combined.replace("/", "-")
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_CST)
        return dt.isoformat(timespec="seconds")
    except ValueError:
        pass

    formats = (
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M",
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%Y%m%d %H:%M:%S",
        "%Y%m%d %H%M%S",
        "%Y%m%d",
    )
    for fmt in formats:
        try:
            dt = datetime.strptime(combined, fmt).replace(tzinfo=_CST)
            return dt.isoformat(timespec="seconds")
        except ValueError:
            continue
    return None


def _normalize_direction(raw_dir: str) -> str | None:
    s = _clean_cell(raw_dir).lower()
    if not s:
        return None
    if s in ("支出", "借", "出", "out", "debit", "expense", "-"):
        return "out"
    if s in ("收入", "贷", "入", "in", "credit", "income", "+"):
        return "in"
    if s in ("不计收支", "/", "其他", "中性", "中性交易", "neutral", "无"):
        return "neutral"
    if "支出" in s or "扣款" in s or "消费" in s:
        return "out"
    if "收入" in s or "入账" in s:
        return "in"
    if "不计" in s or "中性" in s:
        return "neutral"
    return None


def _compute_bill_dedup_hash(
    *,
    provider: str,
    account_label: str,
    tx_time: str,
    direction: str,
    amount_cents: int,
    currency: str,
    counterparty: str,
    external_tx_no: str,
) -> str:
    raw_key = "|".join(
        [
            provider,
            account_label,
            tx_time,
            direction,
            str(amount_cents),
            currency,
            counterparty,
            external_tx_no,
        ]
    )
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def parse_bill_file(
    path: Path,
    provider: str = "auto",
    account_label: str = "",
) -> tuple[str, list[dict[str, Any]]]:
    """Parse Alipay, WeChat Pay, or Bank CSV/XLSX bill files into normalized transaction dicts."""
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"Bill file not found: {file_path}")

    rows = _read_table_rows(file_path)
    header_idx, header_cells, detected_provider = _detect_header_and_provider(
        rows, requested_provider=provider
    )

    col_index: dict[str, int] = {}
    for idx, col_name in enumerate(header_cells):
        norm = _normalize_header_name(col_name)
        if norm and norm not in col_index:
            col_index[norm] = idx

    date_only_idx = _find_col(
        col_index,
        ("交易日期", "记账日期", "发生日期", "日期", "date"),
    )
    time_only_idx = _find_col(
        col_index,
        ("交易时间", "付款时间", "交易创建时间", "时间", "datetime", "time"),
    )
    if date_only_idx is not None and time_only_idx is not None and date_only_idx != time_only_idx:
        time_idx: int | None = date_only_idx
        sep_time_idx: int | None = time_only_idx
    else:
        time_idx = time_only_idx if time_only_idx is not None else date_only_idx
        sep_time_idx = None

    fallback_time_idx = _find_col(col_index, ("交易创建时间", "最近修改时间", "记账日期", "交易日期"))
    if fallback_time_idx == time_idx:
        fallback_time_idx = None

    amount_idx = _find_col(
        col_index,
        ("金额(元)", "金额（元）", "交易金额(元)", "交易金额（元）", "交易金额", "金额", "发生额", "amount"),
    )
    debit_idx = _find_col(col_index, ("支出", "支出金额", "借方发生额", "借方金额"))
    credit_idx = _find_col(col_index, ("收入", "收入金额", "贷方发生额", "贷方金额"))
    dir_idx = _find_col(col_index, ("收/支", "收支", "收支类型", "借贷标志", "direction"))
    ccy_idx = _find_col(col_index, ("币种", "货币", "currency"))
    counterparty_idx = _find_col(
        col_index,
        ("交易对方", "对方户名", "对方名称", "商户名称", "商户", "counterparty", "merchant"),
    )
    item_idx = _find_col(col_index, ("商品说明", "商品名称", "商品", "交易摘要", "摘要", "description"))
    remark_idx = _find_col(col_index, ("备注", "附言", "memo", "remark"))
    raw_cat_idx = _find_col(col_index, ("交易分类", "交易类型", "类型", "category"))
    pay_method_idx = _find_col(col_index, ("收/付款方式", "支付方式", "付款方式", "payment_method"))
    status_idx = _find_col(col_index, ("交易状态", "当前状态", "状态", "status"))
    ext_id_idx = _find_col(
        col_index,
        ("交易订单号", "交易单号", "交易号", "交易流水号", "流水号", "商家订单号", "商户单号", "external_tx_id"),
    )

    parsed_rows: list[dict[str, Any]] = []
    for raw_row in rows[header_idx + 1 :]:
        if not raw_row or not any(_clean_cell(c) for c in raw_row):
            continue

        occurred_at = _parse_timestamp(
            _get_cell(raw_row, time_idx),
            _get_cell(raw_row, sep_time_idx) if sep_time_idx is not None else None,
        )
        if occurred_at is None and fallback_time_idx is not None:
            occurred_at = _parse_timestamp(_get_cell(raw_row, fallback_time_idx))
        if occurred_at is None:
            continue

        # Parse amount & direction
        direction: str | None = _normalize_direction(_clean_cell(_get_cell(raw_row, dir_idx)))
        detected_ccy: str | None = None
        amount_cents: int | None = None

        if amount_idx is not None and _clean_cell(_get_cell(raw_row, amount_idx)):
            raw_amt = _get_cell(raw_row, amount_idx)
            try:
                mag, detected_ccy, is_neg = _parse_amount_parts(raw_amt)
            except ValueError:
                continue
            amount_cents = int(
                (mag * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
            )
            if direction is None:
                direction = "out" if is_neg else "in"
        elif debit_idx is not None or credit_idx is not None:
            raw_debit = _get_cell(raw_row, debit_idx)
            raw_credit = _get_cell(raw_row, credit_idx)
            debit_cents = 0
            credit_cents = 0
            debit_ccy: str | None = None
            credit_ccy: str | None = None
            if _clean_cell(raw_debit):
                try:
                    mag, debit_ccy, _ = _parse_amount_parts(raw_debit)
                    debit_cents = int(
                        (mag * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
                    )
                except ValueError:
                    debit_cents = 0
            if _clean_cell(raw_credit):
                try:
                    mag, credit_ccy, _ = _parse_amount_parts(raw_credit)
                    credit_cents = int(
                        (mag * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
                    )
                except ValueError:
                    credit_cents = 0
            if debit_cents > 0:
                amount_cents = debit_cents
                detected_ccy = debit_ccy
                direction = direction or "out"
            elif credit_cents > 0:
                amount_cents = credit_cents
                detected_ccy = credit_ccy
                direction = direction or "in"
            else:
                continue
        else:
            continue

        if amount_cents is None:
            continue
        if direction is None:
            direction = "out"

        currency = _normalize_currency(
            _clean_cell(_get_cell(raw_row, ccy_idx)),
            detected_ccy,
        )
        counterparty = _clean_cell(_get_cell(raw_row, counterparty_idx))
        item_text = _clean_cell(_get_cell(raw_row, item_idx))
        remark_text = _clean_cell(_get_cell(raw_row, remark_idx))
        if item_text == "/":
            item_text = ""
        if remark_text == "/":
            remark_text = ""
        if item_text and remark_text and remark_text not in item_text:
            memo = f"{item_text} | {remark_text}"
        else:
            memo = item_text or remark_text

        raw_category = _clean_cell(_get_cell(raw_row, raw_cat_idx))
        if raw_category == "/":
            raw_category = ""
        payment_method = _clean_cell(_get_cell(raw_row, pay_method_idx))
        if payment_method == "/":
            payment_method = ""
        status = _clean_cell(_get_cell(raw_row, status_idx)) or "completed"
        external_tx_id = _clean_cell(_get_cell(raw_row, ext_id_idx))

        raw_payload: dict[str, str] = {}
        for h_idx, h_name in enumerate(header_cells):
            if h_name and h_idx < len(raw_row):
                raw_payload[h_name] = _clean_cell(raw_row[h_idx])

        dedup_hash = _compute_bill_dedup_hash(
            provider=detected_provider,
            account_label=account_label,
            tx_time=occurred_at,
            direction=direction,
            amount_cents=amount_cents,
            currency=currency,
            counterparty=counterparty,
            external_tx_no=external_tx_id,
        )

        parsed_rows.append(
            {
                "provider": detected_provider,
                "account_label": account_label,
                "external_tx_id": external_tx_id,
                "occurred_at": occurred_at,
                "direction": direction,
                "amount_cents": amount_cents,
                "currency": currency,
                "counterparty": counterparty,
                "memo": memo,
                "raw_category": raw_category,
                "payment_method": payment_method,
                "status": status,
                "sensitivity_tier": "vault",
                "dedup_hash": dedup_hash,
                "raw_payload_json": raw_payload,
            }
        )

    return detected_provider, parsed_rows


def _parse_iso_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=_CST)
    if not value:
        return None
    s = str(value).strip()
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_CST)
    return dt


def _bank_rail_preferred_provider(
    bank_row: dict[str, Any],
    payment_rail_keywords: Sequence[str] | None = None,
) -> tuple[bool, str | None]:
    keywords = (
        tuple(str(kw).strip() for kw in payment_rail_keywords if str(kw).strip())
        if payment_rail_keywords is not None
        else PAYMENT_RAIL_KEYWORDS
    )
    text = f"{bank_row.get('counterparty', '')} {bank_row.get('memo', '')}"
    text_lower = text.lower()
    if not any(kw.lower() in text_lower for kw in keywords):
        return False, None
    has_alipay = "支付宝" in text
    has_wechat = ("微信" in text) or ("财付通" in text)
    if has_alipay and not has_wechat:
        return True, "alipay"
    if has_wechat and not has_alipay:
        return True, "wechat_pay"
    return True, None


def _reconcile_cross_provider_internal(
    store: MemoryCoreStore,
    window_sec: int = 180,
    payment_rail_keywords: Sequence[str] | None = None,
) -> tuple[int, set[str]]:
    all_bank_out = store.list_transactions(
        provider="bank",
        direction="out",
        include_excluded=True,
        limit=100_000,
    )

    used_app_ids: set[int] = {
        int(row["reconciled_with_id"])
        for row in all_bank_out
        if row.get("reconciled_with_id") is not None
    }

    candidate_banks: list[tuple[dict[str, Any], datetime, str | None]] = []
    bank_by_id: dict[int, dict[str, Any]] = {}
    for row in all_bank_out:
        if row.get("reconciled_with_id") is not None:
            continue
        if row.get("exclude_from_totals"):
            continue
        is_rail, preferred_provider = _bank_rail_preferred_provider(
            row, payment_rail_keywords=payment_rail_keywords
        )
        if not is_rail:
            continue
        dt = _parse_iso_dt(row.get("occurred_at"))
        if dt is None:
            continue
        candidate_banks.append((row, dt, preferred_provider))
        bank_by_id[int(row["id"])] = row

    if not candidate_banks:
        return 0, set()

    app_rows = (
        store.list_transactions(
            provider="alipay",
            direction="out",
            include_excluded=False,
            limit=100_000,
        )
        + store.list_transactions(
            provider="wechat_pay",
            direction="out",
            include_excluded=False,
            limit=100_000,
        )
    )

    app_index: dict[tuple[int, str], list[tuple[dict[str, Any], datetime]]] = {}
    for app_row in app_rows:
        app_id = int(app_row["id"])
        if app_id in used_app_ids:
            continue
        dt = _parse_iso_dt(app_row.get("occurred_at"))
        if dt is None:
            continue
        key = (int(app_row["amount_cents"]), str(app_row["currency"]).upper())
        app_index.setdefault(key, []).append((app_row, dt))

    # Build all valid match pairs and greedily pick best provider match + closest timestamp
    pairs: list[tuple[int, float, int, int]] = []
    for bank_row, bank_dt, preferred_provider in candidate_banks:
        bank_id = int(bank_row["id"])
        key = (int(bank_row["amount_cents"]), str(bank_row["currency"]).upper())
        matching_apps = app_index.get(key)
        if not matching_apps:
            continue
        for app_row, app_dt in matching_apps:
            delta_sec = abs((bank_dt - app_dt).total_seconds())
            if delta_sec > window_sec:
                continue
            app_provider = str(app_row.get("provider") or "")
            if preferred_provider is not None and app_provider == preferred_provider:
                provider_rank = 0
            elif preferred_provider is None:
                provider_rank = 1
            else:
                provider_rank = 2
            pairs.append((provider_rank, delta_sec, bank_id, int(app_row["id"])))

    pairs.sort(key=lambda item: (item[0], item[1], item[2], item[3]))

    matched_bank_ids: set[int] = set()
    touched_periods: set[str] = set()
    reconciled_count = 0
    for _, _, bank_id, app_id in pairs:
        if bank_id in matched_bank_ids or app_id in used_app_ids:
            continue
        store.mark_transaction_reconciled(
            tx_id=bank_id,
            reconciled_with_id=app_id,
            exclude_from_totals=True,
        )
        matched_bank_ids.add(bank_id)
        used_app_ids.add(app_id)
        reconciled_count += 1
        period = str(bank_by_id[bank_id].get("occurred_at") or "")[:7]
        if _YYYY_MM_RE.match(period):
            touched_periods.add(period)

    return reconciled_count, touched_periods


def reconcile_cross_provider_transactions(
    store: MemoryCoreStore,
    window_sec: int = 180,
    payment_rail_keywords: Sequence[str] | None = None,
) -> dict[str, int]:
    """Reconcile generic payment-rail bank out rows against Alipay/WeChat Pay out rows."""
    rail_keywords = (
        payment_rail_keywords
        if payment_rail_keywords is not None
        else load_finance_rules().get("payment_rail_keywords")
    )
    reconciled_count, _ = _reconcile_cross_provider_internal(
        store,
        window_sec=window_sec,
        payment_rail_keywords=rail_keywords,
    )
    return {"reconciled": reconciled_count}


def import_finance_file(
    store: MemoryCoreStore,
    path: Path,
    provider: str = "auto",
    account_label: str = "",
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Import a local Alipay/WeChat Pay/Bank CSV or XLSX bill, reconcile, and mark monthly dossiers dirty."""
    file_path = Path(path)
    detected_provider, parsed_rows = parse_bill_file(
        file_path,
        provider=provider,
        account_label=account_label,
    )

    source_id = (
        f"finance:{detected_provider}:{account_label}"
        if account_label
        else f"finance:{detected_provider}"
    )
    store.upsert_source(
        {
            "source_id": source_id,
            "source_type": f"finance_{detected_provider}",
            "display_name": (
                f"{detected_provider} ({account_label})"
                if account_label
                else detected_provider
            ),
            "default_tier": "vault",
            "config_json": {
                "provider": detected_provider,
                "account_label": account_label,
            },
            "cursor_json": {
                "last_file": file_path.name,
                "last_parsed": len(parsed_rows),
            },
            "last_synced_at": _utc_now_iso(),
            "status": "active",
        }
    )

    rules = load_finance_rules(rules_path)
    prepared_rows: list[dict[str, Any]] = []
    for row in parsed_rows:
        classified = classify_transaction(
            counterparty=row["counterparty"],
            memo=row["memo"],
            direction=row["direction"],
            raw_category=row["raw_category"],
            rules=rules,
        )
        tx_nature = classified["tx_nature"]
        exclude_from_totals = classified["exclude_from_totals"]

        status_text = str(row.get("status") or "")
        if "退款成功" in status_text and tx_nature != "refund":
            tx_nature = "refund"
            exclude_from_totals = False
        elif any(tok in status_text for tok in ("交易关闭", "已关闭", "交易失败", "已撤销")):
            exclude_from_totals = True

        prepared = dict(row)
        prepared["source_id"] = source_id
        prepared["tx_nature"] = tx_nature
        prepared["category_l1"] = classified["category_l1"]
        prepared["category_l2"] = classified["category_l2"]
        prepared["exclude_from_totals"] = exclude_from_totals
        prepared["sensitivity_tier"] = "vault"
        prepared_rows.append(prepared)

    insert_res = store.insert_transactions(prepared_rows)
    reconciled_count, recon_periods = _reconcile_cross_provider_internal(
        store,
        payment_rail_keywords=rules.get("payment_rail_keywords"),
    )

    dirty_periods: list[str] = []
    if insert_res["inserted"] > 0 or reconciled_count > 0:
        period_set: set[str] = set(recon_periods)
        for row in prepared_rows:
            period = str(row.get("occurred_at") or "")[:7]
            if _YYYY_MM_RE.match(period):
                period_set.add(period)
        dirty_periods = sorted(period_set)
        for period in dirty_periods:
            store.mark_dossier_dirty(
                dossier_key=f"finance:{period}",
                max_tier="vault",
                dossier_type="finance_monthly",
                title=f"财务月报 {period}",
                domain_code="finance_invest",
                period_label=period,
            )

    return {
        "provider": detected_provider,
        "source_id": source_id,
        "parsed": len(prepared_rows),
        "inserted": insert_res["inserted"],
        "skipped": insert_res["skipped"],
        "reconciled": reconciled_count,
        "dirty_periods": dirty_periods,
    }
