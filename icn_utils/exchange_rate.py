"""면세점 고시환율 (USD/KRW) 수집기.

면세점들은 모두 **서울외국환중개(주)의 전일 고시환율**을 공통 적용한다.
즉 오늘 서울외국환중개의 환율이 내일의 면세점 환율이 된다.

dutyfreemania.com이 이를 매일 정리해 ~1년치 + 내일(D+1) 환율까지 한 페이지에
`var ROWS = [["YYYY-MM-DD", rate], ...]` JS 배열로 노출한다(2026-11 개편 전에는
google.charts `new Date(Y,M0,D)` 형식). 동일 출처라 SMS 알림 환율과 100% 일치.

저장 형식: Daily_Data/exchange_rates.pkl  (dict[YYYYMMDD] = float, 덮어쓰기)
"""
from __future__ import annotations

import logging
import pickle
import re
from pathlib import Path
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger("icn_pax_congestion.exchange_rate")

SOURCE_URL = "https://dutyfreemania.com/"
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36"
)

# `var ROWS = [["2026-12-02",1333.7], ...]` (2026-11 개편 이후 형식)
_ROW_RE = re.compile(r'\[\s*"(\d{4})-(\d{2})-(\d{2})"\s*,\s*([\d.]+)\s*\]')


def _make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=3, backoff_factor=1.0,
        status_forcelist=(500, 502, 503, 504),
        allowed_methods=("GET",), raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    return s


_SESSION = _make_session()


def fetch_rates() -> dict[str, float]:
    """dutyfreemania.com에서 USD/KRW 일별 환율 dict를 받아 반환.

    Returns: {"YYYYMMDD": rate, ...}  — 보통 ~30일치 + D+1 한 일자 포함.
    HTML 구조 변경 등으로 파싱 실패 시 빈 dict 반환.
    """
    try:
        r = _SESSION.get(SOURCE_URL, headers={"User-Agent": UA}, timeout=30)
        r.raise_for_status()
    except Exception as exc:
        logger.warning("fetch_rates failed: %r", exc)
        return {}
    return {f"{y}{mo}{d}": float(v) for y, mo, d, v in _ROW_RE.findall(r.text)}


def save_rates(daily_dir: Path, rates: dict[str, float]) -> Path:
    """기존 환율 dict와 병합 후 저장 (새 데이터가 우선)."""
    daily_dir.mkdir(parents=True, exist_ok=True)
    path = daily_dir / "exchange_rates.pkl"
    existing: dict[str, float] = {}
    if path.exists():
        try:
            with open(path, "rb") as f:
                existing = pickle.load(f) or {}
        except Exception:
            existing = {}
    merged = {**existing, **rates}
    with open(path, "wb") as f:
        pickle.dump(merged, f, protocol=pickle.HIGHEST_PROTOCOL)
    return path


def load_rates(daily_dir: Path) -> dict[str, float]:
    """저장된 환율 dict 로드 (없으면 빈 dict)."""
    path = daily_dir / "exchange_rates.pkl"
    if not path.exists():
        return {}
    try:
        with open(path, "rb") as f:
            data = pickle.load(f)
        return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.warning("load_rates failed: %r", exc)
        return {}
