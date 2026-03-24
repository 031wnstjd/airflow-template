"""분석 코드별 business logic 객체를 동적으로 찾는 레지스트리.

이 파일의 목적:
- 새 분석이 추가될 때 registry 파일을 매번 수동 수정하지 않도록 하기
- `analyses/<analysis_code>/business_logic.py` 규약만 맞추면 자동 인식되도록 하기

권장 규약:
- 패키지 경로: `airflow_template.analyses.<normalized_code>.business_logic`
- 모듈 export: `BUSINESS_LOGIC`
"""

from __future__ import annotations

import importlib
import pkgutil
from functools import lru_cache
from typing import Any

from airflow_template.analyses.base import normalize_analysis_code

PACKAGE_NAME = "airflow_template.analyses"


@lru_cache(maxsize=None)
def get_business_logic(analysis_code: str) -> Any | None:
    """analysis_code에 대응하는 business logic 객체를 반환한다."""
    package_name = normalize_analysis_code(analysis_code)
    try:
        module = importlib.import_module(f"{PACKAGE_NAME}.{package_name}.business_logic")
    except ModuleNotFoundError:
        return None

    return getattr(module, "BUSINESS_LOGIC", None)



def discover_business_logic_codes() -> list[str]:
    """현재 analyses 패키지 아래에서 business_logic 모듈이 있는 분석 코드를 스캔한다."""
    parent = importlib.import_module(PACKAGE_NAME)
    codes: list[str] = []
    for module_info in pkgutil.iter_modules(parent.__path__):
        if module_info.name in {"base", "registry", "scaffold"}:
            continue
        if get_business_logic(module_info.name) is not None:
            codes.append(module_info.name)
    return sorted(codes)



def build_business_logic_registry() -> dict[str, Any]:
    """발견 가능한 모든 business logic 객체를 dict로 만든다."""
    return {
        code: logic
        for code in discover_business_logic_codes()
        if (logic := get_business_logic(code)) is not None
    }


BUSINESS_LOGIC_REGISTRY = build_business_logic_registry()
