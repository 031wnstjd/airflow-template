"""Analysis-specific packages.

권장 구조:
- analyses/n001/business_logic.py
- analyses/n002/business_logic.py
- analyses/<analysis_code>/business_logic.py

공통 pipeline으로 커버되지 않는 파라미터 규칙/검증/override task는 이 패키지에 모은다.
새 분석 뼈대는 `python3 -m airflow_template.analyses.scaffold ...`로 생성할 수 있다.
"""

from airflow_template.analyses.registry import (
    BUSINESS_LOGIC_REGISTRY,
    build_business_logic_registry,
    discover_business_logic_codes,
    get_business_logic,
)
from airflow_template.analyses.scaffold import load_analysis_codes_from_configs, scaffold_analysis

__all__ = [
    'BUSINESS_LOGIC_REGISTRY',
    'build_business_logic_registry',
    'discover_business_logic_codes',
    'get_business_logic',
    'load_analysis_codes_from_configs',
    'scaffold_analysis',
]
