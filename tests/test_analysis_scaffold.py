from __future__ import annotations

import json
from pathlib import Path

from airflow_template.analyses import scaffold as scaffold_module



def test_scaffold_analysis_creates_package_and_sql_files(tmp_path: Path, monkeypatch) -> None:
    analyses_root = tmp_path / 'src' / 'airflow_template' / 'analyses'
    sql_root = tmp_path / 'sql'

    monkeypatch.setattr(scaffold_module, 'ANALYSES_ROOT', analyses_root)
    monkeypatch.setattr(scaffold_module, 'SQL_ROOT', sql_root)
    monkeypatch.setattr(scaffold_module, 'PROJECT_ROOT', tmp_path)

    result = scaffold_module.scaffold_analysis('n777')

    created_paths = {path.relative_to(tmp_path).as_posix() for path in result.created_files}
    assert 'src/airflow_template/analyses/n777/__init__.py' in created_paths
    assert 'src/airflow_template/analyses/n777/business_logic.py' in created_paths
    assert 'sql/n777/business/summarize_rules.sql' in created_paths
    assert 'sql/n777/business/apply_rules.sql' in created_paths
    assert 'sql/n777/business/validate_rules.sql' in created_paths

    business_logic_text = (analyses_root / 'n777' / 'business_logic.py').read_text(encoding='utf-8')
    assert 'class N777ParameterBusinessLogic' in business_logic_text
    assert 'BUSINESS_LOGIC = N777ParameterBusinessLogic()' in business_logic_text



def test_load_analysis_codes_from_configs_reads_codes(tmp_path: Path) -> None:
    config_dir = tmp_path / 'include' / 'analysis_definitions'
    config_dir.mkdir(parents=True)
    (config_dir / 'n301.json').write_text(json.dumps({'analysis_code': 'n301'}), encoding='utf-8')
    (config_dir / 'n302.json').write_text(json.dumps({'analysis_code': 'n302'}), encoding='utf-8')

    codes = scaffold_module.load_analysis_codes_from_configs(config_dir)

    assert codes == ['n301', 'n302']
