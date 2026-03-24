from pathlib import Path

from airflow_template.analyses.registry import BUSINESS_LOGIC_REGISTRY, get_business_logic
from airflow_template.core.config import load_analysis_config

ROOT = Path(__file__).resolve().parents[1]



def test_business_logic_registry_contains_examples() -> None:
    assert get_business_logic("n001") is BUSINESS_LOGIC_REGISTRY["n001"]
    assert get_business_logic("n002") is BUSINESS_LOGIC_REGISTRY["n002"]
    assert get_business_logic("custom_biz") is BUSINESS_LOGIC_REGISTRY["custom_biz"]



def test_custom_business_logic_example_config_is_loadable() -> None:
    config = load_analysis_config(
        ROOT / "include" / "custom_examples" / "custom_business_logic_example.json"
    )
    assert config.analysis_code == "custom_biz"
    assert config.dag_id == "analysis_custom_business_logic_example"



def test_analysis_business_logic_sql_files_exist() -> None:
    expected_paths = [
        ROOT / "sql" / "n001" / "business" / "summarize_rules.sql",
        ROOT / "sql" / "n001" / "business" / "apply_rules.sql",
        ROOT / "sql" / "n001" / "business" / "validate_rules.sql",
        ROOT / "sql" / "n002" / "business" / "summarize_rules.sql",
        ROOT / "sql" / "n002" / "business" / "apply_rules.sql",
        ROOT / "sql" / "n002" / "business" / "validate_rules.sql",
        ROOT / "sql" / "custom_business_example" / "summarize_business_rules.sql",
        ROOT / "sql" / "custom_business_example" / "apply_priority_rules.sql",
        ROOT / "sql" / "custom_business_example" / "apply_special_rules.sql",
        ROOT / "sql" / "custom_business_example" / "validate_parameter_quality.sql",
    ]
    assert all(path.exists() for path in expected_paths)
