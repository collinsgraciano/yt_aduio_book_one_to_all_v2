"""配置类型注册表与后端 schema 的一致性校验。"""

from backend.config_schema import CONFIG_SCHEMA
from pipeline.config_registry import (
    BOOL_KEYS,
    INT_KEYS,
    FLOAT_KEYS,
    coerce_config_value,
)


def test_registry_matches_schema_types():
    """pipeline/config_registry.py 的类型集合必须与 backend/config_schema.py 完全一致。

    VPS 中继直接复用注册表做类型转换；若后端新增/修改了 bool/int/float 配置项而没同步
    注册表（或反之），此测试会失败，避免出现 "false" 被当成真值的历史问题。
    """
    for type_name, keys in (("bool", BOOL_KEYS), ("int", INT_KEYS), ("float", FLOAT_KEYS)):
        schema_keys = {k for k, v in CONFIG_SCHEMA.items() if v.get("type") == type_name}
        assert set(keys) == schema_keys, f"{type_name} 集合与 schema 不一致: {set(keys) ^ schema_keys}"

    assert not (BOOL_KEYS & INT_KEYS)
    assert not (BOOL_KEYS & FLOAT_KEYS)
    assert not (INT_KEYS & FLOAT_KEYS)


def test_coerce_bool_values():
    assert coerce_config_value("ENABLE_DEEPFILTER", "false") is False
    assert coerce_config_value("ENABLE_DEEPFILTER", "FALSE") is False
    assert coerce_config_value("ENABLE_DEEPFILTER", "0") is False
    assert coerce_config_value("ENABLE_DEEPFILTER", "off") is False
    assert coerce_config_value("ENABLE_DEEPFILTER", "true") is True
    assert coerce_config_value("ENABLE_DEEPFILTER", "1") is True
    assert coerce_config_value("ENABLE_DEEPFILTER", "YES") is True
    assert coerce_config_value("ENABLE_DEEPFILTER", True) is True
    assert coerce_config_value("ENABLE_DEEPFILTER", False) is False


def test_coerce_int_float_and_passthrough():
    assert coerce_config_value("MAX_RETRIES", "5") == 5
    assert coerce_config_value("MAX_RETRIES", " 7 ") == 7
    assert coerce_config_value("MAX_RETRIES", "bad") == "bad"
    assert coerce_config_value("REQUEST_DELAY", "0.25") == 0.25
    assert coerce_config_value("REQUEST_DELAY", "bad") == "bad"
    assert coerce_config_value("AI_API_KEY", "abc") == "abc"
    assert coerce_config_value("UNKNOWN_KEY", "False") == "False"
    assert coerce_config_value("MAX_RETRIES", None) is None
