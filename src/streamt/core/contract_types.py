"""SQL type families shared by validation and offline declaration review."""

import re

_CONTRACT_TYPE_GROUPS: dict[str, str] = {
    "STRING": "string",
    "VARCHAR": "string",
    "TEXT": "string",
    "CHAR": "string",
    "INT": "int",
    "INTEGER": "int",
    "SMALLINT": "int",
    "TINYINT": "int",
    "BIGINT": "bigint",
    "LONG": "bigint",
    "DOUBLE": "float",
    "FLOAT": "float",
    "DECIMAL": "float",
    "NUMERIC": "float",
    "REAL": "float",
    "BOOLEAN": "boolean",
    "BOOL": "boolean",
    "TIMESTAMP": "timestamp",
    "DATETIME": "timestamp",
    "DATE": "date",
    "TIME": "time",
    "BYTES": "bytes",
}


def normalize_contract_type(t: str) -> str:
    """Normalize a SQL type string for contract compatibility comparison."""
    base = t.split("(")[0].upper().strip()
    return _CONTRACT_TYPE_GROUPS.get(base, base.lower())


def known_declared_contract_type(value: str | None) -> str | None:
    """Compare recognized local type families without guessing unknown schemas.

    This reuses the contract aliases, not a precision, nullability, or runtime
    compatibility proof. Complex and undeclared types remain unknown.
    """
    if (
        not value
        or value.split("(")[0].upper().strip() not in _CONTRACT_TYPE_GROUPS
        or re.fullmatch(r"\s*[A-Za-z]+\s*(?:\(\s*\d+\s*(?:,\s*\d+\s*)?\))?\s*", value) is None
    ):
        return None
    return normalize_contract_type(value)
