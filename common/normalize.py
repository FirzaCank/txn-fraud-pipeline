"""Normalization shared by the pipeline and the loaders, so both sides always match."""


def normalize_account_id(value):
    """Trim + upper. Non-strings become None."""
    return value.strip().upper() if isinstance(value, str) else None
