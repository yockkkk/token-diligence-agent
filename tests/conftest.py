"""Shared test isolation: the memo cache is module-level state, so
clear it around every test to keep monkeypatched providers from
leaking memos across tests."""
import pytest

from app import agent as agent_module


@pytest.fixture(autouse=True)
def _clear_memo_cache():
    agent_module.clear_memo_cache()
    yield
    agent_module.clear_memo_cache()
