"""All tests use explicit fixtures, never operator configuration or authenticated SDKs."""

import pytest
from eth_account import Account
from polymarket import AsyncSecureClient, SecureClient
from web3.eth import AsyncEth, Eth

from polybot.config import Settings


@pytest.fixture(autouse=True)
def offline_custody(monkeypatch):
    monkeypatch.setitem(Settings.model_config, "env_file", None)
    for name in (*Settings.model_fields, "llm_api_key", "wallet_password"):
        monkeypatch.delenv(name.upper(), raising=False)

    def prohibited(*args, **kwargs):
        pytest.fail("Tests cannot authenticate, sign, broadcast, deploy or arm heartbeats")

    for client in (AsyncSecureClient, SecureClient):
        for name in (
            "create",
            "__init__",
            "create_limit_order",
            "create_market_order",
            "post_order",
            "post_orders",
            "send_order_heartbeat",
        ):
            monkeypatch.setattr(client, name, prohibited)
    for name in ("sign_transaction", "sign_message", "sign_typed_data", "unsafe_sign_hash"):
        monkeypatch.setattr(Account, name, prohibited)
    for rpc in (AsyncEth, Eth):
        monkeypatch.setattr(rpc, "send_raw_transaction", prohibited)
        monkeypatch.setattr(rpc, "send_transaction", prohibited)
