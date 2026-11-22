import socket

import pytest


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fair-use principle: tests never touch the network. Use recorded fixtures."""

    def guard(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("Tests must not access the network; use recorded fixtures.")

    monkeypatch.setattr(socket.socket, "connect", guard)
    monkeypatch.setattr(socket.socket, "connect_ex", guard)
    monkeypatch.setattr(socket, "create_connection", guard)
