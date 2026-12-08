"""pytest-socket guard (task 06.01 §8): a real network call in a default test fails the suite."""

import socket

import pytest
from pytest_socket import SocketBlockedError


@pytest.mark.filterwarnings("ignore:A test tried to use socket")  # the warning is the expected block
def test_a_real_network_call_is_blocked() -> None:
    with pytest.raises(SocketBlockedError):
        socket.create_connection(("example.com", 443), timeout=1)
