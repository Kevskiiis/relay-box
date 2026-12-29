import pytest

from relay_box.core.url_policy import is_public_ip_address, validate_destination_url


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "192.0.0.1",
        "192.88.99.1",
        "224.0.0.1",
        "::1",
        "fe80::1",
        "::ffff:127.0.0.1",
        "2001:db8::1",
        "2002:c000:0201::1",
        "3fff::1",
        "not-an-ip",
    ],
)
def test_non_public_addresses_are_rejected(address: str) -> None:
    assert not is_public_ip_address(address)


@pytest.mark.parametrize(
    "address", ["93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946"]
)
def test_public_addresses_are_allowed(address: str) -> None:
    assert is_public_ip_address(address)


@pytest.mark.parametrize(
    "url",
    [
        "",
        "http://example.com/hook",
        "https://user:pass@example.com/hook",
        "https://example.com:8443/hook",
        "https://example.com/hook#fragment",
        "https://example.com/hook\\path",
        "https://localhost/hook",
        "https://sub.localhost/hook",
        "https://127.0.0.1/hook",
        "https://169.254.169.254/latest/meta-data",
        "https://[::ffff:127.0.0.1]/hook",
        "https://example.com/" + "a" * 2048,
    ],
)
def test_invalid_destination_urls_are_rejected(url: str) -> None:
    with pytest.raises(ValueError):
        validate_destination_url(url)


def test_valid_https_destination_url_passes() -> None:
    assert validate_destination_url("https://hooks.example.com/relay") == (
        "https://hooks.example.com/relay"
    )
    assert validate_destination_url("https://hooks.example.com:443/relay") == (
        "https://hooks.example.com:443/relay"
    )
