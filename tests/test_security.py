import json
import time
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import jwt
import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from jwt.algorithms import RSAAlgorithm
from pydantic import AnyHttpUrl
from pytest import MonkeyPatch

from mex.backend.security import (
    HTTP_TIMEOUT_SECONDS,
    _get_jwks_client,
    _get_oidc_metadata,
    has_oidc_access,
    has_read_access,
    has_write_access,
)
from mex.backend.types import OIDCProviderMetadata

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from mex.backend.settings import BackendSettings

ISSUER = "http://localhost:5556/dex"
JWKS_URI = "http://localhost:5556/dex/keys"
KID = "test-key"


@pytest.fixture(scope="module")
def private_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope="module")
def other_private_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(autouse=True)
def reset_oidc_caches() -> None:
    """Reset the cached discovery document and JWKS client between tests."""
    _get_oidc_metadata.cache_clear()
    _get_jwks_client.cache_clear()


@pytest.fixture
def oidc_provider(private_key: rsa.RSAPrivateKey) -> Iterator[MagicMock]:
    """Mock only the network: discovery document and JWKS endpoint.

    Key lookup, signature and claim verification run for real.
    """
    jwk = RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwks = {"keys": [{**jwk, "kid": KID, "use": "sig", "alg": "RS256"}]}
    with (
        patch(
            "mex.backend.security._get_oidc_metadata",
            return_value=OIDCProviderMetadata(issuer=ISSUER, jwks_uri=JWKS_URI),
        ),
        patch("jwt.PyJWKClient.fetch_data", return_value=jwks) as fetch_data,
    ):
        yield fetch_data


def make_claims(**overrides: Any) -> dict[str, Any]:  # noqa: ANN401
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": "mex-backend",
        "sub": "some-subject",
        "iat": now,
        "exp": now + 300,
        "preferred_username": "MaxM",
        "groups": ["Abteilung_21"],
    }
    claims.update(overrides)
    return {k: v for k, v in claims.items() if v is not None}


@pytest.fixture
def make_token(private_key: rsa.RSAPrivateKey) -> Callable[..., str]:
    def _make_token(
        key: Any = private_key,  # noqa: ANN401
        algorithm: str = "RS256",
        kid: str = KID,
        **overrides: Any,  # noqa: ANN401
    ) -> str:
        return jwt.encode(
            make_claims(**overrides), key, algorithm=algorithm, headers={"kid": kid}
        )

    return _make_token


def assert_http_error(
    call: Callable[[], object], status_code: int, detail: str | None = None
) -> HTTPException:
    with pytest.raises(HTTPException) as exc:
        call()
    assert exc.value.status_code == status_code, exc.value.detail
    if detail is not None:
        assert detail in exc.value.detail
    return exc.value


@pytest.mark.usefixtures("oidc_provider")
def test_valid_token_returns_username(make_token: Callable[..., str]) -> None:
    assert has_oidc_access(token=make_token()) == "MaxM"


@pytest.mark.usefixtures("oidc_provider")
@pytest.mark.parametrize(
    ("check", "groups", "expected_status"),
    [
        (has_read_access, ["Fachgebiet_99"], None),
        (has_read_access, ["Abteilung_21"], None),
        (has_read_access, [], 403),
        (has_read_access, ["Unrelated"], 403),
        (has_write_access, ["Abteilung_21"], None),
        (has_write_access, ["Fachgebiet_99"], 403),
        (has_oidc_access, ["Fachgebiet_99"], None),
        (has_oidc_access, [], 403),
    ],
)
def test_bearer_group_access(
    make_token: Callable[..., str],
    check: Callable[..., object],
    groups: list[str],
    expected_status: int | None,
) -> None:
    token = make_token(groups=groups)
    if expected_status is None:
        check(api_key=None, token=token)
    else:
        assert_http_error(lambda: check(api_key=None, token=token), expected_status)


@pytest.mark.usefixtures("oidc_provider")
@pytest.mark.parametrize(
    ("overrides", "detail"),
    [
        ({"aud": "other-client"}, "Invalid token."),
        ({"iss": "https://evil.example/dex"}, "Invalid token."),
        ({"exp": int(time.time()) - 60}, "Token expired."),
        ({"exp": None}, "Invalid token."),
        ({"iat": None}, "Invalid token."),
        ({"iss": None}, "Invalid token."),
        ({"aud": None}, "Invalid token."),
        ({"sub": None}, "Invalid token."),
        ({"nbf": int(time.time()) + 3600}, "Invalid token."),
        ({"groups": "Abteilung_21"}, "Invalid token claims."),
        ({"preferred_username": None}, "preferred_username"),
    ],
    ids=[
        "wrong-aud",
        "wrong-iss",
        "expired",
        "missing-exp",
        "missing-iat",
        "missing-iss",
        "missing-aud",
        "missing-sub",
        "not-yet-valid",
        "groups-not-a-list",
        "missing-preferred-username",
    ],
)
def test_invalid_claims_rejected(
    make_token: Callable[..., str], overrides: dict[str, Any], detail: str
) -> None:
    token = make_token(**overrides)
    error = assert_http_error(lambda: has_oidc_access(token=token), 401, detail)
    assert error.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.usefixtures("oidc_provider")
def test_null_groups_treated_as_no_groups(private_key: rsa.RSAPrivateKey) -> None:
    token = jwt.encode(
        {**make_claims(), "groups": None},
        private_key,
        algorithm="RS256",
        headers={"kid": KID},
    )
    assert_http_error(lambda: has_oidc_access(token=token), 403, "read-level")


@pytest.mark.usefixtures("oidc_provider")
def test_tampered_signature_rejected(make_token: Callable[..., str]) -> None:
    header, _payload, signature = make_token().split(".")
    forged_payload = jwt.utils.base64url_encode(
        json.dumps(make_claims(groups=["Abteilung_21", "Admins"])).encode()
    ).decode()
    forged = f"{header}.{forged_payload}.{signature}"
    assert_http_error(lambda: has_oidc_access(token=forged), 401, "Invalid token.")


@pytest.mark.usefixtures("oidc_provider")
def test_token_signed_by_unknown_key_rejected(
    make_token: Callable[..., str], other_private_key: rsa.RSAPrivateKey
) -> None:
    token = make_token(key=other_private_key)
    assert_http_error(lambda: has_oidc_access(token=token), 401, "Invalid token.")


@pytest.mark.usefixtures("oidc_provider")
def test_unknown_kid_rejected_with_401(make_token: Callable[..., str]) -> None:
    token = make_token(kid="unknown-kid")
    assert_http_error(lambda: has_oidc_access(token=token), 401, "Invalid token.")


@pytest.mark.usefixtures("oidc_provider")
def test_unsigned_token_rejected() -> None:
    token = jwt.encode(make_claims(), None, algorithm="none", headers={"kid": KID})  # type: ignore[arg-type]
    assert_http_error(lambda: has_oidc_access(token=token), 401, "Invalid token.")


@pytest.mark.usefixtures("oidc_provider")
def test_hs256_with_public_key_as_secret_rejected(
    private_key: rsa.RSAPrivateKey,
) -> None:
    """Algorithm confusion: HMAC-sign with the RSA public key as shared secret."""
    public_pem = private_key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    header = jwt.utils.base64url_encode(
        json.dumps({"alg": "HS256", "typ": "JWT", "kid": KID}).encode()
    )
    payload = jwt.utils.base64url_encode(json.dumps(make_claims()).encode())
    signing_input = header + b"." + payload
    signature = jwt.utils.base64url_encode(
        jwt.algorithms.HMACAlgorithm(jwt.algorithms.HMACAlgorithm.SHA256).sign(
            signing_input, public_pem
        )
    )
    token = (signing_input + b"." + signature).decode()
    assert_http_error(lambda: has_oidc_access(token=token), 401, "Invalid token.")


@pytest.mark.usefixtures("oidc_provider")
@pytest.mark.parametrize("token", ["garbage", "a.b.c", ""], ids=["opaque", "dots", ""])
def test_malformed_token_rejected_with_401(token: str) -> None:
    if not token:
        assert_http_error(lambda: has_oidc_access(token=token), 401, "Missing Bearer")
        return
    assert_http_error(lambda: has_oidc_access(token=token), 401, "Invalid token.")


def test_jwks_unavailable_returns_503(make_token: Callable[..., str]) -> None:
    token = make_token()
    with (
        patch(
            "mex.backend.security._get_oidc_metadata",
            return_value=OIDCProviderMetadata(issuer=ISSUER, jwks_uri=JWKS_URI),
        ),
        patch(
            "jwt.PyJWKClient.fetch_data",
            side_effect=jwt.PyJWKClientConnectionError("connection refused"),
        ),
    ):
        assert_http_error(lambda: has_oidc_access(token=token), 503)


@pytest.mark.parametrize(
    "error",
    [
        requests.ConnectionError("connection refused"),
        requests.Timeout("timed out"),
    ],
    ids=["connection-error", "timeout"],
)
def test_discovery_unavailable_returns_503(
    make_token: Callable[..., str], error: Exception
) -> None:
    token = make_token()
    with patch("mex.backend.security.requests.get", side_effect=error):
        assert_http_error(lambda: has_oidc_access(token=token), 503)


def test_discovery_error_status_returns_503(make_token: Callable[..., str]) -> None:
    token = make_token()
    response = MagicMock()
    response.raise_for_status.side_effect = requests.HTTPError("404 Not Found")
    with patch("mex.backend.security.requests.get", return_value=response):
        assert_http_error(lambda: has_oidc_access(token=token), 503)


def test_discovery_invalid_document_returns_503(
    make_token: Callable[..., str],
) -> None:
    token = make_token()
    response = MagicMock(content=b"<html>not json</html>")
    with patch("mex.backend.security.requests.get", return_value=response):
        assert_http_error(lambda: has_oidc_access(token=token), 503)


@pytest.mark.parametrize(
    "configured_issuer", [ISSUER, f"{ISSUER}/"], ids=["plain", "trailing-slash"]
)
def test_discovery_uses_issuer_and_jwks_uri_from_document(
    monkeypatch: MonkeyPatch,
    settings: BackendSettings,
    private_key: rsa.RSAPrivateKey,
    make_token: Callable[..., str],
    configured_issuer: str,
) -> None:
    monkeypatch.setattr(settings, "oidc_issuer_url", AnyHttpUrl(configured_issuer))
    document = json.dumps(
        {"issuer": ISSUER, "jwks_uri": JWKS_URI, "token_endpoint": "ignored"}
    ).encode()
    response = MagicMock(content=document)
    jwk = RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    with (
        patch("mex.backend.security.requests.get", return_value=response) as get,
        patch(
            "jwt.PyJWKClient.fetch_data", return_value={"keys": [{**jwk, "kid": KID}]}
        ),
    ):
        assert has_oidc_access(token=make_token()) == "MaxM"
        assert has_oidc_access(token=make_token()) == "MaxM"

    get.assert_called_once_with(
        f"{ISSUER}/.well-known/openid-configuration", timeout=HTTP_TIMEOUT_SECONDS
    )
    assert _get_jwks_client(JWKS_URI).uri == JWKS_URI


def test_has_oidc_access_no_bearer() -> None:
    error = assert_http_error(
        lambda: has_oidc_access(token=None), 401, "Missing Bearer token"
    )
    assert error.headers == {"WWW-Authenticate": "Bearer"}


def test_has_oidc_access_api_key_rejected() -> None:
    assert_http_error(
        lambda: has_oidc_access(api_key="write_key"), 400, "requires a Bearer token"
    )


@pytest.mark.parametrize("check", [has_read_access, has_write_access, has_oidc_access])
def test_both_credentials_rejected(check: Callable[..., object]) -> None:
    token = "any"  # noqa: S105
    assert_http_error(lambda: check(api_key="write_key", token=token), 400)


@pytest.mark.parametrize("check", [has_read_access, has_write_access])
def test_missing_credentials(check: Callable[..., None]) -> None:
    error = assert_http_error(
        lambda: check(api_key=None, token=None), 401, "Missing credentials"
    )
    assert error.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.parametrize(
    ("check", "api_key", "expected_status"),
    [
        (has_read_access, "read_key", None),
        (has_read_access, "write_key", None),
        (has_read_access, "moop", 403),
        (has_write_access, "write_key", None),
        (has_write_access, "read_key", 403),
        (has_write_access, "moop", 403),
    ],
)
def test_api_key_access(
    check: Callable[..., None], api_key: str, expected_status: int | None
) -> None:
    if expected_status is None:
        check(api_key=api_key, token=None)
        return
    assert_http_error(
        lambda: check(api_key=api_key, token=None),
        expected_status,
        "Unauthorized API Key",
    )


def test_get_jwks_client_caches_per_uri() -> None:
    first = _get_jwks_client("https://issuer.example/keys")
    second = _get_jwks_client("https://issuer.example/keys")
    third = _get_jwks_client("https://other.example/keys")

    assert first is second
    assert first is not third
    assert third.uri == "https://other.example/keys"
