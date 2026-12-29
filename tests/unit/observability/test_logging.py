import json

import structlog
from pytest import CaptureFixture

from relay_box.observability.logging import configure_logging


def test_logging_recursively_redacts_secrets_payloads_and_snippets(
    capsys: CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    structlog.get_logger().info(
        "audit_probe",
        authorization="Bearer top-secret",
        nested={
            "signing_secret": "whsec_123",
            "previous_secret": "whsec_old",
            "payload": {"ssn": "000-00-0000"},
            "response_snippet": "<html>raw</html>",
            "database_dsn": "postgresql://user:pass@db/relay",
            "safe": "visible",
        },
        items=[{"api_key": "rb_secret"}],
    )
    output = json.loads(capsys.readouterr().out.strip())
    assert output["authorization"] == "[REDACTED]"
    assert output["nested"]["signing_secret"] == "[REDACTED]"
    assert output["nested"]["previous_secret"] == "[REDACTED]"
    assert output["nested"]["payload"] == "[REDACTED]"
    assert output["nested"]["response_snippet"] == "[REDACTED]"
    assert output["nested"]["database_dsn"] == "[REDACTED]"
    assert output["nested"]["safe"] == "visible"
    assert output["items"][0]["api_key"] == "[REDACTED]"
