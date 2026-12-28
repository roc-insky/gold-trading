import json
import logging
import sys

from gridbot.logging_config import configure_logging


def test_logging_redacts_secret_extras(capsys):
    configure_logging("INFO", stream=sys.stderr)
    logging.getLogger("gridbot.test").info(
        "cfg", extra={"api_key": "AK123", "secret": "SEC456", "passphrase": "PP789"}
    )
    err = capsys.readouterr().err
    assert "AK123" not in err and "SEC456" not in err and "PP789" not in err
    rec = json.loads(err.strip().splitlines()[-1])
    assert rec["level"] == "INFO" and "msg" in rec
