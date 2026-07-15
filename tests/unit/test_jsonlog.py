import json

from automation_cli import jsonlog

TOKEN = "sk-live-verysecret-4242"


def _last_line(capsys) -> dict:
    err = capsys.readouterr().err.strip().splitlines()
    return json.loads(err[-1])


def test_log_lines_are_valid_json_with_fields(capsys):
    jsonlog.setup(0, [], static_fields={"run_id": "r1"})
    jsonlog.info("attempt_result", job_id="j1", http_status=500)
    line = _last_line(capsys)
    assert line["event"] == "attempt_result"
    assert line["run_id"] == "r1"
    assert line["job_id"] == "j1"
    assert line["http_status"] == 500


def test_token_value_never_appears_at_any_verbosity(capsys):
    for verbosity in (-1, 0, 1):
        jsonlog.setup(verbosity, [TOKEN])
        jsonlog.error("oops", detail=f"request failed with Authorization: Bearer {TOKEN}")
        out = capsys.readouterr().err
        assert TOKEN not in out
        assert jsonlog.REDACTED in out


def test_secret_named_fields_are_masked_even_without_known_value(capsys):
    jsonlog.setup(0, [])
    jsonlog.info("config_loaded", api_key="whatever", authorization="Bearer abc", db="ok.db")
    line = _last_line(capsys)
    assert line["api_key"] == jsonlog.REDACTED
    assert line["authorization"] == jsonlog.REDACTED
    assert line["db"] == "ok.db"


def test_token_with_json_escapable_chars_is_still_redacted(capsys):
    """json.dumps escapes '\"' and '\\\\'; a raw-only substring replace would miss
    a token containing them. Both the raw and escaped forms must be scrubbed."""
    tricky = 'ab"cd\\ef-1234'
    jsonlog.setup(0, [tricky])
    jsonlog.error("oops", detail=f"header was {tricky} exactly")
    line = capsys.readouterr().err.strip()
    assert tricky not in line
    parsed = json.loads(line)  # after unescaping, the token must still be gone
    assert tricky not in json.dumps(parsed) and tricky not in str(parsed)
    assert jsonlog.REDACTED in parsed["detail"]


def test_redact_helper_scrubs_arbitrary_text(capsys):
    jsonlog.setup(0, [TOKEN])
    assert TOKEN not in jsonlog.redact(f"internal error: boom at https://x/?t={TOKEN}")


def test_quiet_suppresses_info_but_not_warnings(capsys):
    jsonlog.setup(-1, [])
    jsonlog.info("chatter")
    jsonlog.warning("important")
    err = capsys.readouterr().err
    assert "chatter" not in err
    assert "important" in err
