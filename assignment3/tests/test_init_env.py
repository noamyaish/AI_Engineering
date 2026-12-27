"""init_env must never produce an unusable .env (offline test)."""
from league.init_env import PLACEHOLDER, REQUIRED_KEYS, missing_keys, render


def test_empty_template_is_rejected():
    assert missing_keys("") == list(REQUIRED_KEYS)


def test_complete_template_renders_random_secrets():
    template = "# comment with change-me\n" + "\n".join(f"{k}={PLACEHOLDER}" for k in REQUIRED_KEYS) + "\nA3_KEEP=value\n"
    assert missing_keys(template) == []
    first, second = render(template), render(template)
    body = [line for line in first.splitlines() if not line.startswith("#")]
    assert all(PLACEHOLDER not in line for line in body)
    assert "A3_KEEP=value" in first
    assert first != second  # fresh secrets on every run
