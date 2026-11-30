from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]


def _read(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text(encoding="utf-8")


def _normalized(text: str) -> str:
    return " ".join(text.split())


def test_launchd_helper_is_the_telegram_bot_lifecycle_entrance() -> None:
    helper = _read("scripts/telegram_bot_service.sh")

    assert "launchd owns this bot's lifecycle" in helper
    assert "status|logs|restart|uninstall" in helper
    assert "service_stop" not in helper
    assert "services-mcp" not in helper


def test_live_secret_runbook_never_delegates_production_to_local_services() -> None:
    runbook = _read("docs/runbooks/STRIPE_LIVE_MODE_ROLLOUT.md")
    normalized = _normalized(runbook)

    assert "service_env_set" not in runbook
    assert "SECRET_ROTATION.md" in runbook
    assert "/var/www/finance_web/.env" in runbook
    assert "finance-web.service" in runbook
    assert "finance-gateway.service" in runbook
    assert "finance-mcp-remote.service" in runbook
    assert "local services controller does not mutate production configuration" in normalized


def test_managed_finance_services_use_the_shared_cli_in_living_guidance() -> None:
    web_readme = _read("finance-web/README.md")
    skill_playbook = _read("docs/developer/SKILL_CREATION_PLAYBOOK.md")
    consumer_plan = _read("docs/design/CONSUMER_WEB_PLAN.md")

    for name in ("finance_web_backend", "finance_web_frontend", "finance_gateway"):
        assert f"hank-services start {name}" in web_readme
    assert "terminal-owned foreground" in web_readme
    assert "hank-services restart finance_gateway" in skill_playbook
    assert "hank-services restart finance_web_backend" in skill_playbook
    assert "service_restart finance_" not in skill_playbook
    assert "Telegram bot remains launchd-owned" in consumer_plan
    assert "intentionally absent from the shared catalog" in consumer_plan
