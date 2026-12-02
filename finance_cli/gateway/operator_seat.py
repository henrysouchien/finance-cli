"""The operator's Anthropic credential and the runs it may serve.

A deployment-held Anthropic credential is either an API key or a Claude OAuth
token (`sk-ant-oat…`, a `claude setup-token` subscription seat). An API key is
metered and serves every run; an OAuth seat serves only the deployment owner,
the user id holding an `owner` key in `GATEWAY_USER_KEYS`
(`GatewayUserKeySet.is_deployment_owner` / `admits_owner_run`). Every consumer
of the operator credential takes it through `operator_credential_for_run`: the
gateway (resolver, per-turn fallback, service credential, job continuation),
the hosted edge egress relay and the dashboard editorial cache.
"""

from __future__ import annotations

from typing import Any, Mapping

from agent_gateway import NoCredentialError
from hank_model_transport.providers.anthropic_oauth import ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD

ANTHROPIC_OAUTH_PREFIX = "sk-ant-oat"

OPERATOR_SEAT_REFUSED_MESSAGE = (
    "Hosted AI isn't enabled on this server yet — "
    "add your own Anthropic API key in Settings to use chat."
)


class OperatorSeatRefused(NoCredentialError, LookupError):
    """The operator's OAuth seat, refused to a run that is not the deployment owner's.

    A `NoCredentialError` where the gateway resolves credentials (typed
    `credentials_unavailable`), and a `LookupError` where the transport
    materializes a service credential (typed `credential_unavailable`).
    """


def is_anthropic_oauth(material: object) -> bool:
    """Whether Anthropic key material is a Claude OAuth token rather than an API key."""
    return str(material or "").strip().startswith(ANTHROPIC_OAUTH_PREFIX)


def anthropic_material_config(raw: str) -> dict[str, str]:
    """Auth fields for Anthropic key material: OAuth rides as a bearer (`auth_token`), anything else as an API key."""
    if is_anthropic_oauth(raw):
        return {"auth_mode": "oauth", "auth_token": raw}
    return {"auth_mode": "api", "api_key": raw}


def operator_credential_for_run(auth_config: Mapping[str, Any], *, run_owner: bool) -> dict[str, Any]:
    """The operator's credential as one run may use it.

    An operator OAuth seat serves only the deployment owner's runs, so a
    non-owner never receives its bearer. An operator API key serves every run.
    """
    cfg = dict(auth_config)
    if is_anthropic_oauth(cfg.get("auth_token")) and not run_owner:
        raise OperatorSeatRefused(OPERATOR_SEAT_REFUSED_MESSAGE)
    cfg[ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD] = run_owner
    return cfg


__all__ = [
    "ANTHROPIC_OAUTH_PREFIX",
    "OPERATOR_SEAT_REFUSED_MESSAGE",
    "OperatorSeatRefused",
    "anthropic_material_config",
    "is_anthropic_oauth",
    "operator_credential_for_run",
]
