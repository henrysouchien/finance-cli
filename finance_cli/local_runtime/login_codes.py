"""Single-use browser login codes for the local program.

``cashnerd open`` mints a code into ``<state dir>/login-codes/`` and opens
``/api/auth/local-login?code=<code>``; the local web redeems it once for the session
cookie. The code, not the launcher's long-lived ``web_auth_token``, is what sits in the
request line and therefore in the web access log, and it is useless once redeemed or
expired. The file name is the code's SHA-256, so the directory never holds a usable code.
Redemption claims the file with ``unlink``: of two concurrent redeemers only one wins.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import time
from pathlib import Path

from .env import get_state_dir

LOGIN_CODE_TTL_SECONDS = 120
_CODES_DIR = "login-codes"
_CODE_RE = re.compile(r"^[A-Za-z0-9_-]{32,128}$")


def _codes_dir(state_dir: Path | None) -> Path:
    return (state_dir or get_state_dir()) / _CODES_DIR


def _code_path(codes_dir: Path, code: str) -> Path:
    return codes_dir / hashlib.sha256(code.encode("utf-8")).hexdigest()


def mint_login_code(state_dir: Path | None = None) -> str:
    """Mint one login code valid for ``LOGIN_CODE_TTL_SECONDS``; prunes expired codes."""
    codes_dir = _codes_dir(state_dir)
    codes_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(codes_dir, 0o700)
    now = time.time()
    for stale in codes_dir.iterdir():
        try:
            if stale.stat().st_mtime + LOGIN_CODE_TTL_SECONDS < now:
                stale.unlink()
        except FileNotFoundError:
            continue
    code = secrets.token_urlsafe(32)
    fd = os.open(_code_path(codes_dir, code), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.close(fd)
    return code


def redeem_login_code(code: str | None, state_dir: Path | None = None) -> bool:
    """Consume ``code``; True only for a code minted here, unexpired, and not redeemed before."""
    if not code or not _CODE_RE.match(code):
        return False
    path = _code_path(_codes_dir(state_dir), code)
    try:
        minted_at = path.stat().st_mtime
        path.unlink()
    except FileNotFoundError:
        return False
    return time.time() <= minted_at + LOGIN_CODE_TTL_SECONDS
