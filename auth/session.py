from dataclasses import dataclass, field

import jwt

ISSUER = "bit-app"
AUDIENCE = "bit-mcp"
ALGORITHM = "HS256"
MIN_KEY_BYTES = 32


class Unauthenticated(Exception):
    """No valid application session for this call."""


@dataclass(frozen=True)
class Session:
    """One signed application token per stdio process. Recheck expiry on every call."""

    token: str = field(repr=False)
    signing_key: str = field(repr=False)

    def user_id(self) -> str:
        if not self.token or len(self.signing_key.encode()) < MIN_KEY_BYTES:
            raise Unauthenticated
        try:
            claims = jwt.decode(
                self.token,
                self.signing_key,
                algorithms=[ALGORITHM],
                issuer=ISSUER,
                audience=AUDIENCE,
                options={"require": ["sub", "iat", "exp"]},
            )
        except (jwt.InvalidTokenError, ValueError, TypeError, OverflowError):
            raise Unauthenticated from None
        subject = claims["sub"]
        if not isinstance(subject, str) or not subject.strip():
            raise Unauthenticated
        return subject
