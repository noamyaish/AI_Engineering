"""Errors that services return to callers. `code` is stable; the message is for people."""


class FinancialError(Exception):
    """The request was refused and nothing changed."""

    code = "FINANCIAL_ERROR"

    def __init__(self, message: str, **details):
        super().__init__(message)
        self.details = details


class InvalidInput(FinancialError):
    code = "INVALID_INPUT"


class NotAuthorized(FinancialError):
    code = "NOT_AUTHORIZED"


class NotFound(FinancialError):
    code = "NOT_FOUND"


class InvalidState(FinancialError):
    code = "INVALID_STATE"


class StaleTerms(FinancialError):
    """The person approved something other than the current version."""

    code = "STALE_TERMS"


class InsufficientFunds(FinancialError):
    code = "INSUFFICIENT_FUNDS"


class LimitExceeded(FinancialError):
    code = "LIMIT_EXCEEDED"


class InformationRequired(FinancialError):
    """The customer must be asked first. Missing information is never guessed."""

    code = "INFORMATION_REQUIRED"
