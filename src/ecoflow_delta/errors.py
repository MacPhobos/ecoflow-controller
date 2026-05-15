"""Exception hierarchy for the ecoflow_delta package.

All errors inherit from :class:`EcoFlowError` so callers can do a single
broad catch when they only care about "something went wrong with EcoFlow"
versus a more specific subclass when they care about *what* went wrong.
"""

from __future__ import annotations


class EcoFlowError(Exception):
    """Base class for all errors raised by this package."""


class EcoFlowConfigError(EcoFlowError):
    """Configuration is missing or invalid.

    Raised when required settings (e.g. access key, secret key) are not
    present, or when a configured value fails sanity checks before any
    network activity happens.
    """


class EcoFlowAuthError(EcoFlowError):
    """The EcoFlow API rejected our credentials or signature.

    Typically corresponds to HTTP 401/403 from the IoT Open API.
    """


class EcoFlowAPIError(EcoFlowError):
    """The EcoFlow API responded but reported an application-level error.

    The IoT Open API returns ``{"code": "0", "message": "Success", "data": ...}``
    on success; anything else lands here. Non-2xx HTTP responses that are
    not auth failures also raise this.
    """

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


class EcoFlowDeviceNotFoundError(EcoFlowError):
    """The requested device serial number was not visible to this account."""
