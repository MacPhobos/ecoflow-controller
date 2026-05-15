"""ecoflow_delta — read-only telemetry collector for the EcoFlow DELTA 3 Plus.

The public API is intentionally small. Most consumers will use the CLI
entry point ``ecoflow`` (see :mod:`ecoflow_delta.cli`); the modules
re-exported here are for programmatic use.
"""

from __future__ import annotations

from .client import EcoFlowClient
from .config import Settings
from .errors import (
    EcoFlowAPIError,
    EcoFlowAuthError,
    EcoFlowConfigError,
    EcoFlowDeviceNotFoundError,
    EcoFlowError,
)
from .models import DeltaStatus, EcoFlowDevice, normalize_status

__all__ = [
    "DeltaStatus",
    "EcoFlowAPIError",
    "EcoFlowAuthError",
    "EcoFlowClient",
    "EcoFlowConfigError",
    "EcoFlowDevice",
    "EcoFlowDeviceNotFoundError",
    "EcoFlowError",
    "Settings",
    "normalize_status",
]

__version__ = "0.1.0"
