from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping


K8sResource = dict[str, object]


@dataclass(frozen=True)
class ServiceExposure:
    """Provider-level policy for default service publication."""

    service_type: str
    annotations: Mapping[str, str] = field(default_factory=dict)
