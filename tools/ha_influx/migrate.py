"""Compatibility imports for the Home Assistant migration command."""

from ..influx.migrate import migrate, v1, v2

__all__ = ["migrate", "v1", "v2"]
