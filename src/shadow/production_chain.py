"""Which production chains exist, and the one calendar each of them is bound to."""

from __future__ import annotations

from shadow.fuse_adapter import PINNED_CSA22_V2_DIGEST

PRODUCTION_CONFIG_SCHEMA_VERSION = "sh2-production-scheduler-v2"
PRODUCTION_CONFIG_CHAIN_ID = "prod-sh2-v2"
# A calendar covers one year and its digest is part of the chain identity, so each chain has one calendar.
PRODUCTION_CHAIN_CALENDARS = {
    PRODUCTION_CONFIG_CHAIN_ID: ("csa22-v2", PINNED_CSA22_V2_DIGEST),
    "prod-sh2-v3": ("csa22-v3", "416f8eff74a1962b4432e90f10f50da043e7e54a18ce30c3d79f26a5ea268654"),
}


class DrillOnlyViolationError(RuntimeError):
    """Raised if scheduler configuration or call attempts production / CLK-01 execution."""


class ProductionConfigIdentityError(DrillOnlyViolationError, ValueError):
    """Raised when a production config is not the validated v2 schema/chain pair."""


class CalendarCoverageError(ValueError):
    """Raised when requested session/window exceeds configured calendar spec coverage."""


def require_production_identity(schema_version: object, chain_id: object) -> None:
    """Fail closed unless a production config uses the validated v2 schema and a known chain."""
    if (
        schema_version != PRODUCTION_CONFIG_SCHEMA_VERSION
        or not isinstance(chain_id, str)
        or chain_id not in PRODUCTION_CHAIN_CALENDARS
    ):
        raise ProductionConfigIdentityError(
            "unsupported_production_config_identity:"
            f"schema_version={schema_version!r},chain_id={chain_id!r};"
            f"required schema_version={PRODUCTION_CONFIG_SCHEMA_VERSION!r},"
            f"chain_id in {sorted(PRODUCTION_CHAIN_CALENDARS)!r}"
        )


def require_chain_calendar(chain_id: object, calendar_version: object, calendar_spec_digest: object) -> None:
    """Call after the identity check, which guarantees a known chain."""
    pinned = PRODUCTION_CHAIN_CALENDARS[str(chain_id)]
    if (calendar_version, calendar_spec_digest) != pinned:
        raise CalendarCoverageError(
            f"Production chain {chain_id!r} must pin calendar_version={pinned[0]!r} and its spec_digest"
        )
