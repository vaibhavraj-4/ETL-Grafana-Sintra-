"""
Parameter validation.

Karsten's "basic threshold/config adjustments" scope. Starting with 8
parameters most likely to need operational tuning. Adding more later
is a one-line change here + one row in the Grafana form.

Validation runs in two layers:
  1. Per-field: type + range checks via Pydantic Field constraints
  2. Inter-field: ordering rules (green < yellow, etc.) in model_validator

Both layers run on every PATCH. Failure means 422, no file changes.
"""

from typing import Optional
from pydantic import BaseModel, Field, model_validator


class ConfigUpdate(BaseModel):
    """
    Partial-update model for config.yaml. All fields optional — caller
    only supplies the parameters they want to change. Fields NOT supplied
    are left untouched in config.yaml.

    The 8 starting parameters cover:
      - Visibility thresholds (3)
      - Jitter thresholds   (2)
      - Score weights        (3)
    """

    # ─── Visibility thresholds (seconds since last seen) ─────────────────
    visibility_visible_seconds: Optional[int] = Field(
        default=None, ge=10, le=600,
        description="An asset is VISIBLE if last seen within this many seconds.",
    )
    visibility_recently_missing_seconds: Optional[int] = Field(
        default=None, ge=60, le=1800,
        description="RECENTLY_MISSING upper bound (must be > visible, < missing).",
    )
    visibility_missing_seconds: Optional[int] = Field(
        default=None, ge=300, le=7200,
        description="MISSING upper bound. Beyond this the asset is LOST.",
    )

    # ─── Jitter thresholds (mm) ──────────────────────────────────────────
    green_threshold_mm: Optional[int] = Field(
        default=None, ge=5, le=100,
        description="jitter_3d <= this → GREEN. Must be < yellow_threshold_mm.",
    )
    yellow_threshold_mm: Optional[int] = Field(
        default=None, ge=20, le=200,
        description="jitter_3d <= this → YELLOW. Must be > green_threshold_mm.",
    )

    # ─── Score weights (dimensionless) ───────────────────────────────────
    weight_jitter: Optional[float] = Field(
        default=None, ge=0.0, le=10.0,
        description="Score penalty weight per mm of jitter.",
    )
    weight_jump: Optional[float] = Field(
        default=None, ge=0.0, le=50.0,
        description="Score penalty weight per jump >100mm.",
    )
    weight_gap: Optional[float] = Field(
        default=None, ge=0.0, le=10.0,
        description="Score penalty weight per capped second of gap.",
    )

    # ─── Inter-field rules ───────────────────────────────────────────────
    @model_validator(mode="after")
    def _check_orderings(self):
        """
        Ordering rules. Each check needs at least one of the two participants
        to be present in the patch. If both are absent, the check is skipped
        (the on-disk values are already valid and we're not changing them).

        When one side is supplied and the other isn't, we'd have to read the
        current on-disk value to validate. We do that in the route handler
        (config.py) which has access to the live config — the model can't
        reach the filesystem.

        So this validator catches the case where BOTH participants are in
        the same patch and ordered incorrectly. The route handler catches
        the cross-patch case.
        """
        # 1. Visibility ordering: visible < recently_missing < missing
        v = self.visibility_visible_seconds
        r = self.visibility_recently_missing_seconds
        m = self.visibility_missing_seconds

        if v is not None and r is not None and v >= r:
            raise ValueError(
                f"visibility_visible_seconds ({v}) must be < "
                f"visibility_recently_missing_seconds ({r})"
            )
        if r is not None and m is not None and r >= m:
            raise ValueError(
                f"visibility_recently_missing_seconds ({r}) must be < "
                f"visibility_missing_seconds ({m})"
            )
        if v is not None and m is not None and v >= m:
            raise ValueError(
                f"visibility_visible_seconds ({v}) must be < "
                f"visibility_missing_seconds ({m})"
            )

        # 2. Jitter: green < yellow
        g = self.green_threshold_mm
        y = self.yellow_threshold_mm
        if g is not None and y is not None and g >= y:
            raise ValueError(
                f"green_threshold_mm ({g}) must be < yellow_threshold_mm ({y})"
            )

        return self

    def as_updates_dict(self) -> dict:
        """Return only the fields that were actually set (non-None)."""
        return self.model_dump(exclude_none=True)


# ───────────────────────────────────────────────────────────────────────────
# Cross-patch validation (uses on-disk values)
# ───────────────────────────────────────────────────────────────────────────

def validate_against_current(updates: dict, current: dict) -> None:
    """
    Validate ordering rules across the PATCH + the on-disk values.

    Example: patch sets only green_threshold_mm=90, but yellow on disk is 80.
    Pydantic's model_validator can't see yellow's on-disk value, so we re-check
    here using the live config as fallback values.

    Raises ValueError with a clear message on violation.
    """
    def merged(key: str):
        return updates.get(key, current.get(key))

    # Visibility ordering
    v = merged("visibility_visible_seconds")
    r = merged("visibility_recently_missing_seconds")
    m = merged("visibility_missing_seconds")
    if v is not None and r is not None and v >= r:
        raise ValueError(
            f"After update: visibility_visible_seconds ({v}) >= "
            f"visibility_recently_missing_seconds ({r}) — ordering violated"
        )
    if r is not None and m is not None and r >= m:
        raise ValueError(
            f"After update: visibility_recently_missing_seconds ({r}) >= "
            f"visibility_missing_seconds ({m}) — ordering violated"
        )

    # Jitter ordering
    g = merged("green_threshold_mm")
    y = merged("yellow_threshold_mm")
    if g is not None and y is not None and g >= y:
        raise ValueError(
            f"After update: green_threshold_mm ({g}) >= "
            f"yellow_threshold_mm ({y}) — ordering violated"
        )


# The set of keys that are editable through this API. Helps the route
# handler reject any unknown keys with a clear error.
EDITABLE_KEYS = set(ConfigUpdate.model_fields.keys())
