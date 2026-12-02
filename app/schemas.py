"""Pydantic request models for the prefetch API."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class SeekRequest(BaseModel):
    block: int = Field(
        ...,
        ge=0,
        description="Target block index (0-based, 4 KiB per block). "
        "May equal block_count to move the pointer to EOF.",
    )


class PauseRequest(BaseModel):
    block: Optional[int] = Field(
        default=None,
        ge=0,
        description="Optional exact block index whose prefetch should be "
        "paused. Omit to pause the next prefetch block read that starts.",
    )


class WaitIdleRequest(BaseModel):
    timeout: float = Field(default=5.0, ge=0.0, le=60.0)
    include_orphans: bool = Field(
        default=False,
        description="Also wait for abandoned out-of-range reads to finish "
        "and have their late results discarded.",
    )


class FaultArmRequest(BaseModel):
    block: int = Field(
        ...,
        ge=0,
        description="Block index (0-based) whose next read attempts should "
        "be injected with a simulated short-read failure.",
    )
    fail_times: int = Field(
        default=1,
        ge=0,
        le=100,
        description="Number of read attempts of this block that fail with "
        "a short read before reads succeed again (disk recovery).",
    )
    hold: bool = Field(
        default=False,
        description="Also block the next read of this block until "
        "POST /v1/control/faults/release, so concurrent next requests "
        "coalesce onto one in-flight retry.",
    )
    hold_timeout: float = Field(
        default=30.0,
        ge=0.0,
        le=300.0,
        description="Safety timeout (seconds) for the fault hold; the held "
        "read proceeds (and may fail) even if release is forgotten.",
    )


class FaultReleaseRequest(BaseModel):
    block: Optional[int] = Field(
        default=None,
        ge=0,
        description="Release only the held read of this block; omit to "
        "release every held fault read and cancel pending holds.",
    )
