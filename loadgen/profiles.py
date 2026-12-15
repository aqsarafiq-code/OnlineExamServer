"""Client network path profiles matching the assignment reference topology."""

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class ClientProfile:
    """Network path characteristics for a simulated student group."""

    name: str
    one_way_delay_ms: float
    jitter_ms: float
    loss_prob: float
    disconnect_prob: float


CAMPUS_PROFILE = ClientProfile(
    name="campus_lab",
    one_way_delay_ms=2.0,
    jitter_ms=0.5,
    loss_prob=0.0,
    disconnect_prob=0.01,
)

HOSTEL_PROFILE = ClientProfile(
    name="hostel_broadband",
    one_way_delay_ms=15.0,
    jitter_ms=3.0,
    loss_prob=0.001,
    disconnect_prob=0.03,
)

MOBILE_PROFILE = ClientProfile(
    name="mobile_data",
    one_way_delay_ms=60.0,
    jitter_ms=20.0,
    loss_prob=0.02,
    disconnect_prob=0.10,
)

UNIFORM_LOCAL_PROFILE = ClientProfile(
    name="local",
    one_way_delay_ms=0.0,
    jitter_ms=0.0,
    loss_prob=0.0,
    disconnect_prob=0.0,
)


def assign_profile(index: int, total: int, heterogeneous: bool = False) -> ClientProfile:
    """Assign 50% campus, 30% hostel, 20% mobile when heterogeneous is enabled."""
    if not heterogeneous:
        return UNIFORM_LOCAL_PROFILE
    ratio = index / max(1, total)
    if ratio < 0.50:
        return CAMPUS_PROFILE
    if ratio < 0.80:
        return HOSTEL_PROFILE
    return MOBILE_PROFILE


def sample_rtt_delay_sec(profile: ClientProfile, rng: random.Random) -> float:
    """Sample software-emulated RTT delay in seconds (for Windows runs without tc netem)."""
    if profile.one_way_delay_ms <= 0:
        return 0.0
    jitter = rng.uniform(-profile.jitter_ms, profile.jitter_ms) if profile.jitter_ms > 0 else 0.0
    rtt_ms = max(0.5, 2.0 * (profile.one_way_delay_ms + jitter))
    return rtt_ms / 1000.0
