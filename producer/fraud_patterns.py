"""Fraud scenarios injected by the producer.

Each scenario returns (case_id, steps). Each step is (offset_seconds, passenger, overrides):
the producer builds and sends that event `offset_seconds` after the scenario starts.
`overrides` are passed to EventFactory.build (amount, ip_country, route, ...).

These are the patterns your Flink rules will try to catch in Step 4.
"""
import math
import uuid


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    """Great-circle distance between two points, in kilometres."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _case_id() -> str:
    return uuid.uuid4().hex[:8]


def velocity(factory, rng):
    """One card makes 6 bookings within ~2 minutes (stolen card used quickly).

    Rule (Step 4): 5 or more bookings on the same card_id within 2 minutes.
    """
    passenger = factory.random_passenger()
    offsets = sorted(rng.uniform(0, 110) for _ in range(6))
    return _case_id(), [(t, passenger, {}) for t in offsets]


def country_mismatch(factory, rng):
    """A large booking made from a country that is not the passenger's home country.

    Rule (Step 4): ip_country <> passenger.home_country AND amount_usd > 2000
    (needs the enrichment join with the passengers reference data).
    """
    passenger = factory.random_passenger()
    overrides = {
        "ip_country": factory.foreign_country(passenger["home_country"]),
        "amount": rng.uniform(2500, 6000),
    }
    return _case_id(), [(0, passenger, overrides)]


def card_testing(factory, rng):
    """A tiny 'test' charge, then a large booking on the same card a few minutes later.

    Rule (Step 4, MATCH_RECOGNIZE): amount < 10 followed by amount > 1000
    on the same card_id within 5 minutes.
    """
    passenger = factory.random_passenger()
    return _case_id(), [
        (0, passenger, {"amount": rng.uniform(1, 5)}),
        (rng.uniform(30, 180), passenger, {"amount": rng.uniform(1500, 4000)}),
    ]


SCENARIOS = {
    "velocity": velocity,
    "country_mismatch": country_mismatch,
    "card_testing": card_testing,
}
