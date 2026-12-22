"""The three business days the generator produces."""

from warranty_lakehouse.generator.defects import (
    inject_cap_breach,
    inject_history_defects,
    inject_second_day_defects,
)
from warranty_lakehouse.generator.model import Batch
from warranty_lakehouse.generator.simulation import BATCH_DATES, Simulation

DEFAULT_SEED = 42


def simulate(seed: int = DEFAULT_SEED) -> list[Batch]:
    """Run the simulation and return its batches in order.

    Batch 1 is the full history. Batch 2 is a normal day of changes. Batch 3 is a day whose
    data breaks a critical business rule, to show the quality gate stopping a run.
    """
    first, second, third = BATCH_DATES
    sim = Simulation(seed)

    sim.build_history(first)
    inject_history_defects(sim)
    batches = [sim.close_batch(1, first)]

    sim.run_day(second, new_cases=25, advances=40)
    sim.drift(second)
    inject_second_day_defects(sim, second)
    batches.append(sim.close_batch(2, second))

    sim.run_day(third, new_cases=8, advances=12)
    inject_cap_breach(sim, third)
    batches.append(sim.close_batch(3, third))
    return batches
