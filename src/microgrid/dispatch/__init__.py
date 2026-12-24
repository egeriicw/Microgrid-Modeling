"""Operating-strategy models. `OptimalBattery` is a perfect-foresight, bill-minimising storage dispatch."""
from microgrid.dispatch.battery_lp import OptimalBattery, solve_battery

__all__ = ["OptimalBattery", "solve_battery"]
