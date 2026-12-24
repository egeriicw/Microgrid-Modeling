"""Operating-strategy models. `OptimalBattery` is a perfect-foresight, bill-minimising storage dispatch."""

from microgrid.dispatch.battery_lp import CAVEAT, MAX_INTERVALS, BatteryDispatch, OptimalBattery, solve_battery

__all__ = ["CAVEAT", "MAX_INTERVALS", "BatteryDispatch", "OptimalBattery", "solve_battery"]
