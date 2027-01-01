from __future__ import annotations

from .machine import Machine, State


def line_states(
    machines: tuple[Machine, ...],
    forced_stops: set[str] | None = None,
) -> dict[str, str]:
    forced_stops = forced_stops or set()
    intrinsic = [
        State.STOP.value if machine.machine_id in forced_stops else machine.state.value for machine in machines
    ]
    unavailable = [state != State.RUN.value for state in intrinsic]
    states: dict[str, str] = {}
    for index, machine in enumerate(machines):
        state = intrinsic[index]
        if state == State.RUN.value:
            if any(unavailable[:index]):
                state = "STARVED"
            elif any(unavailable[index + 1 :]):
                state = "BLOCKED"
        states[machine.machine_id] = state
    return states
