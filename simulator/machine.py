from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class State(str, Enum):
    RUN = "RUN"
    STOP = "STOP"
    SETUP = "SETUP"


@dataclass
class Machine:
    machine_id: str
    ideal_cycle_sec: float
    state: State = field(default=State.RUN, init=False)
    reason_code: str | None = field(default=None, init=False)
    resume_at: float | None = field(default=None, init=False)

    def stop(self, now: float, duration_sec: float, reason_code: str) -> None:
        if not reason_code:
            raise ValueError("STOP requires a reason code")
        self._pause(State.STOP, now, duration_sec, reason_code)

    def start_setup(self, now: float, duration_sec: float) -> None:
        self._pause(State.SETUP, now, duration_sec, None)

    def _pause(
        self,
        state: State,
        now: float,
        duration_sec: float,
        reason_code: str | None,
    ) -> None:
        if self.state != state.RUN:
            raise ValueError(f"{self.machine_id} is already stopped or in setup")
        if duration_sec <= 0:
            raise ValueError("Duration must be positive")
        self.state = state
        self.reason_code = reason_code
        self.resume_at = now + duration_sec

    def advance(self, now: float) -> None:
        if self.resume_at is not None and now >= self.resume_at:
            self.state = State.RUN
            self.reason_code = None
            self.resume_at = None


if __name__ == "__main__":
    machines = (Machine("M1", 5.0), Machine("M2", 6.0), Machine("M3", 5.0))
    for machine in machines:
        assert machine.state == State.RUN
        machine.stop(now=10.0, duration_sec=5.0, reason_code="TEST_FAULT")
        machine.advance(now=14.9)
        assert (machine.state, machine.reason_code) == (State.STOP, "TEST_FAULT")
        machine.advance(now=15.0)
        assert (machine.state, machine.reason_code) == (State.RUN, None)

        machine.start_setup(now=20.0, duration_sec=3.0)
        machine.advance(now=22.9)
        assert (machine.state, machine.reason_code) == (State.SETUP, None)
        machine.advance(now=23.0)
        assert (machine.state, machine.reason_code) == (State.RUN, None)
        print(f"{machine.machine_id}: STOP と SETUP からの復帰を確認")
