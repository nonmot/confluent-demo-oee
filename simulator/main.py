import logging
import os
import time

from .events import HEARTBEAT, EventPublisher, heartbeat
from .line import line_states
from .machine import Machine

logger = logging.getLogger(__name__)


def main() -> None:
    line_id = "L1"
    machines = (Machine("M1", 5.0), Machine("M2", 6.0), Machine("M3", 5.0))
    publisher = EventPublisher(
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
    )

    next_heatbeat = time.monotonic()

    try:
        while True:
            now = time.monotonic()
            for machine in machines:
                machine.advance(now)
            states = line_states(machines)

            if now >= next_heatbeat:
                for machine in machines:
                    event = heartbeat(line_id, machine, states[machine.machine_id])
                    publisher.send(HEARTBEAT, event)
                next_heatbeat += int(now - next_heatbeat) + 1

            publisher.producer.poll(0)
            time.sleep(0.05)
    except KeyboardInterrupt:
        logger.info("Stopping simulator")
    finally:
        remaining = publisher.producer.flush(5)
        if remaining:
            logger.error("%d Kafka messages were not delivered", remaining)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
