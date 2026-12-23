import asyncio
import datetime
import os
import sys
import uuid

import aiofiles

sys.path.append(os.getcwd())
from src.base.kafka_handler import (
    SimpleKafkaConsumeHandler,
    ExactlyOnceKafkaProduceHandler,
)
from src.base.clickhouse_kafka_sender import ClickHouseKafkaSender
from src.base.utils import setup_config
from src.base.log_config import get_logger

module_name = "log_storage.logserver"
logger = get_logger(module_name)

config = setup_config()
CONSUME_TOPIC = config["environment"]["kafka_topics"]["pipeline"]["logserver_in"]
PRODUCE_TOPIC = config["environment"]["kafka_topics"]["pipeline"][
    "logserver_to_collector"
]
READ_FROM_FILE = config["pipeline"]["log_storage"]["logserver"]["input_file"]
KAFKA_BROKERS = ",".join(
    [
        f"{broker['hostname']}:{broker['port']}"
        for broker in config["environment"]["kafka_brokers"]
    ]
)


class LogServer:
    """Main component of the Log Storage stage to enter data into the pipeline

    Receives and sends single log lines. Simultaneously, listens for messages via Kafka and reads
    newly added lines from an input file. Sends every log line to a Kafka topic under which it is obtained by
    the next stage.
    """

    def __init__(self) -> None:
        self.kafka_consume_handler = SimpleKafkaConsumeHandler(
            CONSUME_TOPIC, read_committed=True
        )
        self.kafka_produce_handler = ExactlyOnceKafkaProduceHandler()

        # databases
        self.server_logs = ClickHouseKafkaSender("server_logs")
        self.server_logs_timestamps = ClickHouseKafkaSender("server_logs_timestamps")

    async def start(self) -> None:
        """Starts the tasks to both fetch messages from Kafka and read them from the input file."""
        logger.info(
            "LogServer started:\n"
            f"    ⤷  receiving on Kafka topic '{CONSUME_TOPIC}'\n"
            f"    ⤷  receiving from input file '{READ_FROM_FILE}'\n"
            f"    ⤷  sending on Kafka topic '{PRODUCE_TOPIC}'"
        )

        task_fetch_kafka = asyncio.Task(self.fetch_from_kafka())
        task_fetch_file = asyncio.Task(self.fetch_from_file())

        try:
            task = asyncio.gather(
                task_fetch_kafka,
                task_fetch_file,
            )
            await task
        except KeyboardInterrupt:
            task_fetch_kafka.cancel()
            task_fetch_file.cancel()

            logger.info("LogServer stopped.")

    def send(self, message_id: uuid.UUID, message: str) -> None:
        """Sends a message using Kafka.

        Logs the time of sending the message to Kafka as a "timestamp_out" event.

        Args:
            message_id (uuid.UUID): UUID of the message to be sent.
            message (str): Message to be sent.
        """
        self.kafka_produce_handler.produce(topic=PRODUCE_TOPIC, data=message)
        self._record_forwarded(message_id, message, datetime.datetime.now())

    def _record_forwarded(
        self, message_id: uuid.UUID, message: str, forwarded_at: datetime.datetime
    ) -> None:
        logger.debug(f"Sent: '{message}'")

        self.server_logs_timestamps.insert(
            dict(
                message_id=message_id,
                event="timestamp_out",
                event_timestamp=forwarded_at,
            )
        )

    async def fetch_from_kafka(self) -> None:
        """Fetches data from the configured Kafka topic in a loop.

        Forward each message and its consumed offset in one Kafka transaction.
        Record receipt and forwarding timestamps after that transaction succeeds.
        """
        loop = asyncio.get_running_loop()

        while True:
            message = await loop.run_in_executor(
                None, self.kafka_consume_handler.consume_message
            )
            received_at = datetime.datetime.now()
            value = (message.value() or b"").decode("utf-8")
            logger.debug(f"From Kafka: '{value}'")

            group_metadata = (
                self.kafka_consume_handler.consumer.consumer_group_metadata()
            )
            self.kafka_produce_handler.produce(
                topic=PRODUCE_TOPIC, data=value, source=(message, group_metadata)
            )
            forwarded_at = datetime.datetime.now()
            message_id = uuid.uuid4()
            self.server_logs.insert(
                dict(
                    message_id=message_id,
                    timestamp_in=received_at,
                    message_text=value,
                )
            )
            self._record_forwarded(message_id, value, forwarded_at)

    async def fetch_from_file(self, file: str = READ_FROM_FILE) -> None:
        """Starts a loop to continuously check for new lines at the end of the input file and sends them.

        Checks are done every 0.1 seconds. If one or multiple new lines are found, any empty lines are removed
        and the remaining lines are sent individually. For each fetched log line, the unprocessed log line string
        including its timestamp ("timestamp_in") is logged.

        Args:
            file (str): Filename of the file to be read.
                        Default: File configured in `config.yaml` (``pipeline.log_storage.logserver.input_file``)
        """
        async with aiofiles.open(file, mode="r") as file:
            await file.seek(0, 2)  # jump to end of file

            while True:
                lines = await file.readlines()

                if not lines:
                    await asyncio.sleep(0.1)
                    continue

                for line in lines:
                    cleaned_line = line.strip()  # remove empty lines

                    if not cleaned_line:
                        continue

                    logger.debug(f"From file: '{cleaned_line}'")

                    message_id = uuid.uuid4()
                    self.server_logs.insert(
                        dict(
                            message_id=message_id,
                            timestamp_in=datetime.datetime.now(),
                            message_text=cleaned_line,
                        )
                    )

                    self.send(message_id, cleaned_line)


def main() -> None:
    """Creates the :class:`LogServer` instance and starts it."""
    server_instance = LogServer()
    asyncio.run(server_instance.start())


if __name__ == "__main__":  # pragma: no cover
    main()
