import asyncio
import os
import tempfile
import unittest
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import aiofiles

from src.logserver.server import LogServer, main

LOG_SERVER_IP_ADDR = "192.168.0.1"


class TestInit(unittest.TestCase):
    @patch("src.logserver.server.CONSUME_TOPIC", "test_topic")
    @patch("src.logserver.server.ExactlyOnceKafkaProduceHandler")
    @patch("src.logserver.server.SimpleKafkaConsumeHandler")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    def test_valid_init(
        self, mock_clickhouse, mock_kafka_consume_handler, mock_kafka_produce_handler
    ):
        mock_kafka_consume_handler_instance = MagicMock()
        mock_kafka_produce_handler_instance = MagicMock()

        mock_kafka_produce_handler.return_value = mock_kafka_produce_handler_instance
        mock_kafka_consume_handler.return_value = mock_kafka_consume_handler_instance

        sut = LogServer()
        self.assertEqual(mock_kafka_consume_handler_instance, sut.kafka_consume_handler)
        self.assertEqual(mock_kafka_produce_handler_instance, sut.kafka_produce_handler)
        mock_kafka_consume_handler.assert_called_once_with(
            "test_topic", read_committed=True
        )


class TestStart(unittest.IsolatedAsyncioTestCase):
    @patch("src.logserver.server.logger")
    @patch("src.logserver.server.SimpleKafkaConsumeHandler")
    @patch("src.logserver.server.ExactlyOnceKafkaProduceHandler")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    def setUp(
        self,
        mock_clickhouse,
        mock_kafka_produce_handler,
        mock_kafka_consume_handler,
        mock_logger,
    ):
        self.sut = LogServer()

    @patch("src.logserver.server.LogServer.fetch_from_kafka")
    @patch("src.logserver.server.LogServer.fetch_from_file")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    async def test_start(
        self,
        mock_clickhouse,
        mock_fetch_from_file,
        mock_fetch_from_kafka,
    ):
        # Act
        await self.sut.start()

        # Assert
        mock_fetch_from_kafka.assert_called_once()
        mock_fetch_from_file.assert_called_once()

    @patch("src.logserver.server.LogServer.fetch_from_kafka")
    @patch("src.logserver.server.LogServer.fetch_from_file")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    async def test_start_handles_keyboard_interrupt(
        self,
        mock_clickhouse,
        mock_fetch_from_file,
        mock_fetch_from_kafka,
    ):
        # Arrange
        async def mock_gather(*args, **kwargs):
            raise KeyboardInterrupt

        with patch(
            "src.logserver.server.asyncio.gather", side_effect=mock_gather
        ) as mock:
            # Act
            await self.sut.start()

            # Assert
            mock.assert_called_once()
            mock_fetch_from_kafka.assert_called_once()
            mock_fetch_from_file.assert_called_once()


class TestSend(unittest.TestCase):
    @patch("src.logserver.server.PRODUCE_TOPIC", "test_topic")
    @patch("src.logserver.server.ExactlyOnceKafkaProduceHandler")
    @patch("src.logserver.server.SimpleKafkaConsumeHandler")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    def test_send(
        self,
        mock_clickhouse,
        mock_consume_handler,
        mock_produce_handler,
    ):
        # Arrange
        mock_kafka_produce_handler_instance = MagicMock()
        mock_kafka_consume_handler_instance = MagicMock()
        mock_produce_handler.return_value = mock_kafka_produce_handler_instance
        mock_consume_handler.return_value = mock_kafka_consume_handler_instance

        message = "test_message"
        sut = LogServer()

        # Act
        sut.send(uuid.uuid4(), message)

        # Assert
        mock_kafka_produce_handler_instance.produce.assert_called_once_with(
            topic="test_topic",
            data=message,
        )


class TestFetchFromKafka(unittest.IsolatedAsyncioTestCase):
    @patch("src.logserver.server.ExactlyOnceKafkaProduceHandler")
    @patch("src.logserver.server.SimpleKafkaConsumeHandler")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    def setUp(self, mock_clickhouse, mock_kafka_consume, mock_kafka_produce):
        self.receipts = MagicMock()
        self.forwarded = MagicMock()
        mock_clickhouse.side_effect = [self.receipts, self.forwarded]
        self.sut = LogServer()
        self.message = MagicMock()
        self.message.value.return_value = b"value1"
        self.consume = self.sut.kafka_consume_handler.consume_message
        self.produce = self.sut.kafka_produce_handler.produce
        self.sut.kafka_consume_handler.consumer.consumer_group_metadata.return_value = (
            b"group-generation"
        )

    @patch("src.logserver.server.PRODUCE_TOPIC", "to_collector")
    async def test_forwards_kafka_input_with_its_source_offset(self):
        self.consume.side_effect = [self.message, asyncio.CancelledError()]

        with self.assertRaises(asyncio.CancelledError):
            await self.sut.fetch_from_kafka()

        self.produce.assert_called_once_with(
            topic="to_collector",
            data="value1",
            source=(self.message, b"group-generation"),
        )
        receipt = self.receipts.insert.call_args.args[0]
        forwarded = self.forwarded.insert.call_args.args[0]
        self.assertEqual(receipt["message_id"], forwarded["message_id"])
        self.assertEqual(receipt["message_text"], "value1")
        self.assertLessEqual(receipt["timestamp_in"], forwarded["event_timestamp"])

    async def test_failed_forward_stops_before_reading_another_input(self):
        self.consume.return_value = self.message
        self.produce.side_effect = RuntimeError("could not forward")

        with self.assertRaisesRegex(RuntimeError, "could not forward"):
            await self.sut.fetch_from_kafka()

        self.consume.assert_called_once()
        self.receipts.insert.assert_not_called()
        self.forwarded.insert.assert_not_called()


class TestFetchFromFile(unittest.IsolatedAsyncioTestCase):

    @patch("src.logserver.server.ExactlyOnceKafkaProduceHandler")
    @patch("src.logserver.server.SimpleKafkaConsumeHandler")
    @patch("src.logserver.server.PRODUCE_TOPIC", "test_topic")
    @patch("src.logserver.server.LogServer.send")
    @patch("src.logserver.server.logger")
    @patch("src.logserver.server.ClickHouseKafkaSender")
    async def test_fetch_from_file(
        self,
        mock_clickhouse,
        mock_logger,
        mock_send,
        mock_kafka_consume,
        mock_kafka_produce,
    ):
        self.sut = LogServer()

        mock_send_instance = AsyncMock()
        mock_send.return_value = mock_send_instance

        with tempfile.NamedTemporaryFile(
            delete=False, mode="w+", newline=""
        ) as temp_file:
            temp_file_path = temp_file.name
            temp_file.write("Test line 1\n\n  \nTest line 2  \n")
            temp_file.flush()

        try:
            task = asyncio.create_task(self.sut.fetch_from_file(temp_file_path))

            await asyncio.sleep(0.2)

            async with aiofiles.open(temp_file_path, mode="a") as f:
                await f.write("Test line 3\n\n")
                await f.write("Test line 4\n")

            await asyncio.sleep(0.2)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        finally:
            os.remove(temp_file_path)

        self.assertEqual(2, mock_send.call_count)


class TestMain(unittest.TestCase):
    @patch("src.logserver.server.logger")
    @patch("src.logserver.server.LogServer")
    @patch("asyncio.run")
    def test_main(self, mock_asyncio_run, mock_instance, mock_logger):
        # Arrange
        mock_instance_obj = MagicMock()
        mock_instance.return_value = mock_instance_obj

        # Act
        main()

        # Assert
        mock_instance.assert_called_once()
        mock_asyncio_run.assert_called_once_with(mock_instance_obj.start())


if __name__ == "__main__":
    unittest.main()
