import json

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer  # type: ignore

from settings import settings


class KafkaClient:
    def __init__(self):
        self.producer = None
        self.consumer = None

    async def start_producer(self):
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
        )
        await self.producer.start()

    async def start_consumer(self):
        self.consumer = AIOKafkaConsumer(
            settings.KAFKA_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id=settings.KAFKA_CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        await self.consumer.start()

    async def send(self, topic: str, job: dict):
        await self.producer.send_and_wait(topic, json.dumps(job).encode("utf-8"))


kafka_client = KafkaClient()
