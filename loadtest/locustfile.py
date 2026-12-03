import random
import time

from locust import FastHttpUser, constant_throughput, task

DEVICES = 500


class IoTDevice(FastHttpUser):
    wait_time = constant_throughput(5)

    @task(95)
    def ingest(self):
        cpu = random.gauss(50, 4)
        if random.random() < 0.03:
            cpu = random.choice([random.uniform(85, 98), random.uniform(5, 15)])
        cpu = min(max(cpu, 0), 100)
        self.client.post(
            "/ingest",
            json={
                "device_id": f"dev-{random.randint(1, DEVICES)}",
                "timestamp": int(time.time()),
                "cpu": round(cpu, 2),
                "rps": round(random.gauss(120, 15), 2),
            },
            name="/ingest",
        )

    @task(5)
    def analyze(self):
        self.client.get("/analyze", name="/analyze")