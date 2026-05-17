import redis
import json
import time
import argparse
from db_manager import json_loads


class MockWorker:
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379, 
                 redis_db: int = 0, channel: str = "celery"):
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, db=redis_db, decode_responses=True)
        self.pubsub = self.redis_client.pubsub()
        self.channel = channel
        print(f"Mock Worker initialized, listening on channel: {channel}")

    def parse_celery_message(self, message: str) -> dict:
        try:
            data = json_loads(message)
            headers = data.get("headers", {})
            task_name = headers.get("task", "unknown_task")
            args = data.get("body", [[], {}, {}])[0] or []
            kwargs = data.get("body", [[], {}, {}])[1] or {}
            return {
                "task_name": task_name,
                "args": args,
                "kwargs": kwargs
            }
        except json.JSONDecodeError:
            return None
        except Exception as e:
            print(f"Error parsing message: {e}")
            return None

    def execute_task(self, task_name: str, args: list, kwargs: dict):
        print(f"\n{'='*60}")
        print(f"Executing task: {task_name}")
        print(f"Args: {args}")
        print(f"Kwargs: {kwargs}")
        print("Simulating work... Done!")
        print(f"{'='*60}\n")

    def message_handler(self, message):
        if message["type"] == "message":
            data = message["data"]
            
            parsed = self.parse_celery_message(data)
            if parsed:
                self.execute_task(
                    task_name=parsed["task_name"],
                    args=parsed["args"],
                    kwargs=parsed["kwargs"]
                )
            else:
                print(f"Received non-task message, raw data: {data[:100]}...")

    def start(self):
        self.pubsub.subscribe(**{self.channel: self.message_handler})
        print(f"Mock Worker started. Press Ctrl+C to stop...")
        try:
            for message in self.pubsub.listen():
                pass
        except KeyboardInterrupt:
            print("\nStopping Mock Worker...")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mock Celery Worker")
    parser.add_argument("--host", default="localhost", help="Redis host")
    parser.add_argument("--port", type=int, default=6379, help="Redis port")
    parser.add_argument("--db", type=int, default=0, help="Redis DB number")
    parser.add_argument("--channel", default="celery", help="Redis channel to listen to")
    
    args = parser.parse_args()
    
    worker = MockWorker(
        redis_host=args.host,
        redis_port=args.port,
        redis_db=args.db,
        channel=args.channel
    )
    worker.start()
