import redis
import json
import time
import sys
import argparse
from io import StringIO
from db_manager import DBManager, json_loads


class OutputCapture:
    def __init__(self):
        self.captured_output = ""
    
    def __enter__(self):
        self._stdout = sys.stdout
        self._stringio = StringIO()
        sys.stdout = self._stringio
        return self
    
    def __exit__(self, *args):
        self.captured_output = self._stringio.getvalue()
        sys.stdout = self._stdout


def capture_task_output(task_name: str, args: list, kwargs: dict) -> str:
    with OutputCapture() as capture:
        print(f"\n{'='*60}")
        print(f"Executing task: {task_name}")
        print(f"Args: {args}")
        print(f"Kwargs: {kwargs}")
        print("Simulating work... Done!")
        print(f"{'='*60}\n")
    return capture.captured_output


class RedisRecorder:
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379, 
                 redis_db: int = 0, channel: str = "celery", db_path: str = "tasks.db"):
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, db=redis_db, decode_responses=True)
        self.pubsub = self.redis_client.pubsub()
        self.channel = channel
        self.db_manager = DBManager(db_path)
        print(f"Recorder initialized, listening on channel: {channel}")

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

    def message_handler(self, message):
        if message["type"] == "message":
            channel = message["channel"]
            data = message["data"]
            timestamp = time.time()
            
            parsed = self.parse_celery_message(data)
            if parsed:
                expected_stdout = capture_task_output(
                    parsed["task_name"],
                    parsed["args"],
                    parsed["kwargs"]
                )
                self.db_manager.save_task(
                    timestamp=timestamp,
                    task_name=parsed["task_name"],
                    args=tuple(parsed["args"]),
                    kwargs=parsed["kwargs"],
                    expected_stdout=expected_stdout
                )
                print(f"[{timestamp:.2f}] Recorded task: {parsed['task_name']}")
                print(f"  Args: {parsed['args']}")
                print(f"  Kwargs: {parsed['kwargs']}")
                print(f"  Captured stdout: {len(expected_stdout)} chars")
            else:
                print(f"Received non-task message on {channel}")

    def start(self):
        self.pubsub.subscribe(**{self.channel: self.message_handler})
        print(f"Started recording. Press Ctrl+C to stop...")
        try:
            for message in self.pubsub.listen():
                pass
        except KeyboardInterrupt:
            print("\nStopping recorder...")
            count = self.db_manager.get_task_count()
            print(f"Total tasks recorded: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Redis Celery Task Recorder")
    parser.add_argument("--host", default="localhost", help="Redis host")
    parser.add_argument("--port", type=int, default=6379, help="Redis port")
    parser.add_argument("--db", type=int, default=0, help="Redis DB number")
    parser.add_argument("--channel", default="celery", help="Redis channel to listen to")
    parser.add_argument("--db-path", default="tasks.db", help="SQLite database path")
    
    args = parser.parse_args()
    
    recorder = RedisRecorder(
        redis_host=args.host,
        redis_port=args.port,
        redis_db=args.db,
        channel=args.channel,
        db_path=args.db_path
    )
    recorder.start()
