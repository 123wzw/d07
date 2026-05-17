import click
import redis
import time
import sys
import difflib
from io import StringIO
from db_manager import DBManager, json_dumps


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


def highlight_diff(expected: str, actual: str) -> str:
    expected_lines = expected.splitlines(keepends=True)
    actual_lines = actual.splitlines(keepends=True)
    
    diff = list(difflib.unified_diff(
        expected_lines,
        actual_lines,
        fromfile='expected',
        tofile='actual',
        lineterm='',
        n=3
    ))
    
    if not diff:
        return ""
    
    result = []
    for line in diff:
        if line.startswith('---') or line.startswith('+++') or line.startswith('@@'):
            result.append(click.style(line, fg='cyan'))
        elif line.startswith('-'):
            result.append(click.style(line, fg='red', bold=True))
        elif line.startswith('+'):
            result.append(click.style(line, fg='green', bold=True))
        elif line.startswith(' '):
            result.append(line)
        else:
            result.append(line)
    
    return '\n'.join(result)


class TaskReplayer:
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379, 
                 redis_db: int = 0, channel: str = "celery", db_path: str = "tasks.db"):
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, db=redis_db, decode_responses=True)
        self.channel = channel
        self.db_manager = DBManager(db_path)

    def build_celery_message(self, task_name: str, args: list, kwargs: dict) -> str:
        message = {
            "headers": {
                "task": task_name,
                "id": f"replayed_{int(time.time() * 1000000)}",
                "lang": "py",
                "argsrepr": repr(args),
                "kwargsrepr": repr(kwargs)
            },
            "body": [args, kwargs, {}],
            "content-type": "application/json",
            "content-encoding": "utf-8"
        }
        return json_dumps(message)

    def execute_and_capture(self, task_name: str, args: list, kwargs: dict) -> str:
        with OutputCapture() as capture:
            print(f"\n{'='*60}")
            print(f"Executing task: {task_name}")
            print(f"Args: {args}")
            print(f"Kwargs: {kwargs}")
            print("Simulating work... Done!")
            print(f"{'='*60}\n")
        return capture.captured_output

    def replay(self, speed: float = 1.0, diff_mode: bool = False):
        tasks = self.db_manager.get_all_tasks()
        if not tasks:
            click.echo("No tasks found in database.")
            return

        mode_str = " (Diff Mode)" if diff_mode else ""
        click.echo(f"Replaying {len(tasks)} tasks at {speed}x speed{mode_str}...")
        
        passed = 0
        failed = 0
        last_timestamp = None
        
        for i, task in enumerate(tasks, 1):
            if last_timestamp is not None:
                interval = task['timestamp'] - last_timestamp
                adjusted_interval = interval / speed
                if adjusted_interval > 0:
                    time.sleep(adjusted_interval)
            
            message = self.build_celery_message(
                task_name=task['task_name'],
                args=task['args'],
                kwargs=task['kwargs']
            )
            self.redis_client.publish(self.channel, message)
            
            click.echo(f"\n[{i}/{len(tasks)}] Replayed: {task['task_name']}")
            click.echo(f"  Args: {task['args']}")
            click.echo(f"  Kwargs: {task['kwargs']}")
            
            if diff_mode:
                actual_stdout = self.execute_and_capture(
                    task['task_name'],
                    task['args'],
                    task['kwargs']
                )
                expected_stdout = task.get('expected_stdout', '')
                
                diff_result = highlight_diff(expected_stdout, actual_stdout)
                
                if diff_result:
                    click.echo(click.style("  ❌ Output DIFF FOUND!", fg='red', bold=True))
                    click.echo(click.style("  Diff Details:", fg='yellow'))
                    click.echo(diff_result)
                    failed += 1
                else:
                    click.echo(click.style("  ✓ Output matches expected", fg='green'))
                    passed += 1
            
            last_timestamp = task['timestamp']
        
        click.echo(f"\n{'='*60}")
        if diff_mode:
            click.echo(f"Diff Check Summary:")
            click.echo(f"  Passed: {click.style(str(passed), fg='green')}")
            click.echo(f"  Failed: {click.style(str(failed), fg='red' if failed > 0 else 'green')}")
        click.echo("Replay completed!")


@click.group()
def cli():
    pass


@cli.command()
@click.option("--speed", default=1.0, type=float, help="Replay speed multiplier")
@click.option("--diff", is_flag=True, help="Enable diff comparison mode")
@click.option("--host", default="localhost", help="Redis host")
@click.option("--port", type=int, default=6379, help="Redis port")
@click.option("--db", type=int, default=0, help="Redis DB number")
@click.option("--channel", default="celery", help="Redis channel to publish to")
@click.option("--db-path", default="tasks.db", help="SQLite database path")
def replay(speed, diff, host, port, db, channel, db_path):
    replayer = TaskReplayer(
        redis_host=host,
        redis_port=port,
        redis_db=db,
        channel=channel,
        db_path=db_path
    )
    replayer.replay(speed, diff_mode=diff)


@cli.command()
@click.option("--db-path", default="tasks.db", help="SQLite database path")
def status(db_path):
    db = DBManager(db_path)
    count = db.get_task_count()
    click.echo(f"Total tasks recorded: {count}")


@cli.command()
@click.option("--db-path", default="tasks.db", help="SQLite database path")
@click.confirmation_option(prompt="Are you sure you want to clear all recorded tasks?")
def clear(db_path):
    db = DBManager(db_path)
    db.clear_tasks()
    click.echo("All tasks cleared.")


if __name__ == "__main__":
    cli()
