import sqlite3
import json
from datetime import datetime
from typing import List, Dict, Optional


class DateTimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime):
            return {"__type__": "datetime", "value": obj.isoformat()}
        return super().default(obj)


class DateTimeDecoder(json.JSONDecoder):
    def __init__(self, *args, **kwargs):
        super().__init__(object_hook=self.object_hook, *args, **kwargs)
    
    def object_hook(self, dct):
        if dct.get("__type__") == "datetime":
            return datetime.fromisoformat(dct["value"])
        return dct


def json_dumps(obj):
    return json.dumps(obj, cls=DateTimeEncoder)


def json_loads(s):
    return json.loads(s, cls=DateTimeDecoder)


class DBManager:
    def __init__(self, db_path: str = "tasks.db"):
        self.db_path = db_path
        self.init_db()

    def get_connection(self):
        return sqlite3.connect(self.db_path)

    def init_db(self):
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL NOT NULL,
                task_name TEXT NOT NULL,
                args TEXT NOT NULL,
                kwargs TEXT NOT NULL,
                expected_stdout TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        try:
            cursor.execute('ALTER TABLE tasks ADD COLUMN expected_stdout TEXT DEFAULT ""')
        except sqlite3.OperationalError:
            pass
        conn.commit()
        conn.close()

    def save_task(self, timestamp: float, task_name: str, args: tuple, kwargs: dict, expected_stdout: str = ""):
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO tasks (timestamp, task_name, args, kwargs, expected_stdout)
            VALUES (?, ?, ?, ?, ?)
        ''', (timestamp, task_name, json_dumps(args), json_dumps(kwargs), expected_stdout))
        task_id = cursor.lastrowid
        conn.commit()
        conn.close()
        return task_id

    def update_task_stdout(self, task_id: int, expected_stdout: str):
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE tasks SET expected_stdout = ? WHERE id = ?
        ''', (expected_stdout, task_id))
        conn.commit()
        conn.close()

    def get_all_tasks(self) -> List[Dict]:
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('''
            SELECT id, timestamp, task_name, args, kwargs, expected_stdout FROM tasks ORDER BY timestamp ASC
        ''')
        rows = cursor.fetchall()
        conn.close()

        tasks = []
        for row in rows:
            tasks.append({
                'id': row[0],
                'timestamp': row[1],
                'task_name': row[2],
                'args': json_loads(row[3]),
                'kwargs': json_loads(row[4]),
                'expected_stdout': row[5]
            })
        return tasks

    def clear_tasks(self):
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('DELETE FROM tasks')
        conn.commit()
        conn.close()

    def get_task_count(self) -> int:
        conn = self.get_connection()
        cursor = conn.cursor()
        cursor.execute('SELECT COUNT(*) FROM tasks')
        count = cursor.fetchone()[0]
        conn.close()
        return count
