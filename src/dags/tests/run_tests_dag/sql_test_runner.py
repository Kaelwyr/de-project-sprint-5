import os
from logging import Logger
from pathlib import Path

from lib import PgConnect


class SqlTestRunner:
    def __init__(self, pg: PgConnect, log: Logger) -> None:
        self._db = pg
        self.log = log

    def run_tests(self, path_to_scripts: str) -> None:
        files = [
            f for f in os.listdir(path_to_scripts)
            if f.lower().endswith(".sql")
        ]
        file_paths = [Path(path_to_scripts, f) for f in files]
        file_paths.sort(key=lambda x: x.name)

        self.log.info(f"Found {len(file_paths)} files to run.")

        for i, fp in enumerate(file_paths, start=1):
            self.log.info(f"Iteration {i}. Applying file {fp.name}")
            script = fp.read_text(encoding="utf-8")

            with self._db.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(script)

            self.log.info(f"Iteration {i}. File {fp.name} executed successfully.")