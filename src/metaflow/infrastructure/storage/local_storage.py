
import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any

from metaflow.infrastructure.storage.base import BaseStorage


class LocalStorage(BaseStorage):

    def __init__(self, root_path: str = "data/landing"):
        self.root_path = Path(root_path).resolve()
        self.root_path.mkdir(parents=True, exist_ok=True)

    def _resolve(self, key: str) -> Path:
        path = (self.root_path / key).resolve()

        if not path.is_relative_to(self.root_path):
            raise ValueError("Storage path escapes root directory")

        return path

    def publish_file(
        self,
        source: Path,
        destination: str,
    ) -> str:

        source = Path(source)

        if not source.is_file():
            raise FileNotFoundError(source)

        target = self._resolve(destination)
        target.parent.mkdir(parents=True, exist_ok=True)

        if target.exists():
            raise FileExistsError(target)

        fd, temp_name = tempfile.mkstemp(
            dir=target.parent,
            suffix=".tmp",
        )
        os.close(fd)

        try:
            shutil.copyfile(source, temp_name)
            os.replace(temp_name, target)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)

        return target.relative_to(self.root_path).as_posix()

    def publish_json(
        self,
        data: dict[str, Any],
        destination: str,
    ) -> str:

        target = self._resolve(destination)
        target.parent.mkdir(parents=True, exist_ok=True)

        if target.exists():
            raise FileExistsError(target)

        fd, temp_name = tempfile.mkstemp(
            dir=target.parent,
            suffix=".tmp",
            text=True,
        )

        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                json.dump(data, file, indent=2)

            os.replace(temp_name, target)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)

        return target.relative_to(self.root_path).as_posix()

    def read_file(self, path: str) -> bytes:
        return self._resolve(path).read_bytes()

    def exists(self, path: str) -> bool:
        return self._resolve(path).exists()

    def list_files(self, prefix: str) -> list[str]:
        directory = self._resolve(prefix)

        if not directory.exists():
            return []

        return [
            file.relative_to(self.root_path).as_posix()
            for file in directory.rglob("*")
            if file.is_file()
        ]