"""Minimal in-memory filesystem for the FTP harvester tests.

Replaces `fs.memoryfs.MemoryFS` from PyFilesystem2, which is unmaintained and
cannot be imported with setuptools >= 81 (it needs `pkg_resources`). Only the
methods the tests use are implemented, with the same signatures.
"""

import posixpath
from datetime import datetime, timezone


def _utcnow():
    return datetime.now(timezone.utc)


def _to_utc(value):
    # PyFilesystem2 treats naive datetimes as UTC
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


class _File:
    def __init__(self, content):
        self.content = content
        self.modified = _utcnow()


class MemoryFS:
    def __init__(self):
        self._dirs = {"/": []}
        self._files = {}

    @staticmethod
    def _normalize(path):
        return posixpath.normpath(posixpath.join("/", path))

    def _parent(self, path):
        parent = posixpath.dirname(path)
        if parent not in self._dirs:
            raise FileNotFoundError(parent)
        return self._dirs[parent]

    def makedir(self, path):
        path = self._normalize(path)
        if path in self._dirs or path in self._files:
            raise FileExistsError(path)
        self._parent(path).append(posixpath.basename(path))
        self._dirs[path] = []

    def writebytes(self, path, contents):
        path = self._normalize(path)
        if path in self._dirs:
            raise IsADirectoryError(path)
        if path not in self._files:
            self._parent(path).append(posixpath.basename(path))
        self._files[path] = _File(bytes(contents))

    def writetext(self, path, contents, encoding="utf-8"):
        self.writebytes(path, contents.encode(encoding))

    def writefile(self, path, file):
        self.writebytes(path, file.read())

    def readbytes(self, path):
        return self._files[self._normalize(path)].content

    def listdir(self, path):
        return list(self._dirs[self._normalize(path)])

    def settimes(self, path, accessed=None, modified=None):
        f = self._files[self._normalize(path)]
        if modified is not None:
            f.modified = _to_utc(modified)

    def getmodified(self, path):
        return self._files[self._normalize(path)].modified
