import io
import runpy
import sys
import types
import unittest
from pathlib import Path

from botocore.response import StreamingBody

hw3 = types.ModuleType("hw3")
hw3.mapper = runpy.run_path(str(Path(__file__).parent.parent / "hw3/02_mapreduce.py"))["mapper"]
sys.modules["hw3"] = hw3
if sys.platform == "win32":
    # Only the Linux container calls getrusage() in main().
    sys.modules["resource"] = types.ModuleType("resource")
from worker import records


class Object:
    def __init__(self, value):
        self.value = value

    def get_object(self, **args):
        lo, hi = map(int, args["Range"].split("=")[1].split("-"))
        raw = self.value[lo:hi + 1]
        return {"Body": StreamingBody(io.BytesIO(raw), len(raw))}


class Boundaries(unittest.TestCase):
    def test_splits(self):
        for raw in [b"", "А\nБ\nВ".encode(), "abc\r\nд\r\n".encode(),
                    b"x" * 65535 + b"\r\nz\n", b"no newline"]:
            for count in (1, 2, 4, 17):
                n = len(raw)
                lines = [line for i in range(count) for line in
                         records(Object(raw), n, "etag", n*i//count, n*(i+1)//count)]
                self.assertEqual(lines, raw.splitlines(True))


if __name__ == "__main__":
    unittest.main()
