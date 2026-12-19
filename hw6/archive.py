import sqlite3
import tempfile
import zipfile
from pathlib import Path
from urllib.parse import unquote, urlparse

from storage import DB, ROOT, catalog


def archive():
    cat = catalog()
    target = Path("silver-gold.zip")
    with tempfile.TemporaryDirectory() as temp, zipfile.ZipFile(
            target, "w", compression=zipfile.ZIP_DEFLATED) as out:
        copy = Path(temp) / DB.name
        with sqlite3.connect(DB) as source, sqlite3.connect(copy) as dest:
            source.backup(dest)
            dest.execute("DELETE FROM iceberg_tables WHERE table_name='bronze'")
            dest.commit()
            dest.execute("VACUUM")
        out.write(copy, "lake/" + DB.name)
        for name in ("silver", "gold"):
            tab = cat.load_table("go." + name)
            folder = Path(unquote(urlparse(tab.location()).path))
            files = [p for p in folder.rglob("*") if p.is_file() and not p.name.startswith(".")]
            print(name, "path=", folder, "files=", len(files), "snapshots=", len(tab.snapshots()))
            for path in sorted(files):
                out.write(path, "lake/" + path.relative_to(ROOT).as_posix())
    print(target, target.stat().st_size, "bytes")


if __name__ == "__main__":
    archive()
