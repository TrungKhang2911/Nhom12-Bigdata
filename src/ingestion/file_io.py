"""Atomic local publication with bounded retry for Windows sharing/access conflicts."""
import json
import logging
from pathlib import Path
import time
import uuid

LOG = logging.getLogger(__name__)

def replace_with_retry(source, destination, *, attempts=12):
    source, destination = Path(source), Path(destination)
    if attempts < 1:
        raise ValueError('attempts must be positive')
    for attempt in range(attempts):
        try:
            source.replace(destination)
            return
        except OSError as exc:
            transient = isinstance(exc, PermissionError) or getattr(exc, 'winerror', None) in (5, 32, 33)
            if not transient or attempt == attempts - 1:
                raise
            delay = min(1.0, 0.05 * (2 ** attempt))
            LOG.warning('File temporarily unavailable, retrying in %.2fs: %s', delay, destination.name)
            time.sleep(delay)

def atomic_json(path, value):
    path = Path(path)
    # Unique sibling avoids two writes ever sharing a temporary file.
    tmp = path.with_name(f'.{path.name}.{uuid.uuid4().hex}.tmp')
    try:
        tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')
        replace_with_retry(tmp, path)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            LOG.warning('Could not remove temporary JSON file: %s', tmp)
