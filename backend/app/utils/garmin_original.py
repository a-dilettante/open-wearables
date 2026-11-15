"""Read Garmin original downloads; the activity FIT inside is the recording."""

import hashlib
import io
from collections.abc import Iterator
from pathlib import PurePosixPath
from typing import BinaryIO
from zipfile import BadZipFile, ZipFile, is_zipfile

MAX_EXTRACTED_BYTES = 128 * 1024 * 1024
MAX_ARCHIVE_MEMBERS = 64


def iter_personal_fit_files(content: bytes) -> Iterator[BinaryIO]:
    """Stream one validated archive member; reject ambiguous activity originals."""
    if not is_zipfile(io.BytesIO(content)):
        if len(content) > MAX_EXTRACTED_BYTES:
            raise ValueError("Garmin FIT exceeds extraction limit")
        with io.BytesIO(content) as stream:
            yield stream
        return
    with ZipFile(io.BytesIO(content)) as archive:
        members = archive.infolist()
        if len(members) > MAX_ARCHIVE_MEMBERS or sum(member.file_size for member in members) > MAX_EXTRACTED_BYTES:
            raise ValueError("Garmin archive exceeds extraction limits")
        fits = []
        for member in members:
            path = PurePosixPath(member.filename)
            if path.is_absolute() or ".." in path.parts or "\\" in member.filename:
                raise ValueError("Garmin archive contains an unsafe member path")
            if not member.is_dir() and path.suffix.lower() == ".fit":
                fits.append(member)
        if len(fits) != 1:
            raise ValueError("Garmin original must contain exactly one activity FIT")
        with archive.open(fits[0]) as stream:
            yield stream


def _fit_digest(content: bytes) -> str:
    hasher = hashlib.sha256()
    for fit in iter_personal_fit_files(content):
        hasher.update(fit.read())
    return hasher.hexdigest()


def same_personal_fit(stored: bytes | None, fresh: bytes | None) -> bool:
    """Compare recordings, because Garmin stamps each download's ZIP with the download time."""
    if stored is None or fresh is None:
        return False
    try:
        return _fit_digest(stored) == _fit_digest(fresh)
    except (ValueError, BadZipFile):
        # Archiving must still succeed for replay; normalization reports these bytes.
        return False
