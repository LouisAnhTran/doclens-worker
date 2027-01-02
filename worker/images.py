"""Shrinks large photos. Claude accepts up to 8000 pixels a side, and far fewer are needed."""

import io

from PIL import Image, ImageOps

from worker.errors import PermanentError

MAX_SIDE = 2400


def prepare(data: bytes, mime_type: str) -> tuple[bytes, str]:
    if mime_type == "application/pdf":
        return data, mime_type
    try:
        with Image.open(io.BytesIO(data), formats=["PNG", "JPEG"]) as image:
            if max(image.size) <= MAX_SIDE:
                return data, mime_type
            image.draft("RGB", (MAX_SIDE, MAX_SIDE))  # lets JPEGs load at a reduced size
            image.thumbnail((MAX_SIDE, MAX_SIDE))
            upright = ImageOps.exif_transpose(image).convert("RGB")
    except Exception as error:
        raise PermanentError("unreadable_file", "The file is damaged or unreadable.") from error
    buffer = io.BytesIO()
    upright.save(buffer, "JPEG", quality=90)
    return buffer.getvalue(), "image/jpeg"
