import io

import pytest
from PIL import Image

from tests.conftest import make_png
from worker.errors import PermanentError
from worker.images import prepare


def test_small_images_and_pdfs_are_untouched():
    assert prepare(b"%PDF-1", "application/pdf") == (b"%PDF-1", "application/pdf")
    small = make_png()
    assert prepare(small, "image/png") == (small, "image/png")


def test_large_images_are_shrunk():
    data, mime_type = prepare(make_png((5000, 2500)), "image/png")
    assert mime_type == "image/jpeg"
    assert Image.open(io.BytesIO(data)).size == (2400, 1200)


def test_sideways_photos_are_turned_upright():
    exif = Image.Exif()
    exif[0x0112] = 6  # the camera was held sideways
    buffer = io.BytesIO()
    Image.new("RGB", (4000, 2000)).save(buffer, "JPEG", exif=exif)
    data, _ = prepare(buffer.getvalue(), "image/jpeg")
    assert Image.open(io.BytesIO(data)).size == (1200, 2400)


def test_damaged_image():
    with pytest.raises(PermanentError):
        prepare(b"\x89PNG broken", "image/png")
