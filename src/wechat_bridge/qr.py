from __future__ import annotations

import io
import struct
import zlib

import qrcode


def render_qr_ascii(content: str) -> str:
    qr = qrcode.QRCode(
        border=1,
        error_correction=qrcode.constants.ERROR_CORRECT_L,
    )
    qr.add_data(content)
    qr.make(fit=True)
    buf = io.StringIO()
    qr.print_ascii(out=buf, invert=True)
    return buf.getvalue()


def _png_chunk(tag: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(tag + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)


def render_qr_png_bytes(content: str, *, scale: int = 8) -> bytes:
    qr = qrcode.QRCode(
        border=2,
        error_correction=qrcode.constants.ERROR_CORRECT_M,
    )
    qr.add_data(content)
    qr.make(fit=True)
    matrix = qr.get_matrix()

    height = len(matrix) * scale
    width = (len(matrix[0]) if matrix else 0) * scale

    scanlines = bytearray()
    for row in matrix:
        row_pixels = b"\x00" + b"".join((b"\x00" if module else b"\xff") * scale for module in row)
        scanlines.extend(row_pixels * scale)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)
    idat = zlib.compress(bytes(scanlines), level=9)

    return (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", idat)
        + _png_chunk(b"IEND", b"")
    )
