"""Write the PDF fixtures of document-parse-limits.yaml."""
import os, sys, zlib

OUT = sys.argv[1]

def pdf(contents_obj: bytes, before: bytes = b"", extra: bytes = b"") -> bytes:
    """A one-page PDF whose /Contents is object 5. `before` goes in front of object 5 and
    `extra` after it; neither is in the cross-reference table."""
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 5 0 R "
        b"/Resources << /Font << /F1 << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> >> >> >>",
    ]
    out = bytearray(b"%PDF-1.7\n")
    offsets = []
    for i, body in enumerate(objs):
        offsets.append(len(out))
        out += f"{i + 1} 0 obj\n".encode() + body + b"\nendobj\n"
    offsets.append(len(out))  # object 4: free in spirit, points at the decoy bytes
    out += before
    start = len(out)
    out += contents_obj
    offsets.append(start + contents_obj.index(b"5 0"))
    out += extra
    xref = len(out)
    out += b"xref\n0 6\n0000000000 65535 f \n"
    for off in offsets:
        out += f"{off:010} 00000 n \n".encode()
    out += f"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(out)

def text_obj(text: str, prefix: bytes = b"") -> bytes:
    data = f"BT /F1 24 Tf 72 700 Td ({text}) Tj ET".encode()
    return prefix + b"5 0 obj\n<< /Length " + str(len(data)).encode() + b" >>\nstream\n" + data + b"\nendstream\nendobj\n"

def write(name: str, data: bytes) -> None:
    path = os.path.join(OUT, name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)

# Two small text PDFs, read as one directory dataset.
write("good/alpha.pdf", pdf(text_obj("alpha spice document")))
write("good/beta.pdf", pdf(text_obj("beta other words")))

# A Flate bomb: 300 MiB of spaces, compressed twice, behind decoy bytes that hid a
# stream from the old scan (a `streamX` with /Length 0, an unterminated string) and
# with a comment starting the object's header line.
raw = b" " * (300 * 1024 * 1024)
once = zlib.compress(raw, 9)
twice = zlib.compress(once, 9)
bomb = (b"%x 5 0 obj\n<< /Length " + str(len(twice)).encode()
        + b" /Filter [/FlateDecode /FlateDecode] >>\nstream\n" + twice + b"\nendstream\nendobj\n")
decoys = b"4 0 obj\n<< /Length 0 >>streamX\nendobj\n6 0 obj\n(unterminated\nendobj\n"
write("bomb/bomb.pdf", pdf(bomb, before=decoys))

# A text page followed by 1,000 stored streams, each with /DecodeParms nested 16 deep.
value = b"(x)"
for _ in range(16):
    value = b"<< /DecodeParms " + value + b" >>"
nested = b"".join(
    f"{n} 0 obj\n".encode() + value + b"\nstream\n\nendstream\nendobj\n" for n in range(100, 1100)
)
write("nested/nested.pdf", pdf(text_obj("nested parameters page"), extra=nested))
