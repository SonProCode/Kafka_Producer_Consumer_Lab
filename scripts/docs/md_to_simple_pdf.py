#!/usr/bin/env python3
from __future__ import annotations

import argparse
import re
import textwrap
import unicodedata
import zlib
from pathlib import Path


PAGE_WIDTH = 595
PAGE_HEIGHT = 842
MARGIN_X = 48
MARGIN_TOP = 54
MARGIN_BOTTOM = 48
LINE_HEIGHT = 12
FONT_SIZE = 9
CODE_FONT_SIZE = 7
CODE_LINE_HEIGHT = 9


def ascii_text(value: str) -> str:
    value = value.replace("đ", "d").replace("Đ", "D")
    normalized = unicodedata.normalize("NFKD", value)
    encoded = normalized.encode("ascii", "ignore").decode("ascii")
    return encoded


def escape_pdf_text(value: str) -> str:
    return value.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def parse_markdown(path: Path) -> list[tuple[str, str]]:
    blocks: list[tuple[str, str]] = []
    in_code = False
    code_lines: list[str] = []
    para_lines: list[str] = []

    def flush_para() -> None:
        nonlocal para_lines
        if para_lines:
            blocks.append(("p", " ".join(line.strip() for line in para_lines).strip()))
            para_lines = []

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.rstrip()
        if line.startswith("```"):
            if in_code:
                blocks.append(("code", "\n".join(code_lines)))
                code_lines = []
                in_code = False
            else:
                flush_para()
                in_code = True
            continue

        if in_code:
            code_lines.append(line)
            continue

        if not line.strip():
            flush_para()
            continue

        if line.startswith("# "):
            flush_para()
            blocks.append(("h1", line[2:].strip()))
        elif line.startswith("## "):
            flush_para()
            blocks.append(("h2", line[3:].strip()))
        elif line.startswith("### "):
            flush_para()
            blocks.append(("h3", line[4:].strip()))
        elif re.match(r"^\d+\. ", line):
            flush_para()
            blocks.append(("li", line.strip()))
        elif line.startswith("- "):
            flush_para()
            blocks.append(("li", line.strip()))
        elif line.startswith("|"):
            flush_para()
            blocks.append(("code", line))
        else:
            para_lines.append(line)

    flush_para()
    if code_lines:
        blocks.append(("code", "\n".join(code_lines)))
    return blocks


def wrap_regular(text: str, width: int = 92) -> list[str]:
    text = re.sub(r"`([^`]*)`", r"\1", text)
    return textwrap.wrap(ascii_text(text), width=width, replace_whitespace=False) or [""]


def wrap_code(text: str, width: int = 112) -> list[str]:
    lines: list[str] = []
    for line in ascii_text(text).splitlines() or [""]:
        if len(line) <= width:
            lines.append(line)
        else:
            lines.extend(textwrap.wrap(line, width=width, replace_whitespace=False, drop_whitespace=False))
    return lines


class PdfBuilder:
    def __init__(self) -> None:
        self.pages: list[str] = []
        self.current: list[str] = []
        self.y = PAGE_HEIGHT - MARGIN_TOP
        self.page_no = 0
        self.new_page()

    def new_page(self) -> None:
        if self.current:
            self._footer()
            self.pages.append("\n".join(self.current))
        self.page_no += 1
        self.current = ["BT"]
        self.y = PAGE_HEIGHT - MARGIN_TOP
        self.text("Kafka Operations Lab - Huong dan chay chi tiet", 8, MARGIN_X, PAGE_HEIGHT - 28, "F1")
        self.y -= 8

    def _footer(self) -> None:
        self.text(f"Page {self.page_no}", 8, PAGE_WIDTH - 90, 24, "F1")
        self.current.append("ET")

    def ensure_space(self, needed: int) -> None:
        if self.y - needed < MARGIN_BOTTOM:
            self.new_page()

    def text(self, value: str, size: int, x: int, y: int, font: str = "F1") -> None:
        self.current.append(f"/{font} {size} Tf")
        self.current.append(f"1 0 0 1 {x} {y} Tm")
        self.current.append(f"({escape_pdf_text(value)}) Tj")

    def add_gap(self, amount: int) -> None:
        self.y -= amount

    def add_heading(self, text: str, level: int) -> None:
        size = 18 if level == 1 else 13 if level == 2 else 11
        gap_before = 14 if level == 1 else 10
        self.ensure_space(gap_before + size + 8)
        self.y -= gap_before
        self.text(ascii_text(text), size, MARGIN_X, self.y, "F2")
        self.y -= size + 4

    def add_paragraph(self, text: str) -> None:
        lines = wrap_regular(text)
        self.ensure_space(len(lines) * LINE_HEIGHT + 4)
        for line in lines:
            self.text(line, FONT_SIZE, MARGIN_X, self.y, "F1")
            self.y -= LINE_HEIGHT
        self.y -= 3

    def add_list_item(self, text: str) -> None:
        cleaned = re.sub(r"^(-|\d+\.)\s+", "", text)
        lines = wrap_regular(cleaned, width=88)
        self.ensure_space(len(lines) * LINE_HEIGHT + 3)
        for idx, line in enumerate(lines):
            prefix = "- " if idx == 0 else "  "
            self.text(prefix + line, FONT_SIZE, MARGIN_X + 8, self.y, "F1")
            self.y -= LINE_HEIGHT
        self.y -= 1

    def add_code(self, text: str) -> None:
        lines = wrap_code(text)
        self.ensure_space(len(lines) * CODE_LINE_HEIGHT + 10)
        self.y -= 3
        for line in lines:
            self.text(line, CODE_FONT_SIZE, MARGIN_X + 10, self.y, "F3")
            self.y -= CODE_LINE_HEIGHT
        self.y -= 5

    def finish(self) -> bytes:
        self._footer()
        self.pages.append("\n".join(self.current))
        return build_pdf(self.pages)


def pdf_obj(content: bytes | str) -> bytes:
    if isinstance(content, str):
        content = content.encode("latin-1")
    return content


def build_pdf(page_streams: list[str]) -> bytes:
    objects: list[bytes] = []
    objects.append(pdf_obj("<< /Type /Catalog /Pages 2 0 R >>"))
    kids = " ".join(f"{6 + i * 2} 0 R" for i in range(len(page_streams)))
    objects.append(pdf_obj(f"<< /Type /Pages /Kids [{kids}] /Count {len(page_streams)} >>"))
    objects.append(pdf_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"))
    objects.append(pdf_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>"))
    objects.append(pdf_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>"))

    for idx, stream in enumerate(page_streams):
        content_obj_num = 7 + idx * 2
        page = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {PAGE_WIDTH} {PAGE_HEIGHT}] "
            f"/Resources << /Font << /F1 3 0 R /F2 4 0 R /F3 5 0 R >> >> "
            f"/Contents {content_obj_num} 0 R >>"
        )
        compressed = zlib.compress(stream.encode("latin-1"))
        content = b"<< /Filter /FlateDecode /Length " + str(len(compressed)).encode("ascii") + b" >>\nstream\n" + compressed + b"\nendstream"
        objects.append(pdf_obj(page))
        objects.append(content)

    output = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for number, obj in enumerate(objects, start=1):
        offsets.append(len(output))
        output.extend(f"{number} 0 obj\n".encode("ascii"))
        output.extend(obj)
        output.extend(b"\nendobj\n")
    xref_at = len(output)
    output.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    output.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        output.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    output.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_at}\n%%EOF\n".encode("ascii")
    )
    return bytes(output)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    builder = PdfBuilder()
    for kind, text in parse_markdown(args.input):
        if kind == "h1":
            builder.add_heading(text, 1)
        elif kind == "h2":
            builder.add_heading(text, 2)
        elif kind == "h3":
            builder.add_heading(text, 3)
        elif kind == "li":
            builder.add_list_item(text)
        elif kind == "code":
            builder.add_code(text)
        else:
            builder.add_paragraph(text)

    args.output.write_bytes(builder.finish())


if __name__ == "__main__":
    main()
