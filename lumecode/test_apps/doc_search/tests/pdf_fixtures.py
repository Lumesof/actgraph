"""Small PDF documents built with pypdf, for the PDF tests: real text pages, an outline, metadata, encryption."""

from __future__ import annotations

import io
from typing import Optional, Sequence

from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

# (title, page index, children) of one outline entry.
OutlineEntry = tuple[str, int, Sequence["OutlineEntry"]]


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def buildPdf(
    pages: Sequence[Sequence[str]],
    *,
    title: Optional[str] = None,
    outline: Sequence[OutlineEntry] = (),
    password: Optional[str] = None,
    ownerPassword: Optional[str] = None,
) -> bytes:
    """A PDF whose page N shows the lines `pages[N]` in Helvetica, one per line.

    `title` becomes the document's metadata title, `outline` its bookmarks,
    and `password` encrypts it (RC4, which pypdf writes without a crypto library);
    `ownerPassword` alone encrypts it with an empty user password, restricting
    only its permissions.
    """

    writer = PdfWriter()
    font = DictionaryObject(
        {
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        }
    )
    for lines in pages:
        page = writer.add_blank_page(width=612, height=792)
        operators = ["BT", "/F1 11 Tf", "14 TL", "72 740 Td"]
        operators.extend(f"({_escape(line)}) Tj T*" for line in lines)
        operators.append("ET")
        content = DecodedStreamObject()
        content.set_data("\n".join(operators).encode("latin-1"))
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
        )
        page.replace_contents(content)
    stack: list[tuple[Sequence[OutlineEntry], object]] = [(outline, None)]
    while stack:
        entries, parent = stack.pop()
        for entryTitle, pageIndex, children in entries:
            item = writer.add_outline_item(entryTitle, pageIndex, parent=parent)
            if children:
                stack.append((children, item))
    if title is not None:
        writer.add_metadata({"/Title": title})
    if password is not None or ownerPassword is not None:
        writer.encrypt(user_password=password or "", owner_password=ownerPassword, algorithm="RC4-128")
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()
