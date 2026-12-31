"""Shared rules for a publisher page and an embedded HTML edition."""
import re


def access_restricted(data):
    return re.search(rb'"isAccessibleForFree"\s*:\s*"?false', data, re.IGNORECASE) is not None


def visible_text(node, *, separate_cells):
    """Flatten a selected article in place, preserving text after removed subtrees."""
    for child in node.xpath(".//script|.//style|.//iframe|.//aside|.//button|.//nav|.//form|.//noscript|.//*[@hidden]"):
        child.drop_tree()
    if separate_cells:
        for cell in node.xpath('.//td|.//th'):
            cell.tail = " " + (cell.tail or "")
        for row in node.xpath('.//tr'):
            row.tail = "\n" + (row.tail or "")
    for child in node.xpath(".//br|.//p|.//div|.//h2|.//h3"):
        child.tail = "\n" + (child.tail or "")
    return "\n".join(line.strip() for line in node.text_content().splitlines() if line.strip())
