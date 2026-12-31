"""Shared rules for a publisher page and an embedded HTML edition."""
import re


def access_restricted(data):
    return re.search(rb'"isAccessibleForFree"\s*:\s*"?false', data, re.IGNORECASE) is not None


# Even a standalone photo can separate the last number in a caption from a year.
LINE_BREAK_TAGS = frozenset({
    "address", "article", "aside", "blockquote", "br", "caption", "center", "dd",
    "details", "dialog", "div", "dl", "dt", "fieldset", "figcaption", "figure",
    "footer", "form", "h1", "h2", "h3", "h4", "h5", "h6", "header", "hgroup", "hr",
    "iframe", "img", "li", "main", "menu", "nav", "ol", "p", "pre", "section",
    "summary", "table", "tbody", "tfoot", "thead", "tr", "ul",
})


PHOTO_CLASSES = {"news-image", "fr-img-caption", "omn-photo", "article_photo", "figure-caption", "view_img"}


def drop_excluded(node):
    """Separate removed blocks while keeping words around inline controls intact."""
    if (PHOTO_CLASSES.intersection(node.classes)
            or (node.tag == "td" and "caption" in node.classes)
            or any(item.tag in LINE_BREAK_TAGS for item in node.iter())):
        node.tail = "\n" + (node.tail or "")
    node.drop_tree()


def visible_text(node, *, separate_cells):
    """Flatten a selected article in place, preserving text after removed subtrees."""
    for child in node.xpath(".//script|.//style|.//iframe|.//aside|.//button|.//nav|.//form"
                            "|.//noscript|.//template|.//*[@hidden]"):
        if separate_cells:
            drop_excluded(child)
        else:
            child.drop_tree()
    if separate_cells:
        for child in node.iterdescendants():
            if child.tag in LINE_BREAK_TAGS:
                child.text = "\n" + (child.text or "")
                child.tail = "\n" + (child.tail or "")
            elif child.tag in ("td", "th"):
                child.tail = " " + (child.tail or "")
    else:
        for child in node.xpath(".//br|.//p|.//div|.//h2|.//h3"):
            child.tail = "\n" + (child.tail or "")
    return "\n".join(line.strip() for line in node.text_content().splitlines() if line.strip())
