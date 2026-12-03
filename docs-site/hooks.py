"""MkDocs hook for the HumemDB documentation: every page starts, after its title, with a note that
HumemDB is a pre-release, so a reader who lands on any page sees it."""

BANNER = [
    '<div class="hm-banner" markdown>',
    "**Pre-release.** `0.2.0.dev0` is on PyPI (`uv add --prerelease allow humemdb`), and the API will change.",
    "</div>",
]


def on_page_markdown(markdown, page, config, files):
    lines = markdown.split("\n")
    for index, line in enumerate(lines):
        if line.strip():
            at = index + 1 if line.startswith("# ") else index
            lines[at:at] = ["", *BANNER, ""]
            break
    return "\n".join(lines)
