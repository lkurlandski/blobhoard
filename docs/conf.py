"""
Configuration of the documentation site (Sphinx).

Build it with `uv run --group docs sphinx-build -W docs docs/_build`.
"""

from importlib.metadata import version as package_version

project = "blobhoard"
author = "Luke Kurlandski"
project_copyright = "Luke Kurlandski"
release = version = package_version("blobhoard")

extensions = [
    "myst_parser",
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.intersphinx",
]
exclude_patterns = ["_build"]
# Docstrings write code in single backticks, as in Markdown.
default_role = "literal"

# Pages link to sections by the anchors GitHub gives them, so the same files work in both places.
myst_heading_anchors = 3

autodoc_member_order = "bysource"
autodoc_typehints = "description"
autodoc_typehints_description_target = "documented"
autodoc_default_options = {"members": True, "undoc-members": True}
napoleon_use_ivar = True
intersphinx_mapping = {"python": ("https://docs.python.org/3", None)}

html_theme = "furo"
html_title = "blobhoard"
