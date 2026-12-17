# Configuration file for the Sphinx documentation builder.

# -- Project information -----------------------------------------------------

project = "Cloudbrine Database · zodb-pgjsonb"
html_title = project
copyright = "2026, Klein & Partner KG"  # noqa: A001
author = "Jens Klein and contributors"
release = "1.5.3"

# -- General configuration ---------------------------------------------------

extensions = [
    "myst_parser",
    "sphinxcontrib.mermaid",
    "sphinx_design",
    "sphinx_copybutton",
]

myst_enable_extensions = [
    "deflist",
    "colon_fence",
    "fieldlist",
]

myst_fence_as_directive = ["mermaid"]

templates_path = ["_templates"]
exclude_patterns = ["specs"]

# mermaid options
mermaid_output_format = "raw"
mermaid_use_local = "mermaid/mermaid.esm.min.mjs"

# -- Options for HTML output -------------------------------------------------

html_theme = "shibuya"
html_baseurl = "https://zodb-pgjsonb.cloudbrine.org/"

html_theme_options = {
    "logo_target": "/",
    "show_ai_links": False,
    "og_image_url": "https://zodb-pgjsonb.cloudbrine.org/_static/og-image.png",
    "accent_color": "cyan",
    "color_mode": "dark",
    "dark_code": True,
    "nav_links": [
        {"title": "Cloudbrine", "url": "https://cloudbrine.org/"},
        {
            "title": "GitHub",
            "url": "https://github.com/bluedynamics/zodb-pgjsonb",
        },
        {
            "title": "PyPI",
            "url": "https://pypi.org/project/zodb-pgjsonb/",
        },
    ],
}

html_extra_path = ["llms.txt", "_redirects"]
html_static_path = ["_static"]
html_logo = "_static/logo-web.png"
html_favicon = "_static/favicon.ico"
