# tests/support/rich_env.py
"""The two environments the optional ``rich`` dependency creates.

``rich`` is optional and stays one: with it installed, ``"table"`` renders
through ``RichOutputProvider``; without it, the provider factory falls back to
JSON. Content assertions therefore belong to the no-rich run -- they check the
deliverable JSON, CSV and TSV text -- while the with-rich run keeps only a
handful of style-only probes that prove a rich render reached the console.

A test module declares which side it is on with one of the two marks below.
Both read the same optional import the command itself reads, so a test can
never assume an environment the command is not in.
"""

import pytest

try:
    from rhosocial.activerecord.backend.output_rich import RichOutputProvider
except ImportError:  # rich is optional; without it the CLI falls back to json
    RichOutputProvider = None

#: Skip when rich is present: this test asserts the text the no-rich run prints.
no_rich = pytest.mark.skipif(
    RichOutputProvider is not None,
    reason="rich renders a table here; the content is asserted in the no-rich run",
)

#: Skip when rich is absent: this test probes the rich rendering path.
requires_rich = pytest.mark.skipif(
    RichOutputProvider is None,
    reason="rich is not installed, so the CLI renders json instead of a table",
)
