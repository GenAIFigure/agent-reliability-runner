"""JSONPath lookups for answer paths and checker paths.

Uses the base jsonpath-ng parser, which has no filter expressions or
arithmetic, so a path can only select values from the document.

Two rules bound the work of one lookup: a path has at most one descendant
(``..``) segment, and a lookup that matches more than ``MAX_MATCHES`` values
fails with TooManyMatches. Lookups on agent answers run in the evaluation
pool (evalpool.py), which also bounds their wall-clock time.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any

from jsonpath_ng.jsonpath import Descendants, JSONPath
from jsonpath_ng.parser import parse

# Most values one lookup may return.
MAX_MATCHES = 10_000
# Most descendant (..) segments in one path. Each one multiplies the work by
# the size of the document.
MAX_DESCENDANTS = 1


class TooManyMatches(ValueError):
    """The path matched more than MAX_MATCHES values."""

    def __init__(self, message: str = "path matched too many values") -> None:
        super().__init__(message)


def _count_descendants(node: Any) -> int:
    count = 1 if isinstance(node, Descendants) else 0
    for value in vars(node).values():
        children = value if isinstance(value, list | tuple) else (value,)
        for child in children:
            if isinstance(child, JSONPath):
                count += _count_descendants(child)
    return count


@lru_cache(maxsize=512)
def _compile(path: str) -> JSONPath:
    try:
        expression = parse(path)
    except Exception:
        # The parser raises several unrelated exception types; all mean the
        # same thing to a caller.
        raise ValueError("invalid JSONPath") from None
    if _count_descendants(expression) > MAX_DESCENDANTS:
        raise ValueError(f"a JSONPath may use at most {MAX_DESCENDANTS} descendant (..) segment")
    return expression


def is_root(path: str) -> bool:
    """True when ``path`` selects the whole document, so no lookup is needed."""
    return path.strip() == "$"


def validate_path(path: str) -> None:
    """Raise ValueError when ``path`` is not a valid JSONPath or breaks the rules above."""
    _compile(path)


def extract(document: Any, path: str) -> tuple[bool, Any]:
    """Return (found, value) for ``path`` in ``document``.

    No match gives (False, None), one match gives (True, value), several
    matches give (True, [values]) in document order. Raises TooManyMatches
    past MAX_MATCHES values, and ValueError for an invalid path or one that
    cannot be evaluated on this document. No message quotes the path or the
    document.
    """
    expression = _compile(path)
    try:
        matches = expression.find(document)
    except RecursionError:
        raise ValueError("document is too deeply nested for this path") from None
    except Exception:
        raise ValueError("JSONPath cannot be evaluated on this document") from None
    if len(matches) > MAX_MATCHES:
        raise TooManyMatches()
    values = [match.value for match in matches]
    if not values:
        return False, None
    if len(values) == 1:
        return True, values[0]
    return True, values
