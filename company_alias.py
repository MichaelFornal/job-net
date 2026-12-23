"""company_alias -- one canonical key per employer.

fold(name) is spacing-, case-, accent-, punctuation- and suffix-blind (a leading
"the" and TRAILING legal/size words only: "International Paper" keeps its first
word); canon_key(name) also follows the alias table company_aliases.json
({"manual": {folded: display}, "auto": {...}, "deny": [...]}), manual winning over
auto.  A missing or bad file means no aliases.  A name whose fold is shorter than
3 chars ("Group", "USA", non-Latin names) keys on its unicode casefold instead.

SUFFIX_WORDS is a copy of the brief's short list from magap/known.SUFFIX (magap is
an untracked module that must not be imported from here).
"""
import functools
import json
import os
import re
import unicodedata

SUFFIX_WORDS = frozenset("""inc llc ltd corp co company the plc lp llp holdings
holding group usa us international intl""".split())
_TOK = re.compile(r"[a-z0-9]+")
HERE = os.path.dirname(os.path.abspath(__file__))
ALIAS_FILE = os.path.join(HERE, "company_aliases.json")


def _plain(name):
    s = unicodedata.normalize("NFKD", str(name or "")).casefold()
    return "".join(c for c in s if not unicodedata.combining(c)).replace("&", " and ")


def fold(name):
    toks = _TOK.findall(_plain(name))
    while len(toks) > 1 and toks[-1] in SUFFIX_WORDS:
        toks.pop()
    if len(toks) > 1 and toks[0] == "the":
        toks = toks[1:]
    return "".join(toks)


def _load(path=ALIAS_FILE):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        auto = d.get("auto") or {}
        man = d.get("manual") or {}
        if not isinstance(auto, dict) or not isinstance(man, dict):
            return {}
        out = {str(k): str(v) for k, v in auto.items()}
        out.update({str(k): str(v) for k, v in man.items()})
        return out
    except (OSError, ValueError, AttributeError):
        return {}


ALIASES = _load()


def _short(name):
    """Key for a name whose fold is too short to be safe: unicode casefold, word
    characters only.  Blank stays blank."""
    return re.sub(r"\W+", "", unicodedata.normalize("NFKC", str(name or "")).casefold())


@functools.lru_cache(maxsize=200000)
def canon_key(name):
    f = fold(name)
    if f in ALIASES:
        g = fold(ALIASES[f])
        if len(g) >= 3:
            return g
    return f if (len(f) >= 3 and f not in SUFFIX_WORDS) else _short(name)
