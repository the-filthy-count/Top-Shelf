"""Narrow batch release matching without changing identity/overlap rules."""
import re

def build_matcher(studios, performers, tokenize, normalize, match):
    studio_keys, performer_keys = {}, {}
    for index, (key, _) in enumerate(studios):
        studio_keys.setdefault(key, []).append(index)
    for index, (tokens, _, _) in enumerate(performers):
        performer_keys.setdefault(''.join(tokens), []).append(index)
    longest = max(map(len, performer_keys), default=0)
    def lookup(title):
        # Preserve the original URL handling rather than indexing host/share IDs.
        if re.match(r'(?i)^https?://', title.strip()):
            return match(title, studios, list(performers))
        key = normalize(title)
        studio_ids = set()
        for end in range(4, len(key) + 1):
            studio_ids.update(studio_keys.get(key[:end], ()))
        performer_ids = set()
        for component in re.split(r'[/\\]', title):
            tokens = tokenize(component)
            for start in range(len(tokens)):
                joined = ''
                for token in tokens[start:]:
                    joined += token
                    if len(joined) > longest:
                        break
                    performer_ids.update(performer_keys.get(joined, ()))
        # All owners of every matching alias are retained; keep original priority.
        return match(title, [studios[i] for i in sorted(studio_ids)],
                     [performers[i] for i in sorted(performer_ids)])
    return lookup


class PerformerIndex(list):
    """JSON-compatible saved surfaces with one reusable batch lookup.

    Keep the original ordered list for parser signatures and callers that
    inspect aliases; the compiled maps live only as attributes.
    """
    def __init__(self, studios, performers, tokenize, normalize, match):
        super().__init__(performers)
        self.studios = studios
        self.lookup = build_matcher(studios, performers, tokenize, normalize, match)
