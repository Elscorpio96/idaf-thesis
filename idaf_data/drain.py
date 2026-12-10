"""A compact implementation of the Drain online log parser.

He, P., Zhu, J., Zheng, Z., Lyu, M. R. "Drain: An Online Log Parsing Approach with Fixed Depth Tree",
IEEE ICWS 2017. Written here (instead of the drain3 package, which does not build on Python 3.13)
so the parser and its settings are fixed and visible in this repository.

Algorithm: mask variables with regexes, split into tokens, route by token count and the first
(depth - 2) tokens through a fixed-depth tree, then join the most similar log group in the leaf if
its similarity is at least the threshold, else start a new group. A group's template keeps tokens
that agree and replaces the rest with <*>.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

WILDCARD = "<*>"

# Masks used for HDFS logs (as in the Loghub benchmark settings for HDFS).
HDFS_MASKS = [
    r"blk_-?\d+",                                   # block ids
    r"(\d+\.){3}\d+(:\d+)?",                        # IPv4 with optional port
    r"(?<=[^A-Za-z0-9])(\-?\+?\d+)(?=[^A-Za-z0-9])|^(\-?\+?\d+)(?=[^A-Za-z0-9])|(?<=[^A-Za-z0-9])(\-?\+?\d+)$",  # numbers
]


@dataclass
class LogGroup:
    template: list[str]
    group_id: int
    size: int = 0


@dataclass
class _Node:
    children: dict = field(default_factory=dict)
    groups: list = field(default_factory=list)


class Drain:
    def __init__(self, depth: int = 4, similarity_threshold: float = 0.5, max_children: int = 100,
                 masks: list[str] | None = None):
        if depth < 3:
            raise ValueError("depth must be >= 3")
        self.depth = depth - 2            # number of token levels below the length level
        self.st = similarity_threshold
        self.max_children = max_children
        self.masks = [re.compile(m) for m in (masks if masks is not None else HDFS_MASKS)]
        self.root = _Node()
        self.groups: list[LogGroup] = []

    def _preprocess(self, content: str) -> list[str]:
        for m in self.masks:
            content = m.sub(WILDCARD, content)
        return content.strip().split()

    @staticmethod
    def _has_digit(tok: str) -> bool:
        return any(c.isdigit() for c in tok)

    def _leaf(self, tokens: list[str], create: bool) -> _Node | None:
        node = self.root.children.get(len(tokens))
        if node is None:
            if not create:
                return None
            node = self.root.children[len(tokens)] = _Node()
        for i, tok in enumerate(tokens[: self.depth]):
            key = WILDCARD if self._has_digit(tok) else tok
            nxt = node.children.get(key)
            if nxt is None:
                if not create:
                    nxt = node.children.get(WILDCARD)
                    if nxt is None:
                        return None
                elif len(node.children) < self.max_children - 1 or (
                        len(node.children) < self.max_children and WILDCARD in node.children):
                    nxt = node.children[key] = _Node()
                else:
                    nxt = node.children.setdefault(WILDCARD, _Node())
            node = nxt
        return node

    @staticmethod
    def _similarity(template: list[str], tokens: list[str]) -> tuple[float, int]:
        same = sum(1 for a, b in zip(template, tokens) if a == b and a != WILDCARD)
        wild = sum(1 for a in template if a == WILDCARD)
        return same / len(tokens) if tokens else 1.0, wild

    def add(self, content: str) -> int:
        """Parse one log message; return its group id (stable for the life of this parser)."""
        tokens = self._preprocess(content)
        leaf = self._leaf(tokens, create=True)
        best, best_sim, best_wild = None, -1.0, -1
        for g in leaf.groups:
            sim, wild = self._similarity(g.template, tokens)
            if sim > best_sim or (sim == best_sim and wild > best_wild):
                best, best_sim, best_wild = g, sim, wild
        if best is not None and best_sim >= self.st:
            best.template = [a if a == b else WILDCARD for a, b in zip(best.template, tokens)]
            best.size += 1
            return best.group_id
        g = LogGroup(template=tokens, group_id=len(self.groups), size=1)
        self.groups.append(g)
        leaf.groups.append(g)
        return g.group_id

    def templates(self) -> list[tuple[int, str, int]]:
        return [(g.group_id, " ".join(g.template), g.size) for g in self.groups]

    def canonical(self) -> tuple[dict[int, int], list[tuple[int, str, int]]]:
        """Merge groups whose templates differ only in the number of consecutive wildcards
        (for example HDFS 'ask <*> to delete <*> <*> <*>' lists of varying length).
        Returns (group id -> canonical id, [(canonical id, template, lines)])."""
        ids: dict[str, int] = {}
        mapping: dict[int, int] = {}
        sizes: dict[int, int] = {}
        for g in self.groups:
            text = re.sub(r"(<\*>)(\s+<\*>)+", WILDCARD, " ".join(g.template))
            cid = ids.setdefault(text, len(ids))
            mapping[g.group_id] = cid
            sizes[cid] = sizes.get(cid, 0) + g.size
        return mapping, [(cid, text, sizes[cid]) for text, cid in ids.items()]
