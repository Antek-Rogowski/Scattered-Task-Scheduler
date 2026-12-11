"""Rozproszony scheduler zadań bez serwera centralnego.

Węzły koordynują się wyłącznie przez współdzielony katalog (lokalny, wolumen
Dockera albo udział SMB) z użyciem atomowych operacji ``rename``.
"""

__version__ = "1.0.0"
