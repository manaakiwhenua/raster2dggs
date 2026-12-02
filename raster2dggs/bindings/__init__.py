"""
Direct calls into the C libraries behind DGGS backends, for the per-pixel and
per-zone work where a Python wrapper's overhead dominates. Each module here
belongs to one optional backend and imports its library, so import one only
from that backend's indexer.
"""
