"""Job functions for rq_e2e.py (RQ imports them by name in the worker)."""


def add(a, b):
    return a + b


def boom():
    raise ValueError("boom")
