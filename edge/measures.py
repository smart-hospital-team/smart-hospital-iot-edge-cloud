"""Mesures de l'Edge (J2.5.1-C, D158) : durées et mémoire, sans dépendance."""
from __future__ import annotations

import sys
from collections import deque


class Timing:
    """Durées en secondes : compte, somme, extrêmes exacts ; centiles sur les `reservoir` dernières valeurs."""

    def __init__(self, reservoir: int = 100_000):
        self.count = 0
        self.total = 0.0
        self.minimum: float | None = None
        self.maximum: float | None = None
        self._recent: deque[float] = deque(maxlen=reservoir)

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)
        self._recent.append(value)

    def summary(self, scale: float = 1000.0) -> dict:
        """Résumé (en millisecondes par défaut) ; centiles calculés sur la fenêtre des dernières valeurs."""
        if not self.count:
            return {"count": 0}
        values = sorted(self._recent)

        def pct(p: float) -> float:
            return round(values[min(len(values) - 1, int(p * len(values)))] * scale, 4)

        return {"count": self.count, "mean": round(self.total / self.count * scale, 4),
                "min": round(self.minimum * scale, 4), "p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99),
                "max": round(self.maximum * scale, 4), "percentile_window": len(values)}


def peak_rss_bytes() -> int | None:
    """Pic de mémoire résidente du processus (Windows : PeakWorkingSetSize ; POSIX : ru_maxrss), ou None."""
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            class Counters(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaNonPagedPoolUsage", ctypes.c_size_t), ("PagefileUsage", ctypes.c_size_t),
                            ("PeakPagefileUsage", ctypes.c_size_t)]

            counters = Counters()
            counters.cb = ctypes.sizeof(Counters)
            psapi = ctypes.WinDLL("psapi")
            kernel32 = ctypes.WinDLL("kernel32")
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
            if psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
                return int(counters.PeakWorkingSetSize)
            return None
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return int(peak if sys.platform == "darwin" else peak * 1024)   # Linux : kio ; macOS : octets
    except Exception:   # mesure facultative : jamais bloquante
        return None
