import math
import time
from fastapi import APIRouter, Query

router = APIRouter()
_leaked_buffers = []


@router.post("/load")
def simulate_load(duration_ms: int = Query(default=250, ge=10, le=5000)):
    """Simulate bounded CPU load on the inference service for HPA testing."""
    end = time.perf_counter() + (duration_ms / 1000.0)
    acc = 0.0
    while time.perf_counter() < end:
        acc += math.sqrt(12345.6789)
    return {"status": "ok", "duration_ms": duration_ms, "work": round(acc, 2)}


@router.post("/leak")
def simulate_leak(mb: int = Query(default=16, ge=1, le=256)):
    """Allocate a bounded memory block (in MiB) for OOM / memory-pressure testing."""
    _leaked_buffers.append(bytearray(mb * 1024 * 1024))
    total_mb = sum(len(b) for b in _leaked_buffers) // (1024 * 1024)
    return {"status": "ok", "allocated_mb": mb, "total_leaked_mb": total_mb}


@router.post("/leak/reset")
def reset_leak():
    """Release memory allocated by /leak."""
    _leaked_buffers.clear()
    return {"status": "ok", "total_leaked_mb": 0}
