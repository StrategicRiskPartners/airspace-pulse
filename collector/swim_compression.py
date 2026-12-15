"""SCDS transport compression for the Solace Python API (solace-pubsubplus).

FAA SWIM SCDS General Guideline with Standards v1.1 (Sept 11, 2024), section 3.1.3:
"All users MUST keep compression enabled ... By default, connection factories have compression set to a
compression level of 1." Section 3.2.4.1 requires non-Java Solace APIs (CSMA) to enable compression themselves.
The solace-pubsubplus Python API defaults to compression level 0 (off), so it must be enabled explicitly with
MessagingServiceClientBuilder.with_message_compression(level) (ZLIB, 0 = off, 1..9).

Port: Solace documents TCP 55443 as the default listen port for "compressed and encrypted connections"
(docs.solace.com, "Using Streaming Compressed Connections"). The existing SCDS TLS endpoints
(tcps://ems1|ems2.swim.faa.gov:55443) are therefore kept unchanged; 55003 is the non-TLS compressed port.

SWIM_COMPRESSION_LEVEL (optional env): default 1. Values 1..9 select the ZLIB level. 0 disables compression and is
intended only as an emergency fallback; an invalid value falls back to 1.
Only counts are ever logged (compression level, compressed/uncompressed byte counters); never payloads or secrets.
"""
import os

DEFAULT_LEVEL = 1


def level():
    raw = (os.environ.get("SWIM_COMPRESSION_LEVEL") or "").strip()
    if not raw:
        return DEFAULT_LEVEL
    try:
        n = int(raw)
    except ValueError:
        return DEFAULT_LEVEL
    return n if 0 <= n <= 9 else DEFAULT_LEVEL


def apply(builder):
    """Enable ZLIB transport compression on a MessagingService builder. Returns the builder."""
    return builder.with_message_compression(level())


def counters(svc):
    """(compressed_bytes_received, total_bytes_received) or None. Never raises."""
    try:
        from solace.messaging.utils.manageable import Metric
        m = svc.metrics()
        return int(m.get_value(Metric.COMPRESSED_BYTES_RECEIVED)), int(m.get_value(Metric.TOTAL_BYTES_RECEIVED))
    except Exception:
        return None


def log_connected(feed, log=print):
    n = level()
    log(f"{feed}: compression " + (f"enabled (zlib level {n})" if n else "DISABLED (SWIM_COMPRESSION_LEVEL=0)"))


def log_stats(feed, svc, log=print):
    """Log byte counters before disconnect: compressed bytes > 0 proves the broker delivered compressed data."""
    c = counters(svc)
    if c is None:
        log(f"{feed}: compression stats unavailable (level {level()})")
        return
    comp, total = c
    state = "compressed data received" if comp > 0 else "no compressed bytes observed"
    log(f"{feed}: compression level {level()}; compressed_bytes_received={comp}; total_bytes_received={total}; {state}")
