"""Optional STDDS research feed; only verified TAStatus XML, no flight data retained."""
import os
import swim_compression  # SCDS Guideline v1.1 3.1.3: compression must stay enabled
import time
import threading
from datetime import datetime, timezone
from lxml import etree

NS = "urn:us:gov:dot:faa:atm:terminal:entities:v4-0:tais:terminalautomationinformation"
def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def parse_status(raw):
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    if isinstance(raw, (bytearray, memoryview)):
        raw = bytes(raw)
    if not isinstance(raw, bytes) or not raw or len(raw) > 1048576:
        return None
    try:
        root = etree.fromstring(raw, etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False, huge_tree=False))
        if root.getroottree().docinfo.doctype or root.tag != "{"+NS+"}TAStatus":
            return None
        def value(name):
            vals = [x.text for x in root if x.tag in (name, "{"+NS+"}"+name)]
            return vals[0].strip() if len(vals) == 1 and vals[0] else ""
        mode, err = value("mode"), value("errCode")
        if not mode or not err or not err.isascii() or not err.isdecimal() or len(err)>10:
            return None
        return "normal" if mode.lower()=="normal" and int(err)==0 else "other"
    except (ValueError, etree.XMLSyntaxError):
        return None

class TerminalState:
    def __init__(self):
        self.lock = threading.Lock()
        self.status = "not_configured"
        self.last_msg = None
        self.received = 0
        self.ack_errors = 0
        self.last_status = None
        self.normal = self.other = 0
        self.window_start = time.time()
    def ingest(self, raw, now=None):
        kind = parse_status(raw)
        with self.lock:
            now = time.time() if now is None else now
            self.received += 1
            self.last_msg = now
            if kind:
                self.last_status = now
                if kind=="normal":
                    self.normal += 1
                else:
                    self.other += 1

def section(state, now):
    out = {"schema":"srp-terminal/1","as_of":iso(now),"status":"not_configured",
           "last_message_at":None,"terminal_status_reports":None,
           "surface_movement":"not_validated","tower_departure":"not_validated",
           "method":"Research only. TAStatus report counts, not unique systems or uptime. No flight-derived data."}
    if state is None:
        return out
    with state.lock:
        # Capture the STDDS cutoff under the same lock as its counters.
        # The main flight snapshot can precede this independent feed cutoff.
        now = max(now, state.last_msg or now)
        out["as_of"] = iso(now)
        out["status"] = state.status
        if state.last_msg is not None:
            out["last_message_at"] = iso(state.last_msg)
        if state.status=="connected":
            out["status"] = "receiving" if state.last_msg is not None and 0<=now-state.last_msg<=180 else "no_recent_messages"
        if out["status"]=="receiving" and state.last_status is not None and 0<=now-state.last_status<=180 and state.normal+state.other:
            out["terminal_status_reports"] = {"normal":state.normal,"other":state.other,"window_start":iso(state.window_start)}
        state.normal = state.other = 0
        state.window_start = now
    return out

def start(state, ca_path=None, log=print):
    pw,user,queue = (os.environ.get(k,"") for k in ("SWIM_STDDS_PASSWORD","SWIM_STDDS_USER","SWIM_STDDS_QUEUE"))
    if not all((pw,user,queue)):
        log("stdds: not configured")
        return lambda: None
    svc = recv = None
    def stop():
        if svc is not None and state.status == "connected":
            swim_compression.log_stats("stdds", svc, log)
        try:
            if recv is not None:
                recv.terminate(grace_period=5000)
        except Exception:
            pass
        try:
            if svc is not None:
                svc.disconnect()
        except Exception:
            pass
    try:
        from solace.messaging.messaging_service import MessagingService
        from solace.messaging.config.transport_security_strategy import TLS
        from solace.messaging.config.retry_strategy import RetryStrategy
        from solace.messaging.resources.queue import Queue
        from solace.messaging.receiver.message_receiver import MessageHandler
        class Handler(MessageHandler):
            def on_message(self,msg):
                try:
                    raw = msg.get_payload_as_bytes()
                    if raw is None:
                        raw = msg.get_payload_as_string()
                    state.ingest(raw)
                    recv.ack(msg)
                except Exception:
                    with state.lock:
                        state.ack_errors += 1
        ca = ca_path or ("/etc/ssl/certs" if os.path.isdir("/etc/ssl/certs") else None)
        tls = TLS.create().with_certificate_validation(True, validate_server_name=True, trust_store_file_path=ca)
        svc = swim_compression.apply(MessagingService.builder().from_properties({
            "solace.messaging.transport.host":os.environ.get("SWIM_STDDS_HOST","tcps://ems1.swim.faa.gov:55443"),
            "solace.messaging.service.vpn-name":os.environ.get("SWIM_STDDS_VPN","STDDS"),
            "solace.messaging.authentication.basic.username":user,
            "solace.messaging.authentication.basic.password":pw,
        }).with_transport_security_strategy(tls).with_connection_retry_strategy(RetryStrategy.never_retry())).build()
        svc.connect()
        recv = svc.create_persistent_message_receiver_builder().build(Queue.durable_exclusive_queue(queue))
        recv.start()
        recv.receive_async(Handler())
        state.status = "connected"
        log("stdds: consumer started")
        swim_compression.log_connected("stdds", log)
    except Exception as e:
        state.status = "unavailable"
        log("stdds: connection failed ("+type(e).__name__+")")
        stop()
    return stop
