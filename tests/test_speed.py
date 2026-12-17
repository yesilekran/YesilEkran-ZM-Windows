# -*- coding: utf-8 -*-
"""Hız yamalarının testleri (ağ gerekmez; Matriks'e bağlanmaz):
  1) history.py: paylaşılan oturum bağlantıyı yeniden kullanır, geniş aralık pencereleri PARALEL çekilir, sıra/tekrarlar korunur.
  2) matriks_bridge.bars(): 09:55 günlük-açılış isteği mum isteğiyle AYNI ANDA gider; bugünün açılışı 2 dk'da bir tazelenir.
Çalıştır:  python tests/test_speed.py"""
import json, os, sys, threading, time, unittest
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "..", "matriks-wrapper-main", "src"))
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
from matriks_wrapper import history as H
import matriks_bridge as MB


class Srv(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    conns, hits, active, peak, lock = set(), 0, 0, 0, threading.Lock()

    def log_message(self, *a): pass

    def do_GET(self):
        cls = type(self)
        with cls.lock:
            cls.hits += 1; cls.conns.add(self.client_address); cls.active += 1; cls.peak = max(cls.peak, cls.active)
        time.sleep(0.15)
        q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
        day = int(q["start"].replace("-", "")) if "start" in q else 0
        bars = [{"time": day * 1000, "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 1, "totalQuantity": 1, "weightedAverage": 1}]
        body = json.dumps(bars).encode()
        with cls.lock:
            cls.active -= 1
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)


class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Srv)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        H.BAR_URL = "http://127.0.0.1:%d/bar" % cls.srv.server_address[1]
        H._SESSION = None

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def test_session_reuse_and_parallel_windows(self):
        Srv.conns.clear(); Srv.hits = 0; Srv.peak = 0
        # 1min: pencere 45 gün -> 200 günlük aralık = 5 pencere
        t0 = time.time()
        bars = H.get_bars("THYAO", "1min", start="2026-01-01", end="2026-07-19", token="x")
        dt = time.time() - t0
        self.assertEqual(Srv.hits, 5)
        self.assertGreaterEqual(Srv.peak, 2)                       # pencereler eşzamanlı gitti
        self.assertLess(dt, 0.15 * 5 * 0.7)                        # art arda olsaydı >= 0.75 sn
        self.assertEqual([b["time"] for b in bars], sorted(b["time"] for b in bars))
        self.assertEqual(len(bars), 5)
        # tek tek istekler: aynı bağlantı yeniden kullanılır
        Srv.conns.clear()
        for _ in range(6):
            H.get_bars("THYAO", "5min", count=100, token="x")
        self.assertLessEqual(len(Srv.conns), 2)                    # 6 istek, en fazla 1-2 bağlantı (eskiden 6)


class FakeBridge(MB.Bridge):
    """Matriks'e bağlanmadan bars() yolunu çalıştırır."""
    def __init__(self):
        MB.Bridge.__init__(self)
        self.calls = []
        self.lat = 0.3
        self.synth = True

    def load(self): return True
    def need_session(self): pass
    def _auc(self, sym, tf): return True

    def _history(self, sym, base, **kw):
        self.calls.append((base, time.time()))
        time.sleep(self.lat)
        now = int(time.time() * 1000)
        if base == "1day":
            d0 = MB.day_no(now) - 12
            return [{"time": (d0 + i) * MB.DAY_MS - MB.IST_MS, "open": 100.0 + i, "high": 102.0 + i, "low": 99.0 + i, "close": 101.0 + i, "volume": 1, "quantity": 1} for i in range(13)]
        out, t = [], (MB.day_no(now) - 3) * MB.DAY_MS - MB.IST_MS + 10 * 3600 * 1000
        for day in range(4):
            for i in range(20):
                out.append({"time": t + day * MB.DAY_MS + i * 300000, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1, "quantity": 1})
        return out


class TBridge(unittest.TestCase):
    def test_daily_open_fetched_in_parallel(self):
        b = FakeBridge()
        t0 = time.time()
        try:
            b.bars("THYAO", "5m", count=100, track=False)
        except MB.BridgeError:
            pass
        dt = time.time() - t0
        kinds = [k for k, _ in b.calls]
        self.assertIn("5min", kinds)
        self.assertIn("1day", kinds)
        starts = sorted(t for _, t in b.calls)
        self.assertLess(starts[-1] - starts[0], 0.1)              # iki istek aynı anda başladı
        self.assertLess(dt, 0.55)                                 # art arda olsaydı >= 0.6 sn

    def test_today_open_ttl(self):
        b = FakeBridge(); b.lat = 0
        b._daily_opens("THYAO", MB.day_no(int(time.time() * 1000)) - 2, MB.day_no(int(time.time() * 1000)))
        n = len(b.calls)
        b._daily_opens("THYAO", MB.day_no(int(time.time() * 1000)) - 2, MB.day_no(int(time.time() * 1000)))
        self.assertEqual(len(b.calls), n)                         # 2 dk içinde bugün yeniden çekilmez
        b._dopen_ts["THYAO"] = time.time() - 200
        b._daily_opens("THYAO", MB.day_no(int(time.time() * 1000)) - 2, MB.day_no(int(time.time() * 1000)))
        self.assertEqual(len(b.calls), n + 1)                     # bayatlayınca tazelenir


if __name__ == "__main__":
    unittest.main(verbosity=2)
