#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import sys
import os
import shutil
import json
import threading
import time
import traceback
import urllib.parse
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if "--login-window" in sys.argv:
    # Matriks giriş penceresi alt süreci (bkz. matriks_wrapper/login.py): ana sunucu bu exe'yi bu bayrakla yeniden başlatır.
    from matriks_wrapper import login as _login
    sys.exit(_login.run_window(sys.argv[sys.argv.index("--login-window") + 1]))

import matriks_bridge as mtx

FROZEN = getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS")

# BASE: kalıcı klasör. exe olarak çalışırken exe'nin yanı, aksi halde bu dosyanın klasörü.
if FROZEN:
    BASE = os.path.dirname(os.path.abspath(sys.executable))
else:
    BASE = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE)   # göreli yollar (.env, watchlist.yaml vb.) exe'nin yanından çözülsün


def resource_path(name):
    """exe'nin içine gömülü dosya (YesilEkran-ZM.html). Script olarak çalışırken normal klasör."""
    if FROZEN:
        return os.path.join(sys._MEIPASS, name)
    return os.path.join(BASE, name)


def extract_external_files():
    """İlk çalıştırmada kullanıcı dosyalarını exe'nin yanına çıkarır.
    Zaten varsa DOKUNMAZ; sonraki çalıştırmalarda mevcut dosyalar kullanılır."""
    if not FROZEN:
        return
    source_path = os.path.join(sys._MEIPASS, "_bundled", "matriks-wrapper-main")
    target_path = os.path.join(BASE, "matriks-wrapper-main")
    if not os.path.exists(target_path) and os.path.exists(source_path):
        print("İlk çalıştırma: matriks-wrapper-main exe klasörüne çıkarılıyor...")
        shutil.copytree(source_path, target_path)


extract_external_files()

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except Exception:
    pass

PORT = int(os.environ.get("PINECHART_PORT", "8765"))
APP_FILE = "YesilEkran-ZM.html"
HTML = resource_path(APP_FILE)
VERSION = "2.1"


CLIENT = {"last_api": 0.0}      # uygulama sekmesinin son API isteği (sekme açık mı anlamak için)


class ApiError(Exception):
    def __init__(self, status, msg):
        Exception.__init__(self, msg)
        self.status = status
        self.msg = msg


def to_int(v, default=None):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return default


class Handler(BaseHTTPRequestHandler):
    server_version = "YesilEkran-ZM/" + VERSION
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # sessiz
        pass

    # güvenlik: yalnızca yerel sayfa/uygulama konuşabilsin
    def allowed(self):
        host = self.headers.get("Host", "")
        if host not in ("127.0.0.1:%d" % PORT, "localhost:%d" % PORT):
            return False
        o = self.headers.get("Origin")
        return o is None or o == "null" or o in ("http://127.0.0.1:%d" % PORT, "http://localhost:%d" % PORT)

    def cors(self):
        o = self.headers.get("Origin")
        if o:
            self.send_header("Access-Control-Allow-Origin", o)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            if self.headers.get("Access-Control-Request-Private-Network"):
                self.send_header("Access-Control-Allow-Private-Network", "true")

    def send(self, status, body, ctype):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.cors()
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def send_json(self, obj, status=200):
        self.send(status, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def do_OPTIONS(self):
        if not self.allowed():
            return self.send_json({"error": "İzin yok"}, 403)
        self.send(204, b"", "text/plain")

    def do_GET(self):
        self.route("GET")

    def do_POST(self):
        self.route("POST")

    def body_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def matriks(self, method, p, q):
        B = mtx.BRIDGE
        if method == "GET" and p == "/api/matriks/status":
            return self.send_json(B.status())
        if method == "POST" and p == "/api/matriks/start":
            return self.send_json(B.start(self.body_json().get("symbol")))
        if method == "POST" and p == "/api/matriks/stop":
            B.stop()
            return self.send_json(B.status())
        if method == "GET" and p == "/api/matriks/bars" and (q.get("total") or q.get("from") or q.get("to")):
            return self.send_json(B.bars_span(q.get("symbol", ""), q.get("tf", "1d"), total=to_int(q.get("total")),
                                              start_ms=to_int(q.get("from")), end_ms=to_int(q.get("to")),
                                              warm=to_int(q.get("warm"), 0), track=q.get("scan") != "1"))
        if method == "GET" and p == "/api/matriks/bars":
            return self.send_json(B.bars(q.get("symbol", ""), q.get("tf", "1d"), count=to_int(q.get("count"), 300),
                                         before=to_int(q.get("before")), track=q.get("scan") != "1"))
        if method == "GET" and p == "/api/matriks/symbols":
            return self.send_json(B.symbols())
        if method == "GET" and p == "/api/matriks/quotes":
            return self.send_json(B.quotes([s for s in q.get("symbols", "").split(",") if s]))
        if method == "GET" and p == "/api/matriks/stream":
            return self.sse(q.get("symbol", ""), q.get("tf", "1m"))
        if method == "GET" and p == "/api/matriks/quotes_stream":
            return self.quote_sse([s for s in q.get("symbols", "").split(",") if s])
        raise ApiError(404, "Bulunamadı")

    def sse(self, symbol, tf):
        sub = mtx.BRIDGE.subscribe(symbol, tf)          # geçersiz girdide BridgeError -> normal JSON hata
        self.close_connection = True
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.send_header("X-Accel-Buffering", "no")
            self.cors()
            self.end_headers()
            self.wfile.write(b"retry: 3000\n\n")
            self.wfile.flush()
            last_send = 0.0
            while True:
                try:
                    ev = sub.q.get(timeout=10)
                except Exception:  # noqa: BLE001  (queue.Empty)
                    self.wfile.write(b": ka\n\n")
                    self.wfile.flush()
                    continue
                pend = {ev["t"]: ev}                    # aynı mumun ardışık güncellemelerini birleştir
                wait = 0.12 - (time.time() - last_send)
                if wait > 0:
                    time.sleep(wait)
                while True:
                    try:
                        e2 = sub.q.get_nowait()
                        pend[e2["t"]] = e2
                    except Exception:  # noqa: BLE001
                        break
                for t in sorted(pend):
                    self.wfile.write(("data: " + json.dumps(pend[t], ensure_ascii=False) + "\n\n").encode("utf-8"))
                self.wfile.flush()
                last_send = time.time()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            mtx.BRIDGE.unsubscribe(sub)

    def quote_sse(self, symbols):
        """İzleme listesi için anlık kotasyon akışı: önce mevcut değerler, sonra yalnızca değişenler (~150 ms birleştirme)."""
        B = mtx.BRIDGE
        qs = B.quote_subscribe(symbols)                  # geçersiz durumda BridgeError -> normal JSON hata
        self.close_connection = True

        def emit(obj):
            self.wfile.write(("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8"))
            self.wfile.flush()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.send_header("X-Accel-Buffering", "no")
            self.cors()
            self.end_headers()
            self.wfile.write(b"retry: 3000\n\n")
            self.wfile.flush()
            first = B.quote_batch(qs)
            if first:
                emit(first)
            last_touch = time.time()
            while True:
                fired = qs.ev.wait(10)
                if time.time() - last_touch >= 10:
                    B.quote_touch(qs)
                    last_touch = time.time()
                if not fired:
                    self.wfile.write(b": ka\n\n")
                    self.wfile.flush()
                    continue
                time.sleep(0.15)                         # art arda tikleri tek pakette birleştir
                qs.ev.clear()
                dirty = qs.take()
                if dirty:
                    batch = B.quote_batch(qs, only=dirty)
                    if batch:
                        emit(batch)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            B.quote_unsubscribe(qs)

    def route(self, method):
        try:
            if not self.allowed():
                raise ApiError(403, "İzin yok (yalnızca yerel YeşilEkran-ZM sayfası bağlanabilir)")
            u = urllib.parse.urlparse(self.path)
            q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
            p = u.path
            if p.startswith("/api/"):
                CLIENT["last_api"] = time.time()        # açık bir uygulama sekmesi var mı (giriş sonrası tekrar sekme açma)
            if method == "GET" and p in ("/", "/" + APP_FILE, "/index.html"):
                if not os.path.isfile(HTML):
                    raise ApiError(404, "%s bulunamadı: %s" % (APP_FILE, HTML))
                with open(HTML, "rb") as f:
                    return self.send(200, f.read(), "text/html; charset=utf-8")
            if method == "GET" and p == "/api/ping":
                return self.send_json({"ok": True, "version": VERSION, "matriks": mtx.locate() is not None})
            if p.startswith("/api/matriks/"):
                return self.matriks(method, p, q)
            raise ApiError(404, "Bulunamadı")
        except ApiError as e:
            self.send_json({"error": e.msg}, e.status)
        except mtx.BridgeError as e:
            self.send_json({"error": e.msg}, e.status)
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            try:
                self.send_json({"error": "%s: %s" % (type(e).__name__, e)}, 500)
            except Exception:  # noqa: BLE001
                pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    open_browser = "--no-browser" not in sys.argv
    try:
        srv = Server(("127.0.0.1", PORT), Handler)
    except OSError as e:
        print("Port %d açılamadı (%s). Sunucu zaten çalışıyor olabilir. Farklı port için: PINECHART_PORT=8766" % (PORT, e))
        sys.exit(1)
    url = "http://127.0.0.1:%d/%s" % (PORT, APP_FILE)
    print("YeşilEkran-ZM sunucusu çalışıyor:  %s" % url)
    print("Klasör: %s" % BASE)
    print("Matriks wrapper: %s" % (mtx.locate() or "BULUNAMADI (matriks-wrapper klasörünü bu klasöre koyun)"))
    print("Durdurmak için Ctrl+C")
    if not os.path.isfile(HTML):
        print("UYARI: %s bulunamadı: %s" % (APP_FILE, HTML))

    def login_done(ok):
        """Giriş penceresi kapandı. Açık bir uygulama sekmesi varsa (son 20 sn içinde API çağırdı) o kendiliğinden
        devam eder; yoksa (ilk açılış / sekme kapatılmış) uygulamayı varsayılan tarayıcıda aç."""
        if time.time() - CLIENT["last_api"] > 20:
            webbrowser.open(url)
    mtx.BRIDGE.on_login_done = login_done

    if open_browser:
        need_login = False
        try:
            mtx.BRIDGE.load()
            need_login = not mtx.BRIDGE.has_session()
        except mtx.BridgeError:
            pass
        if need_login:
            # Oturum yok: önce Ziraat Matriks giriş ekranı varsayılan tarayıcıda açılır, giriş bitince uygulama açılır.
            def first_login():
                try:
                    mtx.BRIDGE.start()
                except Exception as e:  # noqa: BLE001
                    print("Matriks girişi başlatılamadı:", repr(e))
                    webbrowser.open(url)
            threading.Thread(target=first_login, daemon=True, name="first-login").start()
        else:
            threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nKapatılıyor…")
    finally:
        try:
            mtx.BRIDGE.stop()
        except Exception:  # noqa: BLE001
            pass
        srv.server_close()


if __name__ == "__main__":
    main()
