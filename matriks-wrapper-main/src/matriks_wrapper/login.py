"""Matriks (Ziraat) girişi — Playwright / Chromium / Python kurulumu GEREKTİRMEZ.

Windows'ta giriş, uygulamanın kendi giriş penceresinde yapılır (Windows'un hazır gelen Microsoft Edge WebView2
bileşeni, pywebview üzerinden). Android sürümündeki giriş penceresiyle aynı mantık:
müşteri no, şifre, captcha ve SMS kodu doğrudan Matriks giriş sayfasına girilir; sayfanın kendi istekleri dinlenerek
oturum bilgisi yakalanır ve yalnızca bu bilgisayardaki ``.secrets`` klasörüne yazılır.

Pencere ayrı bir süreçte açılır (pywebview ana iş parçacığında çalışmak ister); exe olarak çalışırken aynı exe
``--login-window <dosya>`` ile yeniden başlatılır.

Hook: ``login.ON_DONE = fn(ok: bool)`` giriş penceresi kapanınca çağrılır (sunucu bununla uygulamayı açar).
"""
import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

from . import config

LOGIN_URL = config.ORIGIN + "/tr/login"
SECRETS = os.path.join(config.ROOT, ".secrets")
LOGIN_TIMEOUT = 15 * 60          # sn: giriş penceresi en fazla bu kadar açık kalır
WEBVIEW2_URL = "https://go.microsoft.com/fwlink/p/?LinkId=2124703"

TAP_JS = r"""
(function(){
  if (self.__cap) return;
  var C = self.__cap = { session:null, token:null, steps:[] };
  function parseForm(b){ var o={}; (b||'').split('&').forEach(function(kv){ var i=kv.indexOf('=');
    if(i>0) o[decodeURIComponent(kv.slice(0,i))]=decodeURIComponent(kv.slice(i+1).replace(/\+/g,' ')); }); return o; }
  function note(url, body, respText){
    if(!/GetUrl\.aspx/i.test(url)) return;
    var f = parseForm(body);
    if (f.MsgType) C.steps.push(f.MsgType);
    if (f.SessionKey && f.ParentRef && f.HardwareID){
      C.session = { CustomerNo:f.CustomerNo, Username:f.Username, Password:f.Password,
                    SessionKey:f.SessionKey, ParentRef:f.ParentRef, HardwareID:f.HardwareID,
                    SourceID:f.SourceID||'70', Version:f.Version||'5419', ExchangeID:f.ExchangeID||'4' };
    }
    if (respText){ try{ var j=JSON.parse(respText); if(j.MarketDataToken) C.token=j.MarketDataToken; }catch(e){} }
  }
  var of=self.fetch;
  self.fetch=function(input,init){ var url=(typeof input==='string')?input:(input&&input.url);
    var body=init&&init.body; var p=of.apply(this,arguments);
    return p.then(function(r){ try{ if(/GetUrl\.aspx/i.test(url||'')) r.clone().text().then(function(t){ note(url,typeof body==='string'?body:'',t);}).catch(function(){});}catch(e){} return r; }); };
  var oOpen=XMLHttpRequest.prototype.open, oSend=XMLHttpRequest.prototype.send;
  XMLHttpRequest.prototype.open=function(m,u){ this.__u=u; return oOpen.apply(this,arguments); };
  XMLHttpRequest.prototype.send=function(b){ var s=this;
    this.addEventListener('load',function(){ try{ note(s.__u,typeof b==='string'?b:'',s.responseText);}catch(e){} });
    return oSend.apply(this,arguments); };
})();
"""

CHECK_JS = ("(function(){var c=self.__cap||{};"
            "return (c.session&&c.token)?JSON.stringify({session:c.session,token:c.token}):''})()")

ON_DONE = None      # callable(ok: bool) — giriş penceresi kapandığında çağrılır
ACTIVE = False      # şu anda bir giriş penceresi açık mı


class LoginAborted(Exception):
    """Kullanıcı giriş penceresini kapattı."""


# ------------------------------------------------------------------ giriş penceresi (ayrı süreç)
def run_window(out_path):
    """Giriş penceresini açar; oturum yakalanınca ``out_path`` dosyasına {session, token} yazıp kapanır.
    Çıkış kodu: 0 = yazıldı/kapatıldı, 2 = pywebview yok, 3 = WebView2 başlatılamadı."""
    try:
        import webview
    except Exception as e:  # noqa: BLE001
        print("pywebview yüklenemedi:", repr(e))
        return 2

    win = webview.create_window("Ziraat Matriks girişi — YeşilEkran-ZM", LOGIN_URL, width=1100, height=820)
    state = {"done": False}

    def inject():
        try:
            win.evaluate_js(TAP_JS)
        except Exception:  # noqa: BLE001  (sayfa yükleniyor / pencere kapanıyor)
            pass

    win.events.loaded += inject

    def poll():
        time.sleep(1.0)
        while not state["done"]:
            inject()                                    # TAP_JS tekrar çalıştırılabilir (zaten kuruluysa bir şey yapmaz)
            try:
                v = win.evaluate_js(CHECK_JS)
            except Exception:  # noqa: BLE001
                v = None
            if v:
                try:
                    fd = os.open(out_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                    with os.fdopen(fd, "w", encoding="utf-8") as f:
                        f.write(v)
                    state["done"] = True
                    win.destroy()
                except Exception as e:  # noqa: BLE001
                    print("Oturum yazılamadı:", repr(e))
                return
            time.sleep(0.6)

    try:
        webview.start(poll, private_mode=True, gui="edgechromium")   # özel (geçici) profil: pencere kapanınca silinir
    except Exception as e:  # noqa: BLE001
        print("WebView2 başlatılamadı:", repr(e))
        return 3
    return 0


def _window_command(out_path):
    env = dict(os.environ)
    env["PYINSTALLER_RESET_ENVIRONMENT"] = "1"           # exe içinden başlatılan exe kendi dosyalarını açsın
    if getattr(sys, "frozen", False):
        return [sys.executable, "--login-window", out_path], env, None
    src = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env["PYTHONPATH"] = src + os.pathsep + env.get("PYTHONPATH", "")
    return [sys.executable, "-m", "matriks_wrapper.login", "--window", out_path], env, src


def _write_private(path, content):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(content)


def _run_window_process(out_path, log_path):
    cmd, env, cwd = _window_command(out_path)
    kw = {}
    if sys.platform == "win32":
        kw["creationflags"] = 0x08000000                  # CREATE_NO_WINDOW: pencerenin yanında konsol açılmasın
    with open(log_path, "wb") as log:
        proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, **kw)
        try:
            return proc.wait(LOGIN_TIMEOUT)
        except subprocess.TimeoutExpired:
            proc.kill()
            return -1


async def remote_login(headless=None):
    """Giriş penceresini açar; bitince (başarılı/başarısız) ON_DONE(ok) çağrılır."""
    global ACTIVE
    ACTIVE = True
    ok = False
    try:
        ok = await _login_flow(headless)
        return ok
    finally:
        ACTIVE = False
        cb = ON_DONE
        if cb is not None:
            try:
                cb(ok)
            except Exception as e:  # noqa: BLE001
                print(f"[matriks-login] ON_DONE hatası: {e!r}")


async def _login_flow(headless=None):
    os.makedirs(SECRETS, exist_ok=True, mode=0o700)
    try:
        os.chmod(SECRETS, 0o700)
    except OSError:
        pass
    tmp = tempfile.mkdtemp(prefix="pc_login_")
    out_path, log_path = os.path.join(tmp, "cap.json"), os.path.join(tmp, "window.log")
    print("\n[matriks-login] Giriş penceresi açılıyor… Müşteri no, şifre, captcha ve SMS kodunu pencereye girin.")
    try:
        rc = await asyncio.to_thread(_run_window_process, out_path, log_path)
        cap = None
        if os.path.isfile(out_path):
            try:
                with open(out_path, encoding="utf-8") as f:
                    cap = json.load(f)
            except ValueError:
                cap = None
        if not cap or not cap.get("session"):
            if rc == 3:
                print("[matriks-login] Giriş penceresi açılamadı: Microsoft Edge WebView2 Runtime gerekli "
                      "(Windows 10/11'de genellikle hazır gelir). Yüklemek için: " + WEBVIEW2_URL)
            elif rc == 2:
                print("[matriks-login] pywebview bulunamadı (derlemeye 'pip install pywebview' ile eklenmeli).")
            else:
                print("[matriks-login] Giriş tamamlanmadı (pencere kapatıldı veya oturum yakalanamadı).")
            try:
                with open(log_path, encoding="utf-8", errors="replace") as f:
                    tail = f.read().strip()[-600:]
                if tail and rc not in (0, None):
                    print(tail)
            except OSError:
                pass
            return False
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    _write_private(os.path.join(SECRETS, "session_store.json"), json.dumps(cap["session"], ensure_ascii=False, indent=2))
    if cap.get("token"):
        _write_private(os.path.join(SECRETS, "jwt.txt"), cap["token"])
    print("[matriks-login] Giriş başarılı; oturum .secrets/session_store.json dosyasına kaydedildi.")
    return True


def main():
    if "--window" in sys.argv:
        i = sys.argv.index("--window")
        sys.exit(run_window(sys.argv[i + 1]))
    ok = asyncio.run(remote_login())
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
