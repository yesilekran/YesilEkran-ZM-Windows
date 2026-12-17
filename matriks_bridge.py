# -*- coding: utf-8 -*-
"""
YeşilEkran-ZM <-> Matriks (Ziraat Trader) köprüsü
=============================================
`matriks-wrapper` (senin revize ettiğin sürüm) canlı tick akışını verir. Bu modül:

  * wrapper'ı tembel yükler (Matriks seçilmedikçe hiçbir şey çalışmaz),
  * tick'leri her zaman dilimi için canlı mumlara dönüştürür (OHLCV),
  * geçmiş mumları history.get_bars ile çeker, gerekirse 15dk/30dk/2s/4s/1h/1A/3A'ya toplar,
  * tarayıcıya SSE ile anlık mum gönderir (pinechart_server.py bu modülü kullanır).

Wrapper klasörü (içinde src/matriks_wrapper, .env ve .secrets olan klasör) şu sırayla aranır:
    1) MATRIKS_WRAPPER_DIR ortam değişkeni
    2) uygulama klasöründeki  matriks-wrapper*  klasörü
       (exe olarak çalışırken: exe'nin bulunduğu klasör, script olarak: bu dosyanın klasörü)
Bu klasör MTX_HOME olarak ayarlanır; oturum (.secrets/session_store.json) orada tutulur.

Ortam değişkenleri (hepsi isteğe bağlı):
    MATRIKS_BAR_TIME=auto|start|end   geçmiş mum zamanı bar başlangıcı mı bitişi mi
                                      (auto = veriden otomatik anla; varsayılan)
    MATRIKS_AUCTION_SYNTH=1|0         geçmiş veride 09:55 açılış mumu yoksa günlük açılış
                                      fiyatından üret (varsayılan 1)

Borsa İstanbul pay/endeks seansı (TradingView'deki gibi):
    09:40-09:55 emir toplama (işlem yok) -> 09:55-10:00 açılış eşleşmesi -> 10:00-18:00 sürekli işlem
    -> 18:00-18:10 kapanış seansı. 09:55-10:00 arası eşleşme gün içi grafiklerde ayrı bir
    "09:55" mumu olarak gösterilir (4 saatlikte günün ilk mumuna katılır).
"""
import calendar
import bisect
import datetime as _dt
import glob
import json
import os
import queue
import re
import sys
import threading
import time


def app_dir():
    """Kalıcı uygulama klasörü: exe olarak çalışırken exe'nin yanı, aksi halde bu dosyanın klasörü.
    (PyInstaller --onefile'da __file__ geçici _MEIxxxx klasörünü gösterir; oraya yazılan her şey kapanışta silinir.)"""
    if getattr(sys, "frozen", False):
        return os.path.dirname(os.path.abspath(sys.executable))
    return os.path.dirname(os.path.abspath(__file__))


IST_MS = 3 * 3600 * 1000          # İstanbul = UTC+3 (DST yok)
DAY_MS = 86400000
EPOCH = _dt.date(1970, 1, 1)

TF_SECS = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}
BASE_FOR = {
    "1m": "1min", "3m": "1min", "5m": "5min", "15m": "5min", "30m": "5min",
    "1h": "1hour", "2h": "1hour", "4h": "1hour",
    "1d": "1day", "1w": "1day", "1M": "1day", "3M": "1day",
}
BASE_MS = {"1min": 60000, "5min": 300000, "1hour": 3600000, "1day": DAY_MS}
MAX_WATCH = 700                  # anlık kotasyon için aynı anda abone olunabilecek en çok sembol
RECENT_KEEP = 8                  # grafikte son açılan semboller (akış için abone kalır)
WATCH_TTL = 40                   # izleme listesi sembolü bu kadar sn istenmezse aboneliği düşer
RATIO = {"1m": 1, "3m": 3, "5m": 1, "15m": 3, "30m": 6, "1h": 1, "2h": 2, "4h": 4}   # 1 tf mumu = kaç taban mum
DPB = {"1d": 1.5, "1w": 7.0, "1M": 31.0, "3M": 93.0}                              # tf mumu başına takvim günü (kaba)
BASE_DIR = app_dir()

# Borsa İstanbul pay/endeks seansı (yerel dakika)
AUC_START = 9 * 60 + 55          # açılış eşleşmesi (09:55)
AUC_END = 10 * 60                # sürekli işlem başlangıcı (10:00)
# Döviz / emtia kodları (altın, gümüş, parite...). Sembol listesi yüklenince symbols() burayı tüm 'fx' türüyle doldurur;
# o yüklenmeden önce de çalışsın diye yaygın kodlar hazır. Önek de verilebilir: 'fx:XAUUSD'.
FX_CODES = set("XAUUSD XAGUSD XAUEUR XAGEUR XAUGBP XAGGBP XAGGR XAUXAG XPTUSD XPDUSD XPTTRYGR GLDGR GLDHAS GLDTLKG GLDUSDKG "
               "GLDSCUM GLDSGLDC GLDSGLDT GLDSGLDY GLDATACEYREK GLDATATEK SGLD SCUM SGLDC SGLDT SGLDY BILEZIK GPOR14 GPOR18 "
               "BRENT WTIUSD EURUSD GBPUSD USDJPY USDCHF AUDUSD NZDUSD USDCAD EURGBP EURJPY EURCHF GBPJPY DVZSPOT".split())
BIST_CASH = ("equities", "indices")   # VİOP (futures) / döviz 09:55 kuralına tabi değil
# BIST seansına bağlı OLMAYAN semboller (kripto göstergeleri, yabancı tahvil faizleri): 09:55 kuralı ve BIST mum mantığı uygulanmaz.
# Sembol listesi yüklenince açıklaması kripto/bitcoin/altcoin/ethereum geçen endeks türleri de Bridge.h24'e eklenir.
NON_BIST_RE = re.compile(r"^(BTC_|ETH_|ALTCOIN_|ACTIVE_(CRYPTOCURRENCIES|EXCHANGES|MARKET_PAIRS)|TOTAL_(MARKET_CAP|VOLUME_24H)|GERBOND|USTBOND)")
NON_BIST_DESC_RE = re.compile(r"kripto|bitcoin|altcoin|ethereum", re.I)


def local_min(ts_ms):
    """UTC ms -> İstanbul'da günün dakikası (0..1439)."""
    return int(((ts_ms + IST_MS) % DAY_MS) // 60000)


def day_no(ts_ms):
    """UTC ms -> İstanbul yerel gün numarası (1970'ten beri)."""
    return int((ts_ms + IST_MS) // DAY_MS)


def at_local(day, minute):
    """Yerel gün numarası + günün dakikası -> UTC ms."""
    return day * DAY_MS + minute * 60000 - IST_MS


class BridgeError(Exception):
    def __init__(self, status, msg):
        Exception.__init__(self, msg)
        self.status = status
        self.msg = msg


# ------------------------------------------------------------------ zaman dilimi yardımcıları
def bucket(ts_ms, tf, auction=False):
    """Zaman damgasının ait olduğu mumun başlangıcı. Gün içi: gerçek an; günlük+: UTC gece yarısı (yerel tarih).
    auction=True (BIST pay/endeks, 4s hariç): 09:55-10:00 arası açılış eşleşmesi ayrı '09:55' mumuna düşer."""
    if tf in TF_SECS:
        if auction and AUC_START <= local_min(ts_ms) < AUC_END:
            return at_local(day_no(ts_ms), AUC_START)
        s = TF_SECS[tf] * 1000
        return (ts_ms + IST_MS) // s * s - IST_MS
    days = (ts_ms + IST_MS) // DAY_MS
    d = EPOCH + _dt.timedelta(days=int(days))
    if tf == "1w":
        d = d - _dt.timedelta(days=d.weekday())
    elif tf == "1M":
        d = d.replace(day=1)
    elif tf == "3M":
        d = d.replace(month=3 * ((d.month - 1) // 3) + 1, day=1)
    elif tf != "1d":
        raise BridgeError(400, "Matriks bu zaman dilimini desteklemiyor: %s" % tf)
    return (d - EPOCH).days * DAY_MS


def parse_update_date(s):
    """'2026-06-12T18:10:11.000+03' -> epoch ms (UTC). Çözülemezse None."""
    if not s or not isinstance(s, str):
        return None
    m = re.match(r"^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,3}))?(?:([+-])(\d\d)(?::?(\d\d))?)?$", s.strip())
    if not m:
        return None
    y, mo, d, hh, mi, ss = (int(m.group(i)) for i in range(1, 7))
    ms = int((m.group(7) or "0").ljust(3, "0"))
    off = 3 * 60
    if m.group(8):
        off = int(m.group(9)) * 60 + int(m.group(10) or 0)
        if m.group(8) == "-":
            off = -off
    return (calendar.timegm((y, mo, d, hh, mi, ss)) - off * 60) * 1000 + ms


def split_symbol(raw):
    """Kullanıcı girdisi -> (SEMBOL, tür). Tür: indices/fx/futures/equities. 'idx:XU100', 'fx:USDTRY', 'fut:F_AKBNK0626' ön ekleri desteklenir."""
    s = (raw or "").strip().upper()
    if not s:
        raise BridgeError(400, "Sembol boş")
    kinds = {"IDX": "indices", "FX": "fx", "FUT": "futures", "EQ": "equities"}
    if ":" in s:
        p, rest = s.split(":", 1)
        if p in kinds and rest:
            return rest, kinds[p]
        s = rest or s
    if s.endswith(".IS"):
        s = s[:-3]
    if not re.match(r"^[A-Z0-9_.\-]{1,24}$", s):
        raise BridgeError(400, "Geçersiz sembol: %s" % raw)
    if s.startswith("XU") or s in ("XBANK", "XHOLD", "XKURY", "XTRZM", "XILTM", "XULAS", "XGIDA", "XELKT", "XMADN", "XTEKN"):
        return s, "indices"
    if s.startswith("F_"):
        return s, "futures"
    if (len(s) == 6 and s.endswith("TRY")) or s in FX_CODES or s.startswith(("TCMB_", "MC_", "ME_")):
        return s, "fx"
    return s, "equities"


def locate():
    d = os.environ.get("MATRIKS_WRAPPER_DIR")
    if d and os.path.isdir(d):
        return os.path.abspath(d)
    base = app_dir()          # exe'nin yanı (kalıcı); _MEI geçici klasörüne bakılmaz
    for p in sorted(glob.glob(os.path.join(base, "matriks-wrapper*"))):
        if os.path.isdir(p):
            return p
    return None


class Sub(object):
    def __init__(self, sym, tf):
        self.sym, self.tf = sym, tf
        self.q = queue.Queue(maxsize=500)

    def push(self, ev):
        try:
            self.q.put_nowait(ev)
        except queue.Full:
            try:
                self.q.get_nowait()
                self.q.put_nowait(ev)
            except Exception:  # noqa: BLE001
                pass


class QSub(object):
    """İzleme listesi kotasyon aboneliği: ilgilendiği sembollerden tik gelince 'dirty' olur, SSE döngüsü uyanır."""
    def __init__(self, syms):
        self.syms = list(syms)
        self.dirty = set()
        self.lock = threading.Lock()
        self.ev = threading.Event()

    def mark(self, sym):
        with self.lock:
            self.dirty.add(sym)
        self.ev.set()

    def take(self):
        with self.lock:
            d, self.dirty = self.dirty, set()
        return d


class Bridge(object):
    def __init__(self):
        self.lock = threading.RLock()
        self.mod = None            # matriks_wrapper
        self.hist = None
        self.login_mod = None
        self.on_login_done = None  # callable(ok): sunucu burayı bağlar (giriş sonrası uygulamayı tarayıcıda aç)
        self._feed_t0 = 0.0
        self.err = None
        self.home = None
        self.feed = None
        self.subs = []             # aktif SSE aboneleri
        self.recent = {}           # sembol -> son istek zamanı
        self.kind = {}             # sembol -> tür
        self.h24 = set()           # BIST seansına bağlı olmayan semboller (kripto vb.)
        self._dopen_ts = {}        # sembol -> bugünün günlük açılışının en son çekildiği an
        self._pf_exec = None       # 09:55 mumu için günlük açılışları mum isteğiyle paralel çeken küçük havuz
        self.forming = {}          # (sym, tf) -> {t,o,h,l,c,v}
        self.prev_dq = {}          # sembol -> (yerel gün, son kümülatif günlük adet)
        self.last_tick = 0.0
        self.ticks = 0
        self.applied = None        # son uygulanan watchlist (karşılaştırma için)
        self.watch = {}            # sembol -> son kotasyon isteği (izleme listesi)
        self.fc = {}               # sembol -> besleme kodu (farklıysa)
        self.rev = {}              # besleme kodu -> sembol
        self._tok = None
        self.tok_lock = threading.Lock()
        self._sym = None
        self._dq = {}              # sembol -> (zaman, {last, prev}) günlük kapanış önbelleği
        self._dq_pending = set()
        self._exec = None
        self.bar_mode = os.environ.get("MATRIKS_BAR_TIME", "auto").strip().lower()
        if self.bar_mode not in ("auto", "start", "end"):
            self.bar_mode = "auto"
        self._lbl = {}             # taban -> True (bitiş etiketli) / False (başlangıç etiketli), auto'da veriden öğrenilir
        self.synth = os.environ.get("MATRIKS_AUCTION_SYNTH", "1").strip() not in ("0", "false", "no", "off")
        self._dopen = {}           # sembol -> {yerel gün: günlük açılış}  (09:55 mumu üretmek için)
        self.qsubs = []            # izleme listesi kotasyon akışı aboneleri (QSub)
        self._qint = {}            # sembol -> (QSub, ...)   (kilitsiz okunur; değişince yeni sözlük atanır)
        self._chart_syms = frozenset()   # mum akışı/oluşan mum olan semboller (kilitsiz okunur)
        self.bg = False            # Android: uygulama arka planda -> yalnız alarm sembollerine abone ol (mobil veri tasarrufu)
        self.alarm_syms = set()    # arka plan alarm izleyicisinin sembolleri
        self.alarm_on = False      # alarm sembolleri şu an abone mi (aralıklı sorgulamada yalnız kısa pencerede)
        self.sym_t = {}            # sembol -> son güncelleme zamanı (aralıklı sorgulama tazeliği için)
        self.rng = {}              # sembol -> [en düşük, en yüksek] tik fiyatı (son okumadan beri; arka plan alarmı kesişimi kaçırmasın)

    # ---------------------------------------------------------- yükleme
    def load(self):
        with self.lock:
            if self.mod is not None:
                return self.mod
            home = locate()
            if home is None:
                self.err = ("matriks-wrapper klasörü bulunamadı. Klasörü uygulamanın (exe / pinechart_server.py) yanına koyun "
                            "(adı 'matriks-wrapper' ile başlasın) veya MATRIKS_WRAPPER_DIR ayarlayın.")
                raise BridgeError(503, self.err)
            self.home = home
            os.environ.setdefault("MTX_HOME", home)
            src = os.path.join(home, "src")
            if os.path.isdir(os.path.join(src, "matriks_wrapper")) and src not in sys.path:
                sys.path.insert(0, src)
            try:
                import matriks_wrapper as mw
                from matriks_wrapper import history as hist
                from matriks_wrapper import login as login_mod
            except Exception as e:  # noqa: BLE001
                self.err = ("matriks_wrapper yüklenemedi: %s: %s — gerekli paketler: pip install websockets protobuf requests pywebview"
                            % (type(e).__name__, e))
                raise BridgeError(503, self.err)
            login_mod.ON_DONE = self._login_done        # giriş penceresi kapanınca sunucuya haber ver
            self.mod, self.hist, self.login_mod, self.err = mw, hist, login_mod, None
            return mw

    def _login_done(self, ok):
        cb = self.on_login_done
        if cb is not None:
            cb(ok)

    def has_session(self):
        sf = self.session_file()
        return bool(sf and os.path.exists(sf))

    def session_file(self):
        root = None
        try:
            root = self.mod.config.ROOT
        except Exception:  # noqa: BLE001
            root = self.home or locate()
        return os.path.join(root, ".secrets", "session_store.json") if root else None

    def _rebuild_chart_syms(self):
        """self.lock altında çağır: mum/akış ilgisi olan sembol kümesini yenile."""
        self._chart_syms = frozenset(set(k[0] for k in self.forming) | set(x.sym for x in self.subs))

    def _rebuild_qint(self):
        """self.lock altında çağır: sembol -> kotasyon aboneleri tablosunu yenile."""
        d = {}
        for qs in self.qsubs:
            for s in qs.syms:
                d.setdefault(s, []).append(qs)
        self._qint = {k: tuple(v) for k, v in d.items()}

    def _bist_cash(self, sym):
        """BIST pay/endeks seansı kuralları (09:55 açılış eşleşmesi, mum etiketi) bu sembole uygulanmalı mı? Kripto vb. hariç."""
        if sym in self.h24 or NON_BIST_RE.match(sym or ""):
            return False
        return self.kind.get(sym, "equities") in BIST_CASH

    def _auc(self, sym, tf):
        """Bu sembol/zaman diliminde 09:55 açılış mumu ayrı gösterilsin mi?"""
        return tf in TF_SECS and tf != "4h" and self._bist_cash(sym)

    # ---------------------------------------------------------- watchlist / feed
    def _watchlist(self):
        now = time.time()
        if self.bg:
            # Uygulama arka planda: grafik / izleme listesi / son semboller abonelikleri bırakılır; yalnız alarm sembolleri
            # (ve yalnız izleyici "açık" dediği anlarda) abone kalır. Ön plana dönünce tam liste yeniden kurulur.
            syms = set(self.alarm_syms) if self.alarm_on else set()
        else:
            syms = set(x.sym for x in self.subs)
            for s, _ in sorted(self.recent.items(), key=lambda kv: -kv[1])[:RECENT_KEEP]:
                syms.add(s)
            for s in [k for k, t in self.watch.items() if now - t > WATCH_TTL]:
                self.watch.pop(s, None)
            for s in sorted(self.watch, key=lambda k: -self.watch[k]):
                if len(syms) >= MAX_WATCH:
                    break
                syms.add(s)
        wl = {k: [] for k in ("indices", "fx", "equities", "futures", "options", "warrants", "structured",
                              "certificates", "spreads", "bonds")}
        for s in sorted(syms):
            wl[self.kind.get(s, "equities")].append(self.fc.get(s, s))
        return wl

    def _apply_watchlist(self):
        wl = self._watchlist()
        key = tuple(sorted((k, tuple(v)) for k, v in wl.items()))
        if self.feed is None:
            return
        if key == self.applied:
            return
        self.applied = key
        try:
            self.feed.set_watchlist(wl)
        except Exception as e:  # noqa: BLE001
            print("[matriks] watchlist güncellenemedi:", repr(e))

    def start(self, symbol=None):
        mw = self.load()
        with self.lock:
            if symbol:
                s, k = split_symbol(symbol)
                self.kind[s] = k
                self.recent[s] = time.time()
            if self.feed is not None and not self.feed.is_alive():
                self.feed = None           # ölmüş: yeniden başlat
                self.applied = None
            elif (self.feed is not None and not self.has_session() and time.time() - self._feed_t0 > 20
                  and not getattr(self.login_mod, "ACTIVE", False)):
                # oturum yok ve giriş penceresi kapalı (iptal/kapatıldı): besleme boşuna bekler -> yeniden başlat, giriş yeniden açılsın
                old, self.feed, self.applied = self.feed, None, None
                try:
                    old.stop(timeout=1)
                except Exception as e:  # noqa: BLE001
                    print("[matriks] eski besleme durdurulamadı:", repr(e))
            if self.feed is None:
                self._feed_t0 = time.time()
                if not self.recent:
                    self.recent["XU100"] = time.time()
                    self.kind["XU100"] = "indices"
                wl = self._watchlist()
                self.applied = tuple(sorted((k, tuple(v)) for k, v in wl.items()))
                self.feed = mw.MatriksFeed(watchlist=wl, on_update=self._on_update, headless=False)
                self.feed.start_in_thread()
            else:
                self._apply_watchlist()
        return self.status()

    def set_background(self, flag):
        """Android: uygulama arka plana geçti/döndü. Arka planda yalnız alarm sembolleri abone kalır."""
        with self.lock:
            flag = bool(flag)
            if self.bg == flag:
                return
            self.bg = flag
            if self._live():
                self._apply_watchlist()

    def take_range(self, sym):
        """Son okumadan beri görülen [en düşük, en yüksek] tik fiyatı (yoksa None) ve sıfırlar."""
        return self.rng.pop(sym, None)

    def set_alarm_symbols(self, raws, active):
        """Arka plan alarm izleyicisi: izlenecek semboller ve şu an canlı abone olunsun mu."""
        clean = set()
        for raw in raws:
            try:
                s, k = split_symbol(raw)
            except BridgeError:
                continue
            self.kind.setdefault(s, k)
            clean.add(s)
        with self.lock:
            self.alarm_syms = clean
            self.alarm_on = bool(active)
            if self.bg and self._live():
                self._apply_watchlist()

    def stop(self):
        with self.lock:
            f, self.feed = self.feed, None
            self.applied = None
        if f is not None:
            try:
                f.stop(timeout=5)
            except Exception as e:  # noqa: BLE001
                print("[matriks] durdurma hatası:", repr(e))

    # ---------------------------------------------------------- tick -> mum
    def _on_update(self, symbol, root, data):
        try:
            if not symbol or not isinstance(data, dict):
                return
            fcode = symbol
            symbol = self.rev.get(fcode, fcode)
            self.sym_t[symbol] = time.time()
            if symbol in self.alarm_syms:
                p_ = data.get("last")
                if isinstance(p_, (int, float)) and p_ > 0:
                    r_ = self.rng.get(symbol)
                    if r_ is None:
                        self.rng[symbol] = [p_, p_]
                    else:
                        if p_ < r_[0]:
                            r_[0] = p_
                        if p_ > r_[1]:
                            r_[1] = p_
            qs = self._qint.get(symbol)            # izleme listesi akışı: sembol değişti, SSE döngüsünü uyandır
            if qs:
                for q_ in qs:
                    q_.mark(symbol)
            if symbol not in self._chart_syms:     # kilitsiz hızlı çıkış (her tik için kilit/tarama yok)
                return
            snap = self.feed.snapshot(fcode) if self.feed is not None else None
            snap = snap or data
            last = snap.get("last")
            if not isinstance(last, (int, float)) or last <= 0:
                return
            ts = parse_update_date(data.get("updateDate") or snap.get("updateDate")) or int(time.time() * 1000)
            dq = snap.get("dailyQuantity")
            delta, first = 0.0, False
            if isinstance(dq, (int, float)):
                with self.lock:
                    prev = self.prev_dq.get(symbol)            # (yerel gün, kümülatif günlük adet)
                    self.prev_dq[symbol] = (day_no(ts), dq)
                if prev is None or prev[0] != day_no(ts) or dq < prev[1]:
                    # günün ilk tiki (ör. 09:55 açılış eşleşmesi): o ana kadarki günlük adet = bu tikin hacmi
                    delta, first = float(dq), True
                else:
                    delta = float(dq - prev[1])
            if self._bist_cash(symbol) and local_min(ts) < AUC_START \
                    and day_no(ts) == day_no(int(time.time() * 1000)):
                return       # 09:55 öncesi (emir toplama) gerçek işlem yok: teorik fiyat mum oluşturmasın
            self.last_tick = time.time()
            self.ticks += 1
            q = {"last": last, "bid": snap.get("bid"), "ask": snap.get("ask"), "prev": snap.get("dayClose")}
            with self.lock:
                tfs = set(k[1] for k in self.forming if k[0] == symbol) | set(s.tf for s in self.subs if s.sym == symbol)
                for tf in tfs:
                    bar = self._fold(symbol, tf, ts, float(last), delta, first)
                    if bar is None:
                        continue
                    ev = dict(bar, symbol=symbol, tf=tf, q=q)
                    for s in self.subs:
                        if s.sym == symbol and s.tf == tf:
                            s.push(ev)
        except Exception as e:  # noqa: BLE001
            print("[matriks] tick işlenemedi:", repr(e))

    def _fold(self, sym, tf, ts, price, vol, first=False):
        t = bucket(ts, tf, self._auc(sym, tf))
        cur = self.forming.get((sym, tf))
        if first and cur is not None and t == cur["t"]:
            vol = 0.0          # mum geçmişten geldi: günün o ana kadarki hacmi zaten içinde, iki kez sayma
        if cur is None or t > cur["t"]:
            cur = {"t": t, "o": price, "h": price, "l": price, "c": price, "v": max(0.0, vol)}
            self.forming[(sym, tf)] = cur
        elif t == cur["t"]:
            cur["h"] = max(cur["h"], price)
            cur["l"] = min(cur["l"], price)
            cur["c"] = price
            cur["v"] += max(0.0, vol)
        else:
            return None                      # eski tick, mum kapanmış
        return dict(cur)

    # ---------------------------------------------------------- geçmiş
    def token(self, force=False):
        """Geçmiş/sembol istekleri için JWT; her istekte yeniden üretmek yavaş olduğundan 45 dk önbellekte tutulur."""
        with self.tok_lock:
            if force or not self._tok or time.time() > self._tok[1]:
                tok, _lic = self.mod.mint_token()
                self._tok = (tok.strip(), time.time() + 45 * 60)
            return self._tok[0]

    def _history(self, sym, base, **kw):
        for attempt in (0, 1):
            try:
                return self.hist.get_bars(sym, base, token=self.token(force=attempt == 1), **kw)
            except Exception as e:  # noqa: BLE001
                m = str(e)
                if attempt == 0 and ("401" in m or "403" in m or "nauthorized" in m):
                    continue
                raise

    def need_session(self):
        sf = self.session_file()
        if sf and not os.path.exists(sf):
            raise BridgeError(401, "Matriks oturumu yok. Önce Matriks'i başlatıp açılan tarayıcı penceresinde giriş yapın.")

    def bars(self, symbol, tf, count=300, before=None, track=True):
        """count adet mum döndürür. before (ms) verilirse o mumdan ÖNCEKİ mumlar (geriye doğru sayfalama)."""
        self.load()
        s, k = split_symbol(symbol)
        base = BASE_FOR.get(tf)
        if not base:
            raise BridgeError(400, "Matriks bu zaman dilimini desteklemiyor: %s" % tf)
        self.need_session()
        count = max(20, min(int(count or 300), 1000))
        if track:
            with self.lock:
                self.kind.setdefault(s, k)
                self.recent[s] = time.time()
                if len(self.recent) > 60:
                    for x in sorted(self.recent, key=self.recent.get)[:20]:
                        self.recent.pop(x, None)
        start_ms = None
        dq_fut = None
        try:
            if base == "1day":
                now_ms = int(time.time() * 1000)
                end = EPOCH + _dt.timedelta(days=int((now_ms + IST_MS) // DAY_MS)) if before is None \
                    else EPOCH + _dt.timedelta(days=int((before + IST_MS) // DAY_MS) - 1)
                span = min(int(count * DPB[tf]) + 10, 365 * 30)
                start = end - _dt.timedelta(days=span)
                start_ms = (start - EPOCH).days * DAY_MS
                raw = self._history(s, base, start=start.isoformat(), end=end.isoformat())
                want, base_n = count, None
            else:
                ratio = RATIO[tf]
                want = min(count, 900 // ratio)
                base_n = min(900, want * ratio + ratio)
                kw = {"count": base_n}
                if before is not None:
                    shift = BASE_MS[base] if self._end_label(base) else 0
                    kw["timestamp"] = int(before) - 1 + shift      # bitiş etiketliyse sınırdaki mum kaçmasın
                if self.synth and self._auc(s, tf):
                    # 09:55 mumu için günlük açılışlar, mum isteğinin ARDINDAN değil onunla AYNI ANDA çekilir (önbelleğe yazılır)
                    ref = day_no(int(time.time() * 1000) if before is None else int(before))
                    span = int(base_n * BASE_MS[base] / (7 * 3600 * 1000.0) * 1.5) + 4
                    dq_fut = self._pfpool().submit(self._daily_opens, s, ref - span, ref)
                raw = self._history(s, base, **kw)
        except BridgeError:
            raise
        except Exception as e:  # noqa: BLE001
            msg = "%s: %s" % (type(e).__name__, e)
            if "SessionExpired" in msg or "401" in msg or "403" in msg:
                raise BridgeError(401, "Matriks oturumu geçersiz/doldu. Matriks'i yeniden başlatıp giriş yapın. (%s)" % msg[:120])
            raise BridgeError(502, "Matriks geçmiş veri hatası — " + msg[:200])
        kind = "h24" if (s in self.h24 or NON_BIST_RE.match(s)) else self.kind.get(s, k)   # kripto vb.: BIST mum mantığı yok
        out = self.aggregate(raw, tf, base, kind=kind, auction=self._auc(s, tf))
        if dq_fut is not None:
            try:
                dq_fut.result(timeout=30)
            except Exception:  # noqa: BLE001
                pass
        if self.synth and base != "1day" and self._auc(s, tf):
            self._synth_auction(s, out, tf, page_cut=len(raw) >= (base_n or 0))
        ts = out["t"]
        if before is not None:
            cut = 0
            while cut < len(ts) and ts[cut] < before:
                cut += 1
            for key in ("t", "o", "h", "l", "c", "v"):
                out[key] = out[key][:cut]
        # kesilmiş (eksik) ilk mumu at: bir sonraki sayfa onu tam olarak getirir
        partial = False
        if len(out["t"]) > 1:
            if base == "1day":
                partial = tf in ("1w", "1M", "3M") and out["t"][0] < start_ms
            else:
                partial = tf not in ("1m", "5m", "1h") and len(raw) >= base_n
        if partial:
            for key in ("t", "o", "h", "l", "c", "v"):
                out[key] = out[key][1:]
        for key in ("t", "o", "h", "l", "c", "v"):
            out[key] = out[key][-want:]
        if not out["t"]:
            if before is not None:
                out.update(symbol=s, tf=tf, q=None, source="matriks", end=True)
                return out
            raise BridgeError(404, "%s için Matriks'te mum bulunamadı" % s)
        q = None
        if before is None and track:
            with self.lock:
                snap = self.feed.snapshot(self.fc.get(s, s)) if self.feed is not None else None
                cur = {"t": out["t"][-1], "o": out["o"][-1], "h": out["h"][-1], "l": out["l"][-1], "c": out["c"][-1], "v": out["v"][-1]}
                self.forming[(s, tf)] = cur       # canlı mum geçmişin son mumundan devam eder
                self._rebuild_chart_syms()
                if snap and isinstance(snap.get("last"), (int, float)) and snap["last"] > 0:
                    q = {"last": snap["last"], "bid": snap.get("bid"), "ask": snap.get("ask"), "prev": snap.get("dayClose")}
        out.update(symbol=s, tf=tf, q=q, source="matriks")
        return out

    def bars_span(self, symbol, tf, total=None, start_ms=None, end_ms=None, warm=0, track=True, max_pages=80):
        """Birden çok sayfayı geriye doğru birleştirir.
        total   : en son `total` mumu getir (grafik ilk yükleme / tarama).
        start_ms/end_ms/warm : [start_ms, end_ms] aralığını kapsayacak şekilde, başlangıçtan önce en az `warm` mum (ısınma) ile getir;
                  veri end_ms'de biter (bitişten sonraki mumlar dahil edilmez)."""
        total = min(int(total), 30000) if total else None
        warm = max(0, int(warm or 0))
        acc, pages = None, 0
        before = int(end_ms) + 1 if end_ms is not None else None
        while True:
            r = self.bars(symbol, tf, count=1000, before=before, track=track and before is None)
            if acc is None:
                acc = r
            else:
                for key in ("t", "o", "h", "l", "c", "v"):
                    acc[key] = r[key] + acc[key]
            pages += 1
            if r.get("end") or not r["t"]:
                break
            if total is not None and len(acc["t"]) >= total:
                break
            if start_ms is not None and bisect.bisect_left(acc["t"], int(start_ms)) >= warm:
                break
            if total is None and start_ms is None:
                break
            if pages >= max_pages:
                break
            before = acc["t"][0]
        if total is not None:
            for key in ("t", "o", "h", "l", "c", "v"):
                acc[key] = acc[key][-total:]
        acc.pop("end", None)
        acc["pages"] = pages
        return acc

    # ---------------------------------------------------------- sembol listesi + kotasyon
    def symbols(self):
        """BIST hisseleri + endeksler (Matriks sembol ana verisi). 6 saat önbellek; ağ yoksa son dosya."""
        self.load()
        self.need_session()
        now = time.time()
        with self.lock:
            if self._sym and now - self._sym[0] < 6 * 3600:
                return self._sym[1]
        path = os.path.join(self.home or BASE_DIR, "matriks_symbols.json")      # matriks-wrapper-main klasörünün içi (kalıcı)
        data = None
        try:
            rows = self.mod.normalize_symbols(self.mod.fetch_symbols(token=self.token()))
            items = []
            for r in rows:
                if r.get("deleted") or r.get("type") not in ("equity", "index", "fx") or not r.get("symbol"):
                    continue
                e = {"s": r["symbol"], "d": (r.get("description") or "")[:60], "t": "I" if r["type"] == "index" else "X" if r["type"] == "fx" else "S",
                     "ix": [str(x) for x in (r.get("indices") or [])][:12]}
                if r.get("feed_code") and r["feed_code"] != r["symbol"]:
                    e["fc"] = r["feed_code"]
                items.append(e)
            items.sort(key=lambda e: (e["t"], e["s"]))
            data = {"at": int(now), "items": items}
            data["items"] = self._drop_temerrut(items)
            try:
                with open(path + ".tmp", "w", encoding="utf-8") as f:
                    json.dump(data, f, ensure_ascii=False)
                os.replace(path + ".tmp", path)
            except OSError:
                pass
        except Exception as ex:  # noqa: BLE001
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
            except Exception:  # noqa: BLE001
                raise BridgeError(502, "Matriks sembol listesi alınamadı — %s: %s" % (type(ex).__name__, str(ex)[:160]))
        data = dict(data, items=self._drop_temerrut(data["items"]))      # eski önbellek dosyasında kalmış olsa da ele
        with self.lock:
            for e in data["items"]:
                if e["t"] == "X":
                    FX_CODES.add(e["s"])
                    self.kind[e["s"]] = "fx"
                else:
                    self.kind.setdefault(e["s"], "indices" if e["t"] == "I" else "equities")
                    if e["t"] == "I" and NON_BIST_DESC_RE.search(e.get("d") or ""):
                        self.h24.add(e["s"])
                # Besleme kodu yalnız endeks türünde (ör. fon endeksleri AKBYS_G -> AKBYS_CFCPTLUS) kullanılır.
                # Hisselerde sSC (AKBNK.E) abonelikte REDDEDİLİYOR; konu kodu sC (AKBNK) olmalı.
                if e.get("fc") and e["t"] == "I":
                    self.fc[e["s"]] = e["fc"]
                    self.rev[e["fc"]] = e["s"]
            self._sym = (now, data)
        return data

    @staticmethod
    def _drop_temerrut(items):
        """'AKBNKT' gibi temerrüt (TE TEMERRUT) kodlarını listeden çıkar: canlı veri vermiyorlar."""
        return [e for e in items if not (e.get("t") == "S" and "TEMERRUT" in (e.get("d") or "").upper())]

    def _fill_daily(self, s):
        """Canlı tik gelmeyen sembol için (piyasa kapalı/yeni abonelik) son iki günlük kapanıştan fiyat + önceki kapanış."""
        try:
            raw = self._history(s, "1day", count=3)
            cl = [b.get("close") for b in raw if isinstance(b.get("close"), (int, float)) and b["close"] > 0]
            if len(cl) >= 2:
                self._dq[s] = (time.time(), {"last": cl[-1], "prev": cl[-2]})
            elif cl:
                self._dq[s] = (time.time(), {"last": cl[-1], "prev": None})
        except Exception:  # noqa: BLE001
            self._dq[s] = (time.time() - 100, None)      # kısa süre sonra yeniden dene
        finally:
            self._dq_pending.discard(s)
            for q_ in self._qint.get(s, ()):
                q_.mark(s)

    def _quote_of(self, s, live, now):
        """Tek sembol kotasyonu: canlı tik varsa o, yoksa son günlük kapanış. Eksik önceki kapanış için arka planda doldurur."""
        snap = self.feed.snapshot(self.fc.get(s, s)) if live else None
        d = self._dq.get(s)
        dd = d[1] if d and d[1] else None
        last = snap.get("last") if snap else None
        prev = snap.get("dayClose") if snap else None
        res = None
        if isinstance(last, (int, float)) and last > 0:
            if not (isinstance(prev, (int, float)) and prev > 0) and dd:
                prev = dd.get("prev")
            res = {"last": last, "prev": prev, "bid": snap.get("bid"), "ask": snap.get("ask")}
            if (not isinstance(prev, (int, float)) or prev <= 0) and s not in self._dq_pending and (not d or now - d[0] > 1800):
                self._dq_pending.add(s)
                self._pool().submit(self._fill_daily, s)
        else:
            if dd:
                res = {"last": dd["last"], "prev": dd["prev"], "bid": None, "ask": None, "eod": 1}
            if (not d or now - d[0] > 1800) and s not in self._dq_pending and len(self._dq_pending) < 80:
                self._dq_pending.add(s)
                self._pool().submit(self._fill_daily, s)
        return res

    def _live(self):
        return self.feed is not None and self.feed.is_alive()

    def quotes(self, syms):
        """İstenen sembollerin fiyatı + günlük değişim için önceki kapanış. Canlı tik varsa o, yoksa son günlük kapanışlar.
        Bu semboller canlı akışa abone edilir (WATCH_TTL sn). (Yoklama yolu; tarayıcı normalde quote_subscribe akışını kullanır.)"""
        out = {}
        sf = self.session_file()
        if sf and not os.path.exists(sf):
            return out
        now = time.time()
        clean = []
        for raw in syms[:MAX_WATCH]:
            try:
                clean.append(split_symbol(raw))
            except BridgeError:
                continue
        live = self._live()
        if live:
            with self.lock:
                for s, k in clean:
                    self.kind.setdefault(s, k)
                    self.watch[s] = now
                self._apply_watchlist()
        for s, _ in clean:
            r = self._quote_of(s, live, now)
            if r is not None:
                out[s] = r
        return out

    # ---------------------------------------------------------- izleme listesi kotasyon akışı (SSE)
    def quote_subscribe(self, syms):
        """İzleme listesi için anlık kotasyon akışı: semboller hemen canlı akışa abone edilir, değişenler itilir."""
        self.load()
        self.need_session()
        clean, seen = [], set()
        for raw in syms[:MAX_WATCH]:
            try:
                s, k = split_symbol(raw)
            except BridgeError:
                continue
            if s not in seen:
                seen.add(s)
                clean.append((s, k))
        qs = QSub([s for s, _ in clean])
        now = time.time()
        with self.lock:
            for s, k in clean:
                self.kind.setdefault(s, k)
                self.watch[s] = now
            self.qsubs.append(qs)
            self._rebuild_qint()
            if self._live():
                self._apply_watchlist()
        return qs

    def quote_unsubscribe(self, qs):
        with self.lock:
            if qs in self.qsubs:
                self.qsubs.remove(qs)
            self._rebuild_qint()

    def quote_touch(self, qs):
        """Açık akıştaki sembolleri WATCH_TTL dolmadan canlı abonelikte tut."""
        now = time.time()
        with self.lock:
            for s in qs.syms:
                self.watch[s] = now

    def quote_batch(self, qs, only=None):
        """Verilen (ya da tüm) semboller için güncel kotasyonlar."""
        out = {}
        now = time.time()
        live = self._live()
        for s in (only if only is not None else qs.syms):
            r = self._quote_of(s, live, now)
            if r is not None:
                out[s] = r
        return out

    def _pfpool(self):
        if self._pf_exec is None:
            from concurrent.futures import ThreadPoolExecutor
            self._pf_exec = ThreadPoolExecutor(max_workers=3, thread_name_prefix="mtx-pf")
        return self._pf_exec

    def _pool(self):
        if self._exec is None:
            from concurrent.futures import ThreadPoolExecutor
            self._exec = ThreadPoolExecutor(max_workers=4, thread_name_prefix="mtx-dq")
        return self._exec

    def _end_label(self, base):
        """Matriks gün içi mum zamanı bitiş mi? (mod: start/end/auto)"""
        if base == "1day" or self.bar_mode == "start":
            return False
        if self.bar_mode == "end":
            return True
        return bool(self._lbl.get(base, False))

    def _detect_label(self, raw, base, kind):
        """auto modda BIST pay/endeks verisinden etiket türünü öğren.
        Kanıtlar:  1dk/5dk: 18:10 etiketli mum -> bitiş;  09:55 etiketli mum -> başlangıç.
                   1saat  : 19:00 etiketli mum -> bitiş;  09:00 etiketli mum -> başlangıç."""
        if self.bar_mode != "auto" or base == "1day" or base in self._lbl or kind not in BIST_CASH:
            return
        mins = set()
        for b in raw:
            t = b.get("time")
            if isinstance(t, (int, float)):
                mins.add(local_min(int(t)))
        if base == "1hour":
            end_ev, start_ev = 19 * 60 in mins, 9 * 60 in mins
        else:
            end_ev, start_ev = 18 * 60 + 10 in mins, AUC_START in mins
        if end_ev != start_ev:
            self._lbl[base] = end_ev
            print("[matriks] %s mum zamanı: %s etiketli (otomatik)" % (base, "bitiş" if end_ev else "başlangıç"))

    def _synth_auction(self, sym, out, tf, page_cut=False):
        """Geçmişte 09:55 açılış mumu olmayan günlere, günlük açılış (açılış seansı fiyatı) ile 09:55 mumu ekle.
        (Matriks açılış eşleşmesini 10:00 mumuna katıyorsa hacmi o mumda kalır.)"""
        T = out["t"]
        if not T:
            return
        firsts, has = {}, set()
        for t in T:
            d, m = day_no(t), local_min(t)
            if m == AUC_START:
                has.add(d)
            if d not in firsts:
                firsts[d] = t
        first_day = day_no(T[0])
        need = [d for d, t in firsts.items()
                if d not in has and local_min(t) == AUC_END and not (page_cut and d == first_day)]
        if not need:
            return
        opens = self._daily_opens(sym, min(need), max(need))
        add = [(at_local(d, AUC_START), opens[d]) for d in need if opens.get(d)]
        if not add:
            return
        rows = list(zip(T, out["o"], out["h"], out["l"], out["c"], out["v"]))
        rows += [(t, p, p, p, p, 0.0) for t, p in add]
        rows.sort(key=lambda r: r[0])
        for i, key in enumerate(("t", "o", "h", "l", "c", "v")):
            out[key] = [r[i] for r in rows]

    def _daily_opens(self, sym, d0, d1):
        """Yerel gün -> günlük açılış fiyatı (önbellekli; bugün her seferinde tazelenir)."""
        cache = self._dopen.setdefault(sym, {})
        today = day_no(int(time.time() * 1000))
        fresh = time.time() - self._dopen_ts.get(sym, 0) < 120      # bugünün açılışı en fazla 2 dk'da bir tazelenir
        miss = [d for d in range(d0, d1 + 1) if d not in cache or (d >= today and not fresh)]
        if miss:
            try:
                start = EPOCH + _dt.timedelta(days=min(miss) - 1)
                end = EPOCH + _dt.timedelta(days=max(miss) + 1)
                raw = self._history(sym, "1day", start=start.isoformat(), end=end.isoformat())
                got = {}
                for b in raw:
                    t, o = b.get("time"), b.get("open")
                    if t is not None and isinstance(o, (int, float)) and o > 0:
                        got[bucket(int(t), "1d") // DAY_MS] = float(o)
                for d in miss:
                    cache[d] = got.get(d)
                self._dopen_ts[sym] = time.time()
                if len(cache) > 4000:
                    for d in sorted(cache)[:2000]:
                        cache.pop(d, None)
            except Exception as e:  # noqa: BLE001
                print("[matriks] günlük açılış alınamadı (%s): %r" % (sym, e))
        return {d: cache.get(d) for d in range(d0, d1 + 1)}

    def aggregate(self, raw, tf, base, kind="equities", auction=False):
        cash = kind in BIST_CASH and base != "1day"
        if cash:
            self._detect_label(raw, base, kind)
        shift = BASE_MS[base] if self._end_label(base) else 0
        keys, rows = [], {}
        for b in raw:
            t, o, h, l, c = b.get("time"), b.get("open"), b.get("high"), b.get("low"), b.get("close")
            if t is None or not all(isinstance(x, (int, float)) and x > 0 for x in (o, h, l, c)):
                continue
            vol = b.get("quantity")
            if not isinstance(vol, (int, float)):
                vol = b.get("volume") if isinstance(b.get("volume"), (int, float)) else 0
            st = int(t) - shift                         # mumun başlangıcı
            if cash:
                m = local_min(st)
                # açılış eşleşmesini (09:55-10:00) kapsayıp daha önce başlayan mum (ör. 1 saatlik 09:00) -> 09:55
                if m < AUC_START < m + BASE_MS[base] // 60000:
                    st = at_local(day_no(st), AUC_START)
            key = bucket(st, tf, auction)
            r = rows.get(key)
            if r is None:
                rows[key] = [float(o), float(h), float(l), float(c), float(vol)]
                keys.append(key)
            else:
                r[1] = max(r[1], h)
                r[2] = min(r[2], l)
                r[3] = float(c)
                r[4] += vol
        keys.sort()
        return {"t": keys, "o": [rows[k][0] for k in keys], "h": [rows[k][1] for k in keys],
                "l": [rows[k][2] for k in keys], "c": [rows[k][3] for k in keys], "v": [rows[k][4] for k in keys]}

    # ---------------------------------------------------------- abonelik (SSE)
    def subscribe(self, symbol, tf):
        if tf not in BASE_FOR:
            raise BridgeError(400, "Matriks bu zaman dilimini desteklemiyor: %s" % tf)
        s, k = split_symbol(symbol)
        sub = Sub(s, tf)
        with self.lock:
            self.kind[s] = k
            self.recent[s] = time.time()
            self.subs.append(sub)
            self._rebuild_chart_syms()
            self._apply_watchlist()
            cur = self.forming.get((s, tf))
            if cur is not None:
                sub.push(dict(cur, symbol=s, tf=tf, q=None))
        return sub

    def unsubscribe(self, sub):
        with self.lock:
            if sub in self.subs:
                self.subs.remove(sub)
            if not any(x.sym == sub.sym and x.tf == sub.tf for x in self.subs):
                self.forming.pop((sub.sym, sub.tf), None)
            self._rebuild_chart_syms()

    # ---------------------------------------------------------- durum
    def status(self):
        st = {"available": locate() is not None, "state": "off", "message": "", "symbols": [], "ticks": self.ticks,
              "lastTickAge": None, "home": self.home or locate(),
            "barTime": {b: ("end" if self._end_label(b) else "start") for b in ("1min", "5min", "1hour")}}
        if self.mod is None:
            if not st["available"]:
                st.update(state="unavailable", message="matriks-wrapper klasörü bulunamadı")
            if self.err:
                st.update(state="unavailable", message=self.err)
            return st
        sf = self.session_file()
        st["session"] = bool(sf and os.path.exists(sf))
        with self.lock:
            st["symbols"] = sorted(set(s.sym for s in self.subs) | set(self.recent))
            feed = self.feed
        if feed is None:
            st["state"] = "off"
        elif not feed.is_alive():
            st.update(state="dead", message="Matriks bağlantı iş parçacığı durdu; yeniden başlatın")
        elif not st["session"]:
            st.update(state="login", message="Açılan giriş penceresinde müşteri no, şifre, captcha + SMS ile giriş yapın")
        else:
            age = (time.time() - self.last_tick) if self.last_tick else None
            st["lastTickAge"] = age
            if age is not None and age < 120:
                st["state"] = "live"
            elif age is not None:
                st.update(state="idle", message="Son veri %d sn önce (piyasa kapalı olabilir)" % int(age))
            else:
                st["state"] = "connecting"
        try:
            st["licences"] = [l.get("LicenseCode") for l in (feed.licences if feed else [])]
        except Exception:  # noqa: BLE001
            pass
        return st


BRIDGE = Bridge()
