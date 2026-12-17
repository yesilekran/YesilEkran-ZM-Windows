"""Config (.env, endpoints) and topic-building rules."""
import os

# Runtime home: where .env and .secrets/ live. Defaults to the current
# working directory so the package is portable; override with MTX_HOME when embedding.
ROOT = os.path.abspath(os.environ.get("MTX_HOME", os.getcwd()))


def _load_dotenv(path=None):
    """Minimal .env loader (no dependency): KEY=VALUE lines into os.environ (without overriding)."""
    path = path or os.path.join(ROOT, ".env")
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        os.environ.setdefault(k, v)


_load_dotenv()

ORIGIN = os.environ.get("MTX_ORIGIN", "https://ziraatyatirim.matrikswebtrader.com")
ISSUER = os.environ.get("MTX_ISSUER", "ZRTYAT")
DISCO_URL = os.environ.get("MTX_DISCO_URL", "https://disco.matriksdata.com/disco-v2.json")
MQTT_USERNAME = os.environ.get("MTX_MQTT_USERNAME", "JTW")


def load_token():
    """Current MQTT password (JWT). Until track-4 auto-refresh, from env or .secrets/jwt.txt."""
    tok = os.environ.get("MTX_JWT")
    if tok:
        return tok.strip()
    p = os.path.join(ROOT, ".secrets", "jwt.txt")
    if os.path.exists(p):
        return open(p, encoding="utf-8").read().strip()
    return None


def topics_for(watchlist):
    """Map the watchlist into MQTT topics by instrument class.

    Tümü @lvl2 (Karma Düzey 1 lisansı): top-of-book bidSize/askSize + volume/lastQuantity gelir.
    indices/fx/equities/structured -> mx/symbol/<C>@lvl2 ; futures/options (VIOP), warrants ve
    certificates -> mx/derivative/<C>@lvl2 ; spreads (VİOP strateji kontratları) -> mx/derivative/<C>@lvl2
    + mx/depth/<C>. <C> = meta sC (symbolCode), sSC değil.
    Returns list[(topic, symbol, kind)].
    """
    out = []
    for c in watchlist.get("indices", []) or []:
        out.append((f"mx/symbol/{c}@lvl2", c, "index"))
    for c in watchlist.get("fx", []) or []:
        out.append((f"mx/symbol/{c}@lvl2", c, "fx"))
    for c in watchlist.get("equities", []) or []:
        out.append((f"mx/symbol/{c}@lvl2", c, "equity"))
    for c in watchlist.get("futures", []) or []:
        out.append((f"mx/derivative/{c}@lvl2", c, "future"))
    for c in watchlist.get("options", []) or []:
        out.append((f"mx/derivative/{c}@lvl2", c, "option"))
    # Varantlar (Matriks sT=V) türev broker'ında: mx/derivative/<C>@lvl2 (topach "V" kuralı)
    for c in watchlist.get("warrants", []) or []:
        out.append((f"mx/derivative/{c}@lvl2", c, "warrant"))
    # Yapılandırılmış ürünler (topach): fon (BYF/GSYF/GMYF), tahvil/repo, döviz ref. (sT=M/B/D/R) mx/symbol;
    # sertifikalar (sT=C) mx/derivative.
    for c in watchlist.get("structured", []) or []:
        out.append((f"mx/symbol/{c}@lvl2", c, "structured"))
    for c in watchlist.get("certificates", []) or []:
        out.append((f"mx/derivative/{c}@lvl2", c, "certificate"))
    # VİOP strateji (takvim yayılımı) kontratları (ör. F_XU030M2-M1): Matriks defteri yalnız depth servisinde
    # yayımlıyor (mx/depth/<C>, soneksiz; Düzey 1+ lisansla tek kademe; @lvl2 depth SUBACK 128). Derivative
    # konusuna yalnız gün başı anlık görüntüsü ve hesaplanan alanlar (theoricalPrice, limitler) geliyor →
    # ikisine birden abone olunur; bid/ask/miktar/zaman depth'in en iyi kademesinden (Supervisor.on_message).
    for c in watchlist.get("spreads", []) or []:
        out.append((f"mx/derivative/{c}@lvl2", c, "spread"))
        out.append((f"mx/depth/{c}", c, "spread"))
    # de-dup preserving order
    seen, uniq = set(), []
    for t in out:
        if t[0] not in seen:
            seen.add(t[0]); uniq.append(t)
    return uniq


def delayed_topics_for(watchlist):
    """Gecikmeli kademedeki (dl broker) konular: list[(topic, symbol, kind)].

    Matriks'in konu kuralları (dumrul/v2/topach) tahvil/repo (meta sT=B: TAHVIL, TAHVIL5Y, TAHVILUV, REPO) için
    `mx/symbol/%s@lvl2`, qos "dl" veriyor: konu aynı, broker gecikmeli olan (disco'da mx/symbol → dl). Gerçek
    zamanlı broker'da bu konular SUBACK ile reddediliyor. watchlist anahtarı: "bonds".
    """
    return [(f"mx/symbol/{c}@lvl2", c, "structured") for c in dict.fromkeys(watchlist.get("bonds", []) or [])]
