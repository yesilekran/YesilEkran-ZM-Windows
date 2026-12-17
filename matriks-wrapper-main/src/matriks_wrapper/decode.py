"""Decode MQTT PUBLISH payloads to dicts via the compiled protobuf schema."""
import struct
from datetime import datetime, timedelta, timezone

from .proto import matriks_pb2 as pb
from google.protobuf.json_format import MessageToDict

TOPIC_TYPE = {
    "mx/symbol": pb.SymbolMessage,
    "mx/derivative": pb.DerivativeMessage,
    "mx/depth": pb.DepthTableMessage,
    "mx/depthstats": pb.DepthStatsMessage,
    "mx/trade": pb.TradeMessage,
    "mx/timestamp": pb.TimeMessage,
    "mx/session": pb.SessionMessage,
    "mx/news": pb.NewsMessage,
    "mx/pgc": pb.PgcMessage,
    "mx/fundratio": pb.FundratioMessage,
    "mx/ratingscore": pb.RatingScoreMessage,
    "mx/event": pb.EventMessage,
}

# Derinlikten türetilen kotasyon alanları (DerivativeMessage adlarıyla): bu alanlar bir sembolde depth'ten
# gelmeye başlayınca derivative mesajındaki karşılıkları yok sayılır (bkz. Supervisor.on_message).
DEPTH_QUOTE_KEYS = ("bid", "ask", "bidSize", "askSize", "updateDate")

_NS_PER_DAY = 86400 * 10**9
_IST = timezone(timedelta(hours=3))


def strip_user_prefix(topic):
    """`mx/user/<sub>/mx/symbol/AKBNK` -> `mx/symbol/AKBNK` (snapshot echo)."""
    if topic.startswith("mx/user/") and topic.count("/") >= 3:
        return topic.split("/", 3)[3]
    return topic


def topic_root(topic):
    return "/".join(topic.split("/")[:2])


def symbol_of(topic):
    """`mx/symbol/AKBNK@lvl2` -> `AKBNK`; suffix stripped, None for symbol-less topics."""
    parts = topic.split("/")
    if len(parts) < 3:
        return None
    return parts[2].split("@")[0]


# ------------------------------------------------------------------ derinlik (mx/depth)
def _varint(b, i):
    shift = val = 0
    while True:
        c = b[i]
        i += 1
        val |= (c & 0x7F) << shift
        if not c & 0x80:
            return val, i
        shift += 7


def _fields(b):
    """Ham protobuf alanları: [(alan no, wire tipi, değer)]."""
    i, out = 0, []
    n = len(b)
    while i < n:
        key, i = _varint(b, i)
        fn, wt = key >> 3, key & 7
        if wt == 0:
            v, i = _varint(b, i)
        elif wt == 1:
            v = b[i:i + 8]
            i += 8
        elif wt == 2:
            ln, i = _varint(b, i)
            v = b[i:i + ln]
            i += ln
        elif wt == 5:
            v = b[i:i + 4]
            i += 4
        else:
            raise ValueError(f"desteklenmeyen wire tipi {wt}")
        out.append((fn, wt, v))
    return out


def _int64(v):
    return v - (1 << 64) if v >= (1 << 63) else v


def _depth_cell(b):
    cell = {}
    for fn, wt, v in _fields(b):
        if fn == 1 and wt == 1:
            cell["price"] = struct.unpack("<d", v)[0]
        elif fn in (2, 3, 4) and wt == 0:
            cell[("quantity", "timestamp", "orderCount")[fn - 2]] = _int64(v)
    return cell


def decode_depth(payload):
    """DepthTableMessage → dict. Derlenmiş şemada DepthCell boş (alanlar web terminali worker'ından:
    1 price double, 2 quantity int64, 3 timestamp int64, 4 orderCount int64) — o yüzden elle çözülür.
    Her mesaj konunun TAM merdivenini taşır (web terminali her mesajda satırları baştan kurar);
    action/bidAsk/row yalnız değişen satırı işaretler. timestamp = İstanbul gece yarısından nanosaniye,
    gün dateSymbol'de ("20261016_F_XU030M2-M1")."""
    d = {"bids": [], "asks": []}
    for fn, wt, v in _fields(payload):
        if fn == 1 and wt == 2:
            d["symbol"] = bytes(v).decode("utf-8", "replace")
        elif fn == 2 and wt == 2:
            d["dateSymbol"] = bytes(v).decode("utf-8", "replace")
        elif fn == 3 and wt == 0:
            d["timestamp"] = _int64(v)
        elif fn in (4, 5) and wt == 2:
            d["asks" if fn == 4 else "bids"].append(_depth_cell(v))
        elif fn in (6, 7, 8) and wt == 0:
            d[("action", "bidAsk", "row")[fn - 6]] = _int64(v)
    return d


def _depth_time(date_symbol, ts_ns, today=None):
    """dateSymbol günü + gece yarısından ns → Matriks updateDate biçimi ('2026-10-16T18:09:52.360+03').
    dateSymbol yoksa bugünün (İstanbul) günü: depth olayları yalnız seans saatlerinde akar."""
    if not isinstance(ts_ns, int) or not 0 <= ts_ns < _NS_PER_DAY:
        return None
    day = (date_symbol or "")[:8]
    if len(day) != 8 or not day.isdigit():
        day = (today or datetime.now(_IST)).strftime("%Y%m%d")
    sec, ns = divmod(ts_ns, 10**9)
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return f"{day[:4]}-{day[4:6]}-{day[6:8]}T{h:02d}:{m:02d}:{s:02d}.{ns // 10**6:03d}+03"


def depth_quote(d):
    """Derinliğin en iyi kademesi → DerivativeMessage adlarıyla kotasyon (store'ların mevcut normalize'ı okur).
    Boş taraf (hücre yok ya da miktar ≤ 0; Matriks boşalan tarafı 0/0 hücreyle gönderiyor) → None, önceki değer
    silinsin. Fiyat 0 ya da eksi olabilir (strateji kontratı); boşluğu yalnız miktar belirler."""
    out = {}
    for side, px, qty in (("bids", "bid", "bidSize"), ("asks", "ask", "askSize")):
        cells = d.get(side) or []
        c = cells[0] if cells else None
        ok = c is not None and (c.get("quantity") or 0) > 0 and c.get("price") is not None
        out[px] = c["price"] if ok else None
        out[qty] = c["quantity"] if ok else None
    ud = _depth_time(d.get("dateSymbol"), d.get("timestamp"))
    if ud:
        out["updateDate"] = ud
    return out


def decode(topic, payload):
    """Return (real_topic, root, symbol, data_dict). data_dict is the decoded message."""
    rt = strip_user_prefix(topic)
    root = topic_root(rt)
    if root == "mx/depth":
        return rt, root, symbol_of(rt), decode_depth(payload)
    cls = TOPIC_TYPE.get(root)
    if cls is None:
        return rt, root, symbol_of(rt), {"_raw_len": len(payload)}
    msg = cls()
    msg.ParseFromString(payload)
    data = MessageToDict(msg, preserving_proto_field_name=True)
    return rt, root, symbol_of(rt), data
