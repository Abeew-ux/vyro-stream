"""VYRO — serveur de streaming Telegram (MTProto, fichiers jusqu'à 2 Go)

Lit les vidéos stockées dans ton canal privé Telegram et les envoie à l'appli
avec avance rapide (HTTP Range). Lien : https://TON-SERVEUR/stream/<id_message>?hash=<6 signes>

Variables à définir : API_ID, API_HASH, BOT_TOKEN, BIN_CHANNEL (ex : -1001234567890)

v6 : lecture plus rapide — 12 morceaux demandés en avance (au lieu de 6), 36 requêtes Telegram simultanées (au lieu de 24).
v5 : LENTEUR CORRIGÉE — Pyrogram ne faisait qu'UN téléchargement Telegram à la fois pour tout le serveur
     (max_concurrent_transmissions = 1 par défaut) : la lecture en avance ne servait à rien. Maintenant 16 en parallèle.
v4 : /stats indique si le chiffrement rapide (tgcrypto) est installé et la vitesse récente.
v3 : page /stats (mémoire, disque, données envoyées) pour la page admin de VYRO.
v2 : lecture en avance (plusieurs morceaux demandés à Telegram en parallèle),
     mémoire plafonnée (nombre de lectures et de requêtes limité), relance auto
     d'un morceau raté, mémoire/lectures affichées sur la page d'accueil.
"""
import os, re, time, asyncio, logging, shutil, json
from collections import deque
from aiohttp import web
from pyrogram import Client

try:  # sans tgcrypto, Pyrogram déchiffre en Python pur : très lent (≈1 Mo/s) sur le petit serveur gratuit
    import tgcrypto  # noqa: F401
    HAS_CRYPTO = True
except Exception:
    HAS_CRYPTO = False
try:
    import uvloop
    uvloop.install()
    HAS_UVLOOP = True
except Exception:
    HAS_UVLOOP = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("vyro-stream")

CHUNK = 1024 * 1024  # taille d'un morceau Telegram (1 Mo)
WIN = 1              # morceaux (Mo) demandés par requête Telegram
AHEAD = 12           # requêtes en avance par lecture  -> ~12 Mo max en mémoire par lecture
MAX_STREAMS = 10     # lectures simultanées (les suivantes patientent, puis « occupé »)
MAX_FETCH = 36       # requêtes Telegram simultanées au total (protège la mémoire et évite le blocage Telegram)
MAX_TX = 16          # transmissions simultanées autorisées dans Pyrogram (1 par défaut = très lent)
WAIT_SLOT = 25       # secondes d'attente d'une place avant de répondre « occupé »

BIN = int((os.environ.get("BIN_CHANNEL", "0") or "0").strip() or 0)
client = None  # créé au démarrage (remplaçable pour les tests)
_cache = {}  # id message -> (expire, message)
_sem = {}
STATS = {"ok": False, "msg": "démarrage…", "active": 0, "served": 0, "errors": 0, "since": time.time(), "bytes": 0}
DAY = {}  # "AAAA-MM-JJ" -> octets envoyés (depuis le dernier démarrage)
SEC = {}  # seconde -> octets envoyés (pour la vitesse récente)


def _tick(n):
    t = int(time.time())
    SEC[t] = SEC.get(t, 0) + n
    if len(SEC) > 90:
        for k in [k for k in SEC if k < t - 60]:
            SEC.pop(k, None)


def speed_mbps():
    """Mo/s envoyés pendant les 20 dernières secondes."""
    t = int(time.time())
    return round(sum(v for k, v in SEC.items() if k > t - 20) / 20 / 1048576, 2)


def _lim(name, n):
    """Sémaphore créé à la demande (dans la boucle en cours)."""
    s = _sem.get(name)
    if s is None:
        s = _sem[name] = asyncio.Semaphore(n)
    return s


def rss_mb():
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) // 1024
    except Exception:
        pass
    return -1


def _read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except Exception:
        return None


def mem_info():
    """Mémoire du conteneur Render (limite 512 Mo en gratuit) : cgroup v2 puis v1, sinon mémoire du programme."""
    used = limit = None
    cur = _read("/sys/fs/cgroup/memory.current") or _read("/sys/fs/cgroup/memory/memory.usage_in_bytes")
    mx = _read("/sys/fs/cgroup/memory.max") or _read("/sys/fs/cgroup/memory/memory.limit_in_bytes")
    try:
        used = int(cur) if cur else None
    except ValueError:
        pass
    try:
        limit = int(mx) if mx and mx != "max" else None
    except ValueError:
        pass
    if limit and limit > 64 * 1024 ** 3:  # « illimité »
        limit = None
    return used, limit


TX_OK = False


def make_client():
    global TX_OK
    kw = dict(
        api_id=int(os.environ["API_ID"].strip()),
        api_hash=os.environ["API_HASH"].strip(),
        bot_token=os.environ["BOT_TOKEN"].strip(),
        in_memory=True,
        no_updates=True,
    )
    try:  # plusieurs téléchargements Telegram en même temps (sinon un seul à la fois pour tout le serveur)
        c = Client("vyro_stream", max_concurrent_transmissions=MAX_TX, **kw)
        TX_OK = True
        return c
    except TypeError:  # vieille version de Pyrogram sans ce réglage
        log.warning("Cette version de Pyrogram ne connaît pas max_concurrent_transmissions")
        return Client("vyro_stream", **kw)


async def get_media(mid: int, h: str):
    now = time.time()
    hit = _cache.get(mid)
    if hit and hit[0] > now:
        msg = hit[1]
    else:
        msg = await client.get_messages(BIN, mid)
        if not msg or getattr(msg, "empty", False):
            return None, None
        _cache[mid] = (now + 600, msg)
        if len(_cache) > 300:
            for k in sorted(_cache, key=lambda k: _cache[k][0])[:100]:
                _cache.pop(k, None)
    media = msg.video or msg.document or msg.animation or msg.audio
    if not media or not h or media.file_unique_id[:6] != h:
        return None, None
    return msg, media


def parse_range(header, size):
    m = re.match(r"bytes=(\d*)-(\d*)$", (header or "").strip())
    if not m:
        return 0, size - 1, False
    a, b = m.group(1), m.group(2)
    if a == "" and b == "":
        return 0, size - 1, False
    if a == "":  # derniers octets
        start = max(0, size - int(b)); end = size - 1
    else:
        start = int(a); end = int(b) if b else size - 1
    end = min(end, size - 1)
    if start > end or start >= size:
        return None, None, True
    return start, end, True


async def _fetch(msg, off, n, want):
    """Télécharge n morceaux à partir du morceau `off` ; vérifie la taille ; 3 essais."""
    err = None
    for attempt in range(3):
        try:
            async with _lim("fetch", MAX_FETCH):
                parts = []
                async for c in client.stream_media(msg, offset=off, limit=n):
                    parts.append(c)
            data = b"".join(parts)
            if len(data) == want:
                return data
            err = IOError("bloc incomplet %d/%d" % (len(data), want))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            err = e
        await asyncio.sleep(0.4 * (attempt + 1))
    raise err


async def chunks(msg, size, first, last):
    """Produit, dans l'ordre, les blocs des morceaux first..last (inclus),
    en gardant AHEAD requêtes Telegram en avance."""
    pend = deque()
    nxt = first
    try:
        while nxt <= last or pend:
            while nxt <= last and len(pend) < AHEAD:
                n = min(WIN, last - nxt + 1)
                want = min(n * CHUNK, size - nxt * CHUNK)
                pend.append(asyncio.ensure_future(_fetch(msg, nxt, n, want)))
                nxt += n
            yield await pend.popleft()
    finally:
        for t in pend:
            t.cancel()
        if pend:
            await asyncio.gather(*pend, return_exceptions=True)


async def stream(request: web.Request):
    try:
        mid = int(request.match_info["mid"])
    except ValueError:
        raise web.HTTPNotFound()
    if client is None:
        raise web.HTTPServiceUnavailable(text=STATS["msg"])
    msg, media = await get_media(mid, request.query.get("hash", ""))
    if not media:
        raise web.HTTPNotFound()
    size = media.file_size or 0
    mime = getattr(media, "mime_type", None) or "video/mp4"
    if "matroska" in mime:
        mime = "video/x-matroska"
    start, end, ranged = parse_range(request.headers.get("Range"), size)
    if start is None:
        return web.Response(status=416, headers={"Content-Range": f"bytes */{size}"})
    headers = {
        "Content-Type": mime,
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Cache-Control": "private, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        "Content-Disposition": "inline",
    }
    if ranged:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    if request.method == "HEAD":
        resp = web.StreamResponse(status=206 if ranged else 200, headers=headers)
        await resp.prepare(request)
        return resp

    gate = _lim("streams", MAX_STREAMS)
    try:
        await asyncio.wait_for(gate.acquire(), WAIT_SLOT)
    except asyncio.TimeoutError:
        raise web.HTTPServiceUnavailable(text="serveur occupé, réessaie", headers={"Retry-After": "3"})
    STATS["active"] += 1
    gen = None
    try:
        resp = web.StreamResponse(status=206 if ranged else 200, headers=headers)
        await resp.prepare(request)
        skip = start % CHUNK
        remaining = end - start + 1
        gen = chunks(msg, size, start // CHUNK, end // CHUNK)
        try:
            async for chunk in gen:
                if skip:
                    chunk = chunk[skip:]; skip = 0
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]
                await resp.write(chunk)
                STATS["bytes"] += len(chunk)
                _tick(len(chunk))
                dk = time.strftime("%Y-%m-%d")
                DAY[dk] = DAY.get(dk, 0) + len(chunk)
                if len(DAY) > 40:
                    DAY.pop(sorted(DAY)[0], None)
                remaining -= len(chunk)
                if remaining <= 0:
                    break
            STATS["served"] += 1
        except (ConnectionResetError, asyncio.CancelledError):
            pass  # le lecteur a fermé / avancé : normal
        except Exception as e:
            STATS["errors"] += 1
            log.warning("stream %s: %s", mid, e)
        return resp
    finally:
        if gen is not None:
            try:
                await gen.aclose()
            except BaseException:
                pass
        STATS["active"] -= 1
        gate.release()


async def options(request):
    return web.Response(status=204, headers={
        "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "Range", "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS"})


async def health(request):
    if not STATS["ok"]:
        return web.Response(text="VYRO stream — PROBLEME : " + STATS["msg"])
    up = int((time.time() - STATS["since"]) / 60)
    return web.Response(text="VYRO stream OK — mémoire %d Mo — lectures en cours %d — terminées %d — erreurs %d — actif depuis %d min — chiffrement rapide : %s"
                        % (rss_mb(), STATS["active"], STATS["served"], STATS["errors"], up,
                           "oui" if HAS_CRYPTO else "NON (ajoute tgcrypto dans requirements.txt)"))


async def stats(request):
    used, limit = mem_info()
    try:
        du = shutil.disk_usage("/")
        disk = {"total": du.total, "used": du.used, "free": du.free}
    except Exception:
        disk = None
    body = {
        "ok": STATS["ok"], "msg": STATS["msg"],
        "uptime_s": int(time.time() - STATS["since"]),
        "rss_mb": rss_mb(),
        "mem_used": used, "mem_limit": limit or 512 * 1024 * 1024,
        "disk": disk,
        "active": STATS["active"], "served": STATS["served"], "errors": STATS["errors"],
        "bytes": STATS["bytes"], "days": DAY, "max_streams": MAX_STREAMS,
        "tgcrypto": HAS_CRYPTO, "uvloop": HAS_UVLOOP, "speed_mbps": speed_mbps(), "max_tx": MAX_TX if TX_OK else 1,
    }
    return web.Response(text=json.dumps(body), content_type="application/json",
                        headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"})


def build_app():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/stats", stats)
    app.router.add_route("OPTIONS", "/stream/{mid}", options)
    app.router.add_get("/stream/{mid}", stream)

    async def on_start(_):
        global client
        if client is None:
            miss = [k for k in ("API_ID", "API_HASH", "BOT_TOKEN", "BIN_CHANNEL") if not (os.environ.get(k) or "").strip()]
            if miss:
                STATS["msg"] = "variable(s) manquante(s) : " + ", ".join(miss)
                log.error(STATS["msg"])
                return
            try:
                client = make_client()
                await client.start()
                STATS["ok"] = True
                log.info("Telegram connecté, canal %s", BIN)
            except Exception as e:  # on garde le serveur en vie pour afficher l'erreur sur la page d'accueil
                client = None
                STATS["msg"] = "%s: %s" % (type(e).__name__, e)
                log.error("Démarrage Telegram impossible : %s", STATS["msg"])

    async def on_stop(_):
        if client is not None:
            await client.stop()

    app.on_startup.append(on_start)
    app.on_cleanup.append(on_stop)
    return app


if __name__ == "__main__":
    web.run_app(build_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "7860")))
