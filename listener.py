import os
import asyncio
from datetime import datetime, timezone

from TikTokLive import TikTokLiveClient
from TikTokLive.events import CommentEvent, ConnectEvent, DisconnectEvent
import httpx

# --------- Config desde variables de entorno ---------
TIKTOK_UNIQUE_ID = os.getenv("TIKTOK_UNIQUE_ID")   # el @ del streamer, sin @
if not TIKTOK_UNIQUE_ID:
    raise RuntimeError("Falta la variable de entorno TIKTOK_UNIQUE_ID")

# Normalmente será la misma que el unique_id,
# pero dejamos STREAMER_USERNAME por si algún día quieres mapearlo distinto.
STREAMER_USERNAME = os.getenv("STREAMER_USERNAME", TIKTOK_UNIQUE_ID)

API_BASE_URL = os.getenv("API_BASE_URL", "https://api-tiktok-live-stage.up.railway.app").rstrip("/")
API_INTERNAL_TOKEN = os.getenv("API_INTERNAL_TOKEN", "")

print(f"🎧 Iniciando listener para streamer: @{TIKTOK_UNIQUE_ID}")
print(f"   → Enviando comments a: {API_BASE_URL}/api/tiktok-live/comments/")

# Cliente TikTok
tiktok_client = TikTokLiveClient(unique_id=TIKTOK_UNIQUE_ID)

# Cliente HTTP (async)
http_client: httpx.AsyncClient | None = None


async def init_http_client() -> httpx.AsyncClient:
    global http_client
    if http_client is None:
        http_client = httpx.AsyncClient(timeout=10.0)
    return http_client


# --------- Eventos de conexión ---------
@tiktok_client.on(ConnectEvent)
async def on_connect(event: ConnectEvent):
    print(f"✅ Conectado al live de @{event.unique_id}")


@tiktok_client.on(DisconnectEvent)
async def on_disconnect(event: DisconnectEvent):
    print(f"🔌 Desconectado del live de @{TIKTOK_UNIQUE_ID}: {event.reason}")


# --------- Evento de comentario ---------
@tiktok_client.on(CommentEvent)
async def on_comment(event: CommentEvent):
    """
    Cada vez que llega un comentario desde TikTok,
    armamos el JSON y lo mandamos a la API Django.
    """
    # Debug opcional: ver qué trae el user
    # print(vars(event.user))

    # 1) Extraer datos del evento
    tiktok_user_id = getattr(event.user, "unique_id", "") or ""
    tiktok_nickname = getattr(event.user, "nickname", "") or ""

    # Dependiendo de la versión de la lib, el campo del avatar puede variar.
    # Si no lo encuentras, lo dejamos vacío.
    tiktok_profile_picture = getattr(event.user, "profile_picture", "") or ""

    text = event.comment

    # Algunos eventos traen timestamp (epoch ms / s); si no, usamos now UTC.
    # Ajusta esto según lo que veas al hacer print(event.__dict__).
    ts = getattr(event, "timestamp", None)
    if isinstance(ts, (int, float)):
        # asumiendo que viene en milisegundos
        dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
    else:
        dt = datetime.now(tz=timezone.utc)

    tiktok_timestamp_iso = dt.isoformat().replace("+00:00", "Z")

    # 2) Armar payload según el contrato con Django
    payload = {
        "streamer_username": STREAMER_USERNAME,
        "tiktok_user_id": tiktok_user_id,
        "tiktok_nickname": tiktok_nickname,
        "tiktok_profile_picture": tiktok_profile_picture,
        "text": text,
        "tiktok_comment_id": "",      # si luego encuentras un id, lo pones aquí
        "tiktok_timestamp": tiktok_timestamp_iso,
        "raw_payload": {
            "user": {
                "unique_id": tiktok_user_id,
                "nickname": tiktok_nickname,
                "profile_picture": tiktok_profile_picture,
            },
            "comment": text,
            "raw_timestamp": ts,
        },
    }

    print(f"💬 {tiktok_nickname} ({tiktok_user_id}): {text}")

    # 3) Enviar a la API Django
    try:
        client = await init_http_client()
        url = f"{API_BASE_URL}/api/tiktok-live/comments/"

        headers = {"Content-Type": "application/json"}
        if API_INTERNAL_TOKEN:
            headers["X-Internal-Token"] = API_INTERNAL_TOKEN

        resp = await client.post(url, json=payload, headers=headers)

        if resp.is_error:
            print(f"❌ Error al enviar comentario a API: {resp.status_code} - {resp.text}")
        else:
            # opcional, para no llenar logs
            # print(f"✅ Comment enviado. ID en API: {resp.json().get('id')}")
            pass
        
    except Exception as e:
        # No dejamos que un error de red tumbe el listener
        print(f"⚠️ Excepción al enviar comment a API: {e}")
        print(f"❌ EX Error al enviar comentario a API: {resp.status_code}")
        


if __name__ == "__main__":
    try:
        tiktok_client.run()
    finally:
        # Cerrar el http_client si existe
        if http_client is not None:
            asyncio.run(http_client.aclose())
