# listener_manager.py
import os
import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Set, Optional

import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import CommentEvent, ConnectEvent, DisconnectEvent


API_BASE_URL = os.getenv("API_BASE_URL", "").rstrip("/")
API_INTERNAL_TOKEN = os.getenv("API_INTERNAL_TOKEN", "")
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))

if not API_BASE_URL:
    raise RuntimeError("API_BASE_URL es obligatorio")

LISTENER_TOGGLE_URL = f"{API_BASE_URL}/api/tiktok-live/listener-toggle/"
ACTIVE_STREAMERS_URL = f"{API_BASE_URL}/api/tiktok-live/active-streamers/"
COMMENTS_URL = f"{API_BASE_URL}/api/tiktok-live/comments/"

http_client: Optional[httpx.AsyncClient] = None


async def get_http_client() -> httpx.AsyncClient:
    global http_client
    if http_client is None:
        http_client = httpx.AsyncClient(timeout=10.0)
    return http_client


@dataclass
class ListenerState:
    username: str
    client: TikTokLiveClient
    task: asyncio.Task


async def fetch_listener_enabled() -> bool:
    client = await get_http_client()
    headers = {}
    if API_INTERNAL_TOKEN:
        headers["X-Internal-Token"] = API_INTERNAL_TOKEN

    try:
        resp = await client.get(LISTENER_TOGGLE_URL, headers=headers)
        resp.raise_for_status()
        data = resp.json()
        enabled = bool(data.get("enabled", False))
        return enabled
    except Exception as e:
        # Si no podemos hablar con el backend, por seguridad apagamos todo
        print(f"⚠️ Error consultando listener-toggle: {e}")
        return False


async def fetch_active_streamers() -> Set[str]:
    """
    Devuelve el set de usernames que deben escucharse actualmente,
    según el backend.
    """
    client = await get_http_client()
    headers = {}
    if API_INTERNAL_TOKEN:
        headers["X-Internal-Token"] = API_INTERNAL_TOKEN

    try:
        resp = await client.get(ACTIVE_STREAMERS_URL, headers=headers)
        resp.raise_for_status()
        data = resp.json()  # lista de {"username": "..."}
        usernames = {item["username"] for item in data if "username" in item}
        return usernames
    except Exception as e:
        print(f"⚠️ Error consultando active-streamers: {e}")
        # Si falla, devolvemos set vacío para no levantar listeners nuevos
        return set()


def attach_handlers(
    client: TikTokLiveClient,
    streamer_username: str,
):
    """
    Asocia los callbacks de eventos de TikTokLiveClient para este streamer.
    Los handlers usan el streamer_username para saber a quién pertenecen.
    """

    @client.on(ConnectEvent)
    async def on_connect(event: ConnectEvent):
        print(f"✅ Conectado al live de @{streamer_username}")

    @client.on(DisconnectEvent)
    async def on_disconnect(event: DisconnectEvent):
        print(f"🔌 Desconectado del live de @{streamer_username}: {event.reason}")

    @client.on(CommentEvent)
    async def on_comment(event: CommentEvent):
        """
        Handler de comentarios: construye el payload y lo envía a la API Django.
        """
        http = await get_http_client()

        tiktok_user_id = getattr(event.user, "unique_id", "") or ""
        tiktok_nickname = getattr(event.user, "nickname", "") or ""
        tiktok_profile_picture = getattr(event.user, "profile_picture", "") or ""
        text = event.comment

        ts = getattr(event, "timestamp", None)
        if isinstance(ts, (int, float)):
            # suponiendo milisegundos
            dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
        else:
            dt = datetime.now(tz=timezone.utc)

        tiktok_timestamp_iso = dt.isoformat().replace("+00:00", "Z")

        payload = {
            "streamer_username": streamer_username,
            "tiktok_user_id": tiktok_user_id,
            "tiktok_nickname": tiktok_nickname,
            "tiktok_profile_picture": tiktok_profile_picture,
            "text": text,
            "tiktok_comment_id": "",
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

        print(f"💬 @{streamer_username} | {tiktok_nickname} ({tiktok_user_id}): {text}")

        try:
            headers = {"Content-Type": "application/json"}
            if API_INTERNAL_TOKEN:
                headers["X-Internal-Token"] = API_INTERNAL_TOKEN

            resp = await http.post(COMMENTS_URL, json=payload, headers=headers)
            if resp.is_error:
                print(
                    f"❌ Error al enviar comentario de @{streamer_username}: "
                    f"{resp.status_code} - {resp.text[:200]}"
                )
        except Exception as e:
            print(f"⚠️ Excepción al enviar comment de @{streamer_username}: {e}")


async def run_client_blocking(client: TikTokLiveClient, username: str):
    """
    Corre client.run() en un thread para no bloquear el event loop de asyncio.

    TikTokLiveClient.run() es síncrono y maneja internamente su propio loop,
    así que usamos run_in_executor para aislarlo.
    """
    loop = asyncio.get_running_loop()
    print(f"🎧 Iniciando listener dedicado para @{username}")
    try:
        await loop.run_in_executor(None, client.run)
    except Exception as e:
        print(f"⚠️ Listener de @{username} terminó con excepción: {e}")
    else:
        print(f"(i) Listener de @{username} terminó (live finalizado o desconectado).")


async def start_listener_for(username: str, active_listeners: Dict[str, ListenerState]):
    """
    Crea un TikTokLiveClient para el username y lanza su tarea.
    """
    if username in active_listeners:
        # Ya existe, no hacemos nada
        return

    client = TikTokLiveClient(unique_id=username)
    attach_handlers(client, username)

    task = asyncio.create_task(run_client_blocking(client, username))
    active_listeners[username] = ListenerState(
        username=username,
        client=client,
        task=task,
    )


async def stop_listener_for(username: str, active_listeners: Dict[str, ListenerState]):
    """
    Intenta detener el listener para un username concreto.
    """
    state = active_listeners.pop(username, None)
    if not state:
        return

    print(f"⏹ Deteniendo listener de @{username}")

    # Aquí depende de la versión de TikTokLive:
    # - Algunas versiones exponen client.stop() o client.close()
    # - Si no existe, cancelar la task hará que el thread se interrumpa
    #   cuando run() termine / el live acabe.
    try:
        # Si tu versión tiene stop(): descomenta
        # state.client.stop()
        pass
    except Exception as e:
        print(f"⚠️ Error llamando stop() en @{username}: {e}")

    # Cancelamos la tarea de asyncio
    state.task.cancel()
    try:
        await state.task
    except asyncio.CancelledError:
        print(f"(i) Task del listener de @{username} cancelada.")


async def sync_listeners_loop():
    """
    Loop principal:
    - consulta si el listener global está enabled
    - consulta streamers activos
    - arranca/apaga listeners según sea necesario
    """
    active_listeners: Dict[str, ListenerState] = {}

    try:
        while True:
            enabled = await fetch_listener_enabled()

            if not enabled:
                # Listener global apagado → aseguramos apagar todos
                if active_listeners:
                    print("⏸ Listener global OFF → apagando todos los listeners activos.")
                    to_stop = list(active_listeners.keys())
                    for username in to_stop:
                        await stop_listener_for(username, active_listeners)
                else:
                    print("⏸ Listener global OFF → no hay listeners activos.")
            else:
                # Listener global ON → sincronizar con active-streamers
                desired_usernames = await fetch_active_streamers()
                current_usernames = set(active_listeners.keys())

                # Listeners que hay que arrancar
                to_start = desired_usernames - current_usernames
                # Listeners que hay que apagar
                to_stop = current_usernames - desired_usernames

                if to_start:
                    print(f"▶️ Arrancando listeners para: {', '.join('@' + u for u in to_start)}")
                if to_stop:
                    print(f"⏹ Apagando listeners para: {', '.join('@' + u for u in to_stop)}")

                for username in to_start:
                    await start_listener_for(username, active_listeners)

                for username in to_stop:
                    await stop_listener_for(username, active_listeners)

                if not desired_usernames:
                    print("(i) Listener global ON pero no hay streamers marcados con should_listen=True.")

            # Limpieza: eliminar tasks que hayan terminado solas
            finished = [u for u, st in active_listeners.items() if st.task.done()]
            for u in finished:
                print(f"(i) Listener de @{u} terminó solo, removiéndolo del mapa.")
                active_listeners.pop(u, None)

            await asyncio.sleep(POLL_INTERVAL_SECONDS)
    finally:
        # Al cerrar el proceso, intentar apagar todos
        print("⛔ Listener Manager apagándose, deteniendo todos los listeners...")
        to_stop = list(active_listeners.keys())
        for username in to_stop:
            try:
                await stop_listener_for(username, active_listeners)
            except Exception as e:
                print(f"⚠️ Error deteniendo @{username} en shutdown: {e}")


async def main():
    print("🚀 TikTok Listener Manager multi-streamer iniciado")
    print(f"   API_BASE_URL: {API_BASE_URL}")
    print(f"   Poll interval: {POLL_INTERVAL_SECONDS} segundos")
    await sync_listeners_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        if http_client is not None:
            # cerrar httpx client si existe
            asyncio.run(http_client.aclose())
