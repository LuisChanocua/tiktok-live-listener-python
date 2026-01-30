import os
from TikTokLive import TikTokLiveClient
from TikTokLive.events import CommentEvent, ConnectEvent

unique_id = os.getenv("TIKTOK_UNIQUE_ID")

if not unique_id:
    raise RuntimeError("Falta la variable de entorno TIKTOK_UNIQUE_ID")

print(f"Arrancando listener para @{unique_id}...")

client = TikTokLiveClient(unique_id=unique_id)

@client.on(ConnectEvent)
async def on_connect(event: ConnectEvent):
    print(f"✅ Conectado al live de {event.unique_id}")

@client.on(CommentEvent)
async def on_comment(event: CommentEvent):
    #print(vars(event.user))
    print(f"💬 {event.user.nickname} ({event.user.unique_id}) -> {event.comment}")

if __name__ == "__main__":
    client.run()