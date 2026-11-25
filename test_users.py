import asyncio, json, websockets

URL = "ws://localhost:3000/chat?room=test&user="

async def show(name, ws):
    try:
        while True:
            print(f"  {name} got:", await asyncio.wait_for(ws.recv(), 1))
    except (asyncio.TimeoutError, websockets.ConnectionClosed):
        pass

async def main():
    sara = await websockets.connect(URL + "sara")
    omar = await websockets.connect(URL + "omar")
    await show("sara", sara); await show("omar", omar)

    print("1. Sara sends a message (both should get it)")
    await sara.send(json.dumps({"text": "hi"}))
    await show("sara", sara); await show("omar", omar)

    print("2. Someone else tries the name 'sara' (should be refused)")
    thief = await websockets.connect(URL + "sara")
    await show("thief", thief)

    print("3. Omar leaves, then Sara sends again (server must still work)")
    await omar.close()
    await asyncio.sleep(0.5)
    await sara.send(json.dumps({"text": "still working?"}))
    await show("sara", sara)

asyncio.run(main())