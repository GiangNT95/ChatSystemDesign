"""Command-line chat client.

    python cli.py alice ws://127.0.0.1:8765 ws://127.0.0.1:8766

Commands:
    @bob hello there              direct message to bob
    #group:team hi all            message a group
    /group group:team bob carol   create a group
    /read <conv_id>               mark as read
    /show <conv_id>               show history + status
    /quit
"""
import asyncio
import sys

from chat.client import ChatClient


def on_event(c, ev):
    t = ev["type"]
    if t == "message" and ev["sender"] != c.user:
        print(f"\n[{ev['conv_id']} #{ev['seq']}] {ev['sender']}: {ev['body']}")
    elif t == "sync" and ev["messages"]:
        print(f"\n[sync {ev['conv_id']}] {len(ev['messages'])} message(s) caught up")
    elif t == "receipt":
        print(f"\n[{ev['conv_id']}] {ev['user']} delivered<={ev['delivered']} read<={ev['read']}")
    elif t == "welcome":
        print(f"\n(connected to {ev['gateway']})")
    elif t == "error":
        print(f"\n!! {ev['error']}")


async def main(user, urls):
    c = ChatClient(user, urls, on_event).start()
    loop = asyncio.get_running_loop()
    while True:
        line = (await loop.run_in_executor(None, sys.stdin.readline)).strip()
        if not line:
            continue
        if line == "/quit":
            break
        if line.startswith("@"):
            to, _, text = line[1:].partition(" ")
            await c.send(text, to=to)
        elif line.startswith("#"):
            conv, _, text = line[1:].partition(" ")
            await c.send(text, conv_id=conv)
        elif line.startswith("/group "):
            conv, *members = line.split()[1:]
            await c.create_group(conv, members)
        elif line.startswith("/read "):
            await c.mark_read(line.split()[1])
        elif line.startswith("/show "):
            conv = line.split()[1]
            for m in c.timeline(conv):
                st = f" [{c.status(conv, m['seq'])}]" if m["sender"] == user else ""
                print(f"  #{m['seq']} {m['sender']}: {m.get('body', '')}{st}")
            if c.outbox:
                print(f"  ({len(c.outbox)} message(s) still in outbox, not yet acked)")
    await c.close()


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    asyncio.run(main(sys.argv[1], sys.argv[2:]))
