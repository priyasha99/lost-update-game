# 🧮 Lost Update — a multiplayer game about race conditions

There is **one shared counter**. Everyone clicks **+1**. But each increment is a real
**read → think → write**: a worker reads the current value, pauses for a moment, then
writes `read + 1`. If two workers read the same number before either writes, one write
silently overwrites the other — a **lost update**. The counter ends up *lower* than the
number of clicks, and you watch it happen live.

This is the bug behind `count++` on shared state, double-spend, and clobbered records.

## Run it (host machine, Node.js 18+)

```bash
npm install
npm start
```

The server prints a `localhost` URL and a LAN URL like `http://192.168.x.x:3100`. Everyone
on the same Wi-Fi opens it, types a name, and joins. **First to join is the host** and
picks the mode.

## How to play

1. Stay in **UNSAFE** mode. On a count of three, everyone mashes **INCREMENT** together.
2. Watch the **in-flight transactions**: when two cards show the same `read N → write N+1`,
   they're about to collide — one of those writes is doomed.
3. Compare the three numbers: **clicks** (what the total *should* be) vs **counter shows**
   vs **updates lost**. In unsafe mode the counter falls behind every burst.
4. Host flips the mode and you repeat the same burst to feel the fix.

## The three modes

- **Unsafe** — blind read-modify-write, last writer wins. Updates collide and disappear.
  This is the lesson.
- **Lock** — one lock serializes the whole read-modify-write, so only one worker is in the
  critical section at a time. The counter is always correct, but workers **wait** in line
  (you'll see "waiting for lock…"). Correctness at the cost of throughput.
- **CAS (optimistic)** — no lock. A write only commits if the value hasn't changed since you
  read it (a compare-and-swap on a version number). If someone beat you to it, your
  transaction **retries**. Always correct, no waiting — but under heavy contention the
  **retry** count climbs, which is wasted work. That's the trade-off vs locking.

Tip: raise **think time** (host slider) to widen the read→write window and make collisions
(and retries) happen even with just two or three players.

## Files
- `server.js` — the shared counter and the three concurrency strategies (Node + `ws`).
- `client.html` — the whole UI, served by the server.
- `package.json` — one dependency (`ws`).
