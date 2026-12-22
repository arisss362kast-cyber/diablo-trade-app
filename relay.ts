// Diablo Trade — посредник между плашкой (мини-приложением) и ботом.
// Плашка кладёт сюда запрос «дай сигнал», бот забирает его. Хранится не дольше 2 минут.
const kv = await Deno.openKv();
const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "*",
  "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
};
const json = (b: unknown, status = 200) =>
  new Response(JSON.stringify(b), { status, headers: { ...CORS, "Content-Type": "application/json" } });
const valid = (t: string) => /^dr[0-9a-f]{20,40}$/.test(t);

async function take(keys: Deno.KvKey[]) {
  const out: unknown[] = [];
  if (!keys.length) return out;
  const rows = await kv.getMany(keys);
  for (const r of rows) {
    if (r.value) {
      out.push({ t: r.key[1], ...(r.value as Record<string, unknown>) });
      await kv.delete(r.key);
    }
  }
  return out;
}

Deno.serve(async (req) => {
  const url = new URL(req.url);
  if (req.method === "OPTIONS") return new Response(null, { headers: CORS });
  const p = url.pathname.split("/").filter(Boolean);

  // плашка: POST /req/<секретный канал>
  if (p[0] === "req" && req.method === "POST" && valid(p[1] || "")) {
    const body = (await req.text()).slice(0, 500);
    await kv.set(["req", p[1]], { body, ts: Date.now() }, { expireIn: 120_000 });
    return json({ ok: true });
  }

  // бот: GET /pull?t=канал1,канал2… (до 10), ждёт новый запрос до 25 секунд
  if (p[0] === "pull") {
    const topics = (url.searchParams.get("t") || "").split(",").filter(valid).slice(0, 10);
    const keys: Deno.KvKey[] = topics.map((t) => ["req", t]);
    let got = await take(keys);
    if (!got.length && keys.length) {
      const reader = kv.watch(keys).getReader();
      const timer = setTimeout(() => reader.cancel().catch(() => {}), 25_000);
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          if (value.some((e) => e.value)) break;
        }
      } catch (_) { /* таймаут */ }
      clearTimeout(timer);
      got = await take(keys);
    }
    return json(got);
  }

  return new Response("Diablo Trade relay: OK", { headers: CORS });
});
