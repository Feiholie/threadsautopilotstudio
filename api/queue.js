// api/queue.js
// Endpoint server Vercel (Multi-Akun Threads) tanpa npm package tambahan.
// Menyimpan antrean jadwal, log laporan, dan daftar akun Threads di Upstash Redis.

const QUEUE_KEY = 'threadsai:queue';
const LOGS_KEY = 'threadsai:logs';
const ACCOUNTS_KEY = 'threadsai:accounts';
const NIMBRUNG_KEY = 'threadsai:nimbrung';

function getRedisConfig() {
  const url = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
  if (!url || !token) {
    throw new Error('Env KV_REST_API_URL / KV_REST_API_TOKEN (atau UPSTASH_REDIS_REST_*) belum diset.');
  }
  return { url: url.replace(/\/+$/, ''), token };
}

async function redisCommand(commandArgs) {
  const { url, token } = getRedisConfig();
  const res = await fetch(`${url}`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(commandArgs),
  });
  const data = await res.json();
  if (!res.ok || data.error) {
    throw new Error(data.error || `Redis HTTP ${res.status}`);
  }
  return data.result;
}

async function readJsonKey(key, fallback) {
  const raw = await redisCommand(['GET', key]);
  if (!raw) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

async function writeJsonKey(key, value) {
  await redisCommand(['SET', key, JSON.stringify(value)]);
}

function setCors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,DELETE,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type,Authorization');
}

function isAuthorized(req) {
  const secret = process.env.DASHBOARD_SECRET;
  if (!secret) return true; // Opsional: set DASHBOARD_SECRET jika ingin mengunci endpoint
  const auth = req.headers.authorization || '';
  return auth === `Bearer ${secret}`;
}

function maskToken(tok) {
  const s = String(tok || '');
  if (s.length <= 10) return '****';
  return `${s.slice(0, 5)}...${s.slice(-4)}`;
}

function getEnvAccounts() {
  const list = [];
  if (process.env.THREADS_ACCOUNTS_JSON) {
    try {
      const parsed = JSON.parse(process.env.THREADS_ACCOUNTS_JSON);
      if (Array.isArray(parsed)) {
        parsed.forEach((a, idx) => {
          if (a && a.userId && a.token) {
            list.push({
              id: String(a.id || a.userId || `env-${idx}`),
              username: String(a.username || a.userId),
              userId: String(a.userId),
              source: 'env',
              tokenMasked: maskToken(a.token),
            });
          }
        });
      }
    } catch {
      // Abaikan jika format JSON tidak valid
    }
  }
  if (process.env.THREADS_USER_ID && process.env.THREADS_ACCESS_TOKEN) {
    const id = String(process.env.THREADS_USER_ID);
    if (!list.some((a) => a.userId === id)) {
      list.push({
        id: 'default',
        username: process.env.THREADS_USERNAME || 'Akun Utama (Env)',
        userId: id,
        source: 'env',
        tokenMasked: maskToken(process.env.THREADS_ACCESS_TOKEN),
      });
    }
  }
  return list;
}

module.exports = async function handler(req, res) {
  setCors(res);
  if (req.method === 'OPTIONS') return res.status(204).end();

  if (!isAuthorized(req)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized' });
  }

  try {
    if (req.method === 'GET') {
      const [queue, logs, storedAccounts, nimbrung] = await Promise.all([
        readJsonKey(QUEUE_KEY, []),
        readJsonKey(LOGS_KEY, []),
        readJsonKey(ACCOUNTS_KEY, []),
        readJsonKey(NIMBRUNG_KEY, []),
      ]);

      const safeStored = (Array.isArray(storedAccounts) ? storedAccounts : []).map((a) => ({
        id: a.id,
        username: a.username || a.userId,
        userId: a.userId,
        source: 'redis',
        tokenMasked: maskToken(a.token),
        addedAt: a.addedAt || null,
      }));

      // Gabungkan akun dari Redis dan Environment Variables (tanpa mengirim token asli)
      const envAccounts = getEnvAccounts().filter(
        (ea) => !safeStored.some((sa) => sa.id === ea.id || sa.userId === ea.userId)
      );

      return res.status(200).json({
        ok: true,
        queue: Array.isArray(queue) ? queue : [],
        logs: Array.isArray(logs) ? logs : [],
        accounts: [...safeStored, ...envAccounts],
        nimbrung: Array.isArray(nimbrung) ? nimbrung : [],
      });
    }

    if (req.method === 'POST') {
      const body = typeof req.body === 'string' ? JSON.parse(req.body || '{}') : (req.body || {});

      // Aksi 1: Tambah / perbarui akun Threads di Redis
      if (body.action === 'save_account') {
        const acct = body.account || body;
        if (!acct.userId || !acct.token) {
          return res.status(400).json({ ok: false, error: 'userId dan token wajib diisi.' });
        }
        const accounts = await readJsonKey(ACCOUNTS_KEY, []);
        const list = Array.isArray(accounts) ? accounts : [];
        const id = String(acct.id || acct.userId);
        const clean = {
          id,
          username: String(acct.username || acct.userId).replace(/^@/, ''),
          userId: String(acct.userId).trim(),
          token: String(acct.token).trim(),
          addedAt: new Date().toISOString(),
        };
        const idx = list.findIndex((a) => a.id === id || a.userId === clean.userId);
        if (idx >= 0) list[idx] = clean;
        else list.push(clean);
        await writeJsonKey(ACCOUNTS_KEY, list);

        return res.status(200).json({
          ok: true,
          account: {
            id: clean.id,
            username: clean.username,
            userId: clean.userId,
            source: 'redis',
            tokenMasked: maskToken(clean.token),
          },
          totalAccounts: list.length,
        });
      }

      // Aksi 2: Hapus akun Threads dari Redis
      if (body.action === 'delete_account') {
        const targetId = String(body.accountId || body.id || '');
        if (!targetId) {
          return res.status(400).json({ ok: false, error: 'accountId wajib diisi.' });
        }
        const accounts = await readJsonKey(ACCOUNTS_KEY, []);
        const filtered = (Array.isArray(accounts) ? accounts : []).filter(
          (a) => a.id !== targetId && a.userId !== targetId
        );
        await writeJsonKey(ACCOUNTS_KEY, filtered);
        return res.status(200).json({ ok: true, totalAccounts: filtered.length });
      }

      // Aksi 3 (default): Simpan / sinkron antrean jadwal (termasuk label accountId)
      const incoming = Array.isArray(body.items) ? body.items : (Array.isArray(body.queue) ? body.queue : null);
      if (!incoming) {
        return res.status(400).json({ ok: false, error: 'Payload harus berisi array "items" atau "queue".' });
      }

      const existing = await readJsonKey(QUEUE_KEY, []);
      const existingMap = new Map((Array.isArray(existing) ? existing : []).map((it) => [it.id, it]));

      let added = 0;
      let updated = 0;

      for (const raw of incoming) {
        if (!raw || !raw.id || !raw.text || !raw.scheduledAt) continue;

        const prev = existingMap.get(raw.id);
        if (prev && prev.status === 'published') continue;

        const cleanItem = {
          id: String(raw.id),
          accountId: raw.accountId ? String(raw.accountId) : (raw.threadsUserId ? String(raw.threadsUserId) : 'default'),
          accountUsername: raw.accountUsername ? String(raw.accountUsername).replace(/^@/, '') : '',
          text: String(raw.text).slice(0, 500),
          url: raw.url ? String(raw.url) : '',
          mediaType: raw.mediaType === 'VIDEO' || raw.mediaType === 'IMAGE' ? raw.mediaType : 'TEXT',
          mediaUrl: raw.mediaUrl && /^https?:\/\//i.test(raw.mediaUrl) ? String(raw.mediaUrl) : '',
          mediaLabel: raw.mediaLabel ? String(raw.mediaLabel) : '',
          scheduledAt: new Date(raw.scheduledAt).toISOString(),
          status: raw.status === 'awaiting_approval' ? 'awaiting_approval' : 'pending',
          auto: Boolean(raw.auto),
          updatedAt: new Date().toISOString(),
        };

        if (prev) updated += 1;
        else added += 1;
        existingMap.set(cleanItem.id, cleanItem);
      }

      const merged = Array.from(existingMap.values()).sort(
        (a, b) => new Date(a.scheduledAt).getTime() - new Date(b.scheduledAt).getTime()
      );
      await writeJsonKey(QUEUE_KEY, merged);

      const logs = await readJsonKey(LOGS_KEY, []);
      const nextLogs = [
        {
          t: Date.now(),
          kind: 'plan',
          msg: `Sinkron jadwal server: ${added} baru, ${updated} diperbarui`,
        },
        ...(Array.isArray(logs) ? logs : []),
      ].slice(0, 60);
      await writeJsonKey(LOGS_KEY, nextLogs);

      return res.status(200).json({ ok: true, added, updated, total: merged.length });
    }

    if (req.method === 'DELETE') {
      if (req.query?.accountId) {
        const targetId = String(req.query.accountId);
        const accounts = await readJsonKey(ACCOUNTS_KEY, []);
        const filtered = (Array.isArray(accounts) ? accounts : []).filter(
          (a) => a.id !== targetId && a.userId !== targetId
        );
        await writeJsonKey(ACCOUNTS_KEY, filtered);
        return res.status(200).json({ ok: true, removedAccount: targetId, totalAccounts: filtered.length });
      }

      const id = req.query?.id ? String(req.query.id) : '';
      if (!id) {
        return res.status(400).json({ ok: false, error: 'Parameter ?id=... atau ?accountId=... wajib diisi.' });
      }
      const existing = await readJsonKey(QUEUE_KEY, []);
      const filtered = (Array.isArray(existing) ? existing : []).filter((it) => it.id !== id);
      await writeJsonKey(QUEUE_KEY, filtered);
      return res.status(200).json({ ok: true, removed: existing.length - filtered.length, total: filtered.length });
    }

    return res.status(405).json({ ok: false, error: 'Method tidak didukung' });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message || 'Internal Server Error' });
  }
};
