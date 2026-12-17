// api/autopilot.js
// Cron handler Vercel: cek jadwal jatuh tempo di Upstash Redis & terbitkan ke Meta Threads API.
// Aman dari duplikasi menggunakan Redis lock (threadsai:lock).

const QUEUE_KEY = 'threadsai:queue';
const LOGS_KEY = 'threadsai:logs';
const LOCK_KEY = 'threadsai:lock';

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

function checkCronAuth(req) {
  const secret = process.env.CRON_SECRET;
  if (!secret) return true; // Disarankan selalu isi CRON_SECRET di Environment Variables Vercel
  const authHeader = req.headers.authorization || '';
  const querySecret = req.query?.secret ? String(req.query.secret) : '';
  return authHeader === `Bearer ${secret}` || querySecret === secret;
}

async function publishToThreads({ userId, token, text, mediaType, mediaUrl, replyToId }) {
  const isPublicMedia = mediaUrl && /^https?:\/\//i.test(mediaUrl);
  const effectiveType = (mediaType === 'VIDEO' || mediaType === 'IMAGE') && isPublicMedia ? mediaType : 'TEXT';

  const createParams = new URLSearchParams({
    media_type: effectiveType,
    text: String(text).slice(0, 500),
    access_token: token,
  });
  if (effectiveType === 'IMAGE') createParams.set('image_url', mediaUrl);
  if (effectiveType === 'VIDEO') createParams.set('video_url', mediaUrl);
  if (replyToId) createParams.set('reply_to_id', String(replyToId));

  // Langkah 1: Buat container media/teks
  const createRes = await fetch(`https://graph.threads.net/v1.0/${encodeURIComponent(userId)}/threads`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: createParams.toString(),
  });
  const createData = await createRes.json();
  if (!createRes.ok || !createData.id) {
    throw new Error(createData?.error?.message || 'Gagal membuat container Threads.');
  }

  // Langkah 2: Polling status jika berupa gambar/video
  if (effectiveType !== 'TEXT') {
    for (let attempt = 0; attempt < 8; attempt++) {
      await new Promise((r) => setTimeout(r, 3000));
      const statusRes = await fetch(
        `https://graph.threads.net/v1.0/${encodeURIComponent(createData.id)}?fields=status,error_message&access_token=${encodeURIComponent(token)}`
      );
      const statusData = await statusRes.json();
      if (statusData.status === 'FINISHED' || statusData.status === 'PUBLISHED') break;
      if (statusData.status === 'ERROR' || statusData.status === 'EXPIRED') {
        throw new Error(statusData.error_message || `Container media gagal: ${statusData.status}`);
      }
    }
  }

  // Langkah 3: Terbitkan container ke feed Threads
  const publishParams = new URLSearchParams({
    creation_id: createData.id,
    access_token: token,
  });
  const pubRes = await fetch(`https://graph.threads.net/v1.0/${encodeURIComponent(userId)}/threads_publish`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: publishParams.toString(),
  });
  const pubData = await pubRes.json();
  if (!pubRes.ok || !pubData.id) {
    throw new Error(pubData?.error?.message || 'Gagal menerbitkan postingan Threads.');
  }

  return pubData.id;
}

module.exports = async function handler(req, res) {
  if (req.method !== 'GET' && req.method !== 'POST') {
    return res.status(405).json({ ok: false, error: 'Method tidak didukung' });
  }

  if (!checkCronAuth(req)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized: CRON_SECRET tidak cocok.' });
  }

  const userId = process.env.THREADS_USER_ID;
  const token = process.env.THREADS_ACCESS_TOKEN;
  if (!userId || !token) {
    return res.status(500).json({
      ok: false,
      error: 'Env THREADS_USER_ID atau THREADS_ACCESS_TOKEN belum diset di Vercel.',
    });
  }

  // Kunci sementara 120 detik agar dua eksekusi cron tidak memposting dua kali
  const lockAcquired = await redisCommand(['SET', LOCK_KEY, '1', 'EX', '120', 'NX']).catch(() => null);
  if (lockAcquired !== 'OK') {
    return res.status(200).json({ ok: true, skipped: true, reason: 'Autopilot sedang berjalan di proses lain.' });
  }

  try {
    const [rawQueue, rawLogs] = await Promise.all([
      readJsonKey(QUEUE_KEY, []),
      readJsonKey(LOGS_KEY, []),
    ]);

    const queue = Array.isArray(rawQueue) ? rawQueue : [];
    const logs = Array.isArray(rawLogs) ? rawLogs : [];
    const now = Date.now();

    const dueItems = queue.filter(
      (item) => item.status === 'pending' && new Date(item.scheduledAt).getTime() <= now
    );

    let published = 0;
    let failed = 0;
    const newLogs = [];

    for (const item of dueItems) {
      try {
        const postId = await publishToThreads({
          userId,
          token,
          text: item.text,
          mediaType: item.mediaType,
          mediaUrl: item.mediaUrl,
        });
        item.status = 'published';
        item.threadsPostId = postId;
        item.publishedAt = new Date().toISOString();
        delete item.error;
        published += 1;
        newLogs.push({
          t: Date.now(),
          kind: 'post',
          msg: `Terbit otomatis: ${String(item.text).slice(0, 70)}`,
        });
      } catch (err) {
        item.status = 'failed';
        item.error = err.message || 'Gagal publish';
        failed += 1;
        newLogs.push({
          t: Date.now(),
          kind: 'error',
          msg: `Gagal terbit: ${String(item.text).slice(0, 50)} (${item.error})`,
        });
      }
    }

    if (dueItems.length > 0) {
      await writeJsonKey(QUEUE_KEY, queue);
      const mergedLogs = [...newLogs.reverse(), ...logs].slice(0, 60);
      await writeJsonKey(LOGS_KEY, mergedLogs);
    }

    return res.status(200).json({
      ok: true,
      checked: queue.length,
      due: dueItems.length,
      published,
      failed,
      timestamp: new Date().toISOString(),
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message || 'Internal Server Error' });
  } finally {
    await redisCommand(['DEL', LOCK_KEY]).catch(() => {});
  }
}
