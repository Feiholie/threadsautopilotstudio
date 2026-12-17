// api/autopilot.js
// Cron handler Vercel (Multi-Akun Threads):
// 1. Terbitkan jadwal posting jatuh tempo ke masing-masing akun Threads (accountId).
// 2. Auto-reply 24/7 komentar masuk di postingan MILIK akun sendiri (pakai Gemini API).
// 3. Cari postingan ramai (keyword_search, butuh izin threads_keyword_search dari Meta)
//    & siapkan draf komentar nimbrung di Report (karena Meta API melarang auto-reply langsung ke root post akun lain).

const QUEUE_KEY = 'threadsai:queue';
const LOGS_KEY = 'threadsai:logs';
const ACCOUNTS_KEY = 'threadsai:accounts';
const REPLIED_KEY = 'threadsai:replied_ids';
const NIMBRUNG_KEY = 'threadsai:nimbrung';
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
  if (!secret) return true;
  const authHeader = req.headers.authorization || '';
  const querySecret = req.query?.secret ? String(req.query.secret) : '';
  return authHeader === `Bearer ${secret}` || querySecret === secret;
}

async function callGemini(promptText) {
  const key = (process.env.GEMINI_API_KEY || '').trim();
  if (!key) throw new Error('GEMINI_API_KEY belum diset di Vercel.');
  const model = process.env.GEMINI_MODEL || 'gemini-2.5-flash';
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(key)}`;

  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      contents: [{ parts: [{ text: promptText }] }],
      generationConfig: {
        temperature: 0.8,
        responseMimeType: 'application/json',
      },
    }),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data?.error?.message || `Gemini HTTP ${res.status}`);
  const rawText = data?.candidates?.[0]?.content?.parts?.[0]?.text || '';
  const cleaned = rawText.trim().replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/i, '');
  return JSON.parse(cleaned);
}

async function loadAllAccounts() {
  const stored = await readJsonKey(ACCOUNTS_KEY, []);
  const accounts = [];

  if (Array.isArray(stored)) {
    for (const a of stored) {
      if (a && a.userId && a.token) {
        accounts.push({
          id: String(a.id || a.userId),
          username: String(a.username || a.userId).replace(/^@/, ''),
          userId: String(a.userId),
          token: String(a.token),
          brandVoice: a.brandVoice ? String(a.brandVoice) : '',
        });
      }
    }
  }

  if (process.env.THREADS_ACCOUNTS_JSON) {
    try {
      const parsed = JSON.parse(process.env.THREADS_ACCOUNTS_JSON);
      if (Array.isArray(parsed)) {
        for (const a of parsed) {
          if (a && a.userId && a.token && !accounts.some((x) => x.userId === String(a.userId))) {
            accounts.push({
              id: String(a.id || a.userId),
              username: String(a.username || a.userId).replace(/^@/, ''),
              userId: String(a.userId),
              token: String(a.token),
              brandVoice: a.brandVoice ? String(a.brandVoice) : '',
            });
          }
        }
      }
    } catch {
      // Abaikan jika JSON env tidak valid
    }
  }

  if (process.env.THREADS_USER_ID && process.env.THREADS_ACCESS_TOKEN) {
    const uid = String(process.env.THREADS_USER_ID);
    if (!accounts.some((x) => x.userId === uid)) {
      accounts.push({
        id: 'default',
        username: String(process.env.THREADS_USERNAME || 'default').replace(/^@/, ''),
        userId: uid,
        token: String(process.env.THREADS_ACCESS_TOKEN),
        brandVoice: '',
      });
    }
  }

  return accounts;
}

function resolveAccount(item, accounts) {
  if (!accounts.length) return null;
  if (item.accountId && item.accountId !== 'default') {
    const match = accounts.find(
      (a) => a.id === item.accountId || a.userId === item.accountId || a.username === item.accountId
    );
    if (match) return match;
  }
  if (item.accountUsername) {
    const byName = accounts.find((a) => a.username.toLowerCase() === item.accountUsername.toLowerCase());
    if (byName) return byName;
  }
  return accounts[0];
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

  const createRes = await fetch(`https://graph.threads.net/v1.0/${encodeURIComponent(userId)}/threads`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: createParams.toString(),
  });
  const createData = await createRes.json();
  if (!createRes.ok || !createData.id) {
    throw new Error(createData?.error?.message || 'Gagal membuat container Threads.');
  }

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

// Auto-reply komentar baru di postingan milik akun sendiri
async function processAutoReplies(accounts, repliedIds, newLogs) {
  if (!process.env.GEMINI_API_KEY) return { replied: 0, skipped: 'NO_GEMINI_KEY' };
  const repliedSet = new Set(Array.isArray(repliedIds) ? repliedIds : []);
  let totalReplied = 0;
  const maxAgeMs = 3 * 24 * 3600 * 1000;

  for (const acct of accounts) {
    try {
      const postsRes = await fetch(
        `https://graph.threads.net/v1.0/me/threads?fields=id,text,timestamp&limit=5&access_token=${encodeURIComponent(acct.token)}`
      );
      const postsData = await postsRes.json();
      if (!postsRes.ok || !Array.isArray(postsData.data)) continue;

      const freshComments = [];
      for (const post of postsData.data) {
        const repRes = await fetch(
          `https://graph.threads.net/v1.0/${encodeURIComponent(post.id)}/replies?fields=id,text,username,timestamp&reverse=true&access_token=${encodeURIComponent(acct.token)}`
        );
        const repData = await repRes.json();
        if (!repRes.ok || !Array.isArray(repData.data)) continue;

        for (const c of repData.data) {
          if (!c.id || !c.text) continue;
          if (repliedSet.has(c.id)) continue;
          if (c.username && c.username.toLowerCase() === acct.username.toLowerCase()) continue;
          if (c.timestamp && Date.now() - new Date(c.timestamp).getTime() > maxAgeMs) continue;
          freshComments.push({
            id: c.id,
            user: c.username || 'pengguna',
            comment: String(c.text).slice(0, 300),
            on_post: String(post.text || '').slice(0, 120),
          });
          if (freshComments.length >= 5) break;
        }
        if (freshComments.length >= 5) break;
      }

      if (!freshComments.length) continue;

      const persona = acct.brandVoice || process.env.BRAND_VOICE || 'Ramah, santai, natural seperti orang asli Indonesia.';
      const ai = await callGemini(
        `Persona akun @${acct.username}: ${persona}\n` +
        `Balas komentar berikut dengan natural, relevan, ramah, maksimal 280 karakter, tanpa markdown atau hashtag spam.\n` +
        `${JSON.stringify(freshComments)}\n` +
        `Kembalikan HANYA JSON: {"replies":[{"id":"...","reply":"..."}]}`
      );

      for (const item of (ai.replies || [])) {
        if (!item.id || !item.reply) continue;
        try {
          await publishToThreads({
            userId: acct.userId,
            token: acct.token,
            text: String(item.reply).slice(0, 450),
            replyToId: item.id,
          });
          repliedSet.add(item.id);
          totalReplied += 1;
          newLogs.push({
            t: Date.now(),
            kind: 'reply',
            msg: `Auto-reply [@${acct.username}]: ${String(item.reply).slice(0, 65)}`,
          });
        } catch (err) {
          newLogs.push({
            t: Date.now(),
            kind: 'error',
            msg: `Gagal reply [@${acct.username}]: ${err.message}`,
          });
        }
      }
    } catch {
      // Lanjut ke akun berikutnya
    }
  }

  return { replied: totalReplied, updatedRepliedIds: Array.from(repliedSet).slice(-400) };
}

// Cari postingan ramai (keyword_search) & siapkan draf komentar nimbrung di Report.
// Catatan: API resmi Meta Threads menolak reply_to_id otomatis ke root post milik akun lain.
async function processViralDrafts(accounts, existingDrafts, newLogs) {
  const keywordsRaw = (process.env.DISCOVERY_KEYWORDS || '').trim();
  if (!keywordsRaw || !process.env.GEMINI_API_KEY || !accounts.length) {
    return { drafted: 0, drafts: existingDrafts };
  }

  const acct = accounts[0];
  const keywords = keywordsRaw.split(',').map((k) => k.trim()).filter(Boolean).slice(0, 2);
  const existing = Array.isArray(existingDrafts) ? existingDrafts : [];
  const seenUrls = new Set(existing.map((d) => d.permalink || d.targetId));
  let drafted = 0;

  for (const kw of keywords) {
    try {
      const sRes = await fetch(
        `https://graph.threads.net/v1.0/keyword_search?q=${encodeURIComponent(kw)}&search_type=TOP&limit=5&fields=id,text,permalink,username,has_replies,timestamp&access_token=${encodeURIComponent(acct.token)}`
      );
      const sData = await sRes.json();
      if (!sRes.ok || !Array.isArray(sData.data)) continue;

      const candidates = sData.data
        .filter((p) => p.text && p.permalink && !seenUrls.has(p.permalink))
        .filter((p) => !p.username || p.username.toLowerCase() !== acct.username.toLowerCase())
        .slice(0, 3);

      if (!candidates.length) continue;

      const ai = await callGemini(
        `Kamu social media strategist untuk akun @${acct.username}.\n` +
        `Buat komentar nimbrung yang natural, bernilai, tidak jualan kasar, maksimal 220 karakter, tanpa markdown.\n` +
        `${JSON.stringify(candidates.map((c) => ({ id: c.id, user: c.username, text: String(c.text).slice(0, 220) })))}\n` +
        `Kembalikan HANYA JSON: {"comments":[{"id":"...","comment":"..."}]}`
      );

      for (const c of (ai.comments || [])) {
        const target = candidates.find((x) => x.id === c.id);
        if (!target || !c.comment) continue;
        existing.unshift({
          targetId: target.id,
          keyword: kw,
          username: target.username || 'threads_user',
          targetText: String(target.text).slice(0, 180),
          permalink: target.permalink,
          draftComment: String(c.comment).slice(0, 350),
          createdAt: new Date().toISOString(),
        });
        seenUrls.add(target.permalink);
        drafted += 1;
      }
    } catch {
      // Lanjut jika keyword_search belum lolos App Review Meta
    }
  }

  if (drafted > 0) {
    newLogs.push({
      t: Date.now(),
      kind: 'plan',
      msg: `${drafted} draf komentar nimbrung siap disalin di Report`,
    });
  }

  return { drafted, drafts: existing.slice(0, 30) };
}

module.exports = async function handler(req, res) {
  if (req.method !== 'GET' && req.method !== 'POST') {
    return res.status(405).json({ ok: false, error: 'Method tidak didukung' });
  }

  if (!checkCronAuth(req)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized: CRON_SECRET tidak cocok.' });
  }

  const accounts = await loadAllAccounts().catch(() => []);
  if (!accounts.length) {
    return res.status(500).json({
      ok: false,
      error: 'Belum ada akun Threads tersimpan (di Redis maupun env THREADS_ACCOUNTS_JSON / THREADS_USER_ID).',
    });
  }

  const lockAcquired = await redisCommand(['SET', LOCK_KEY, '1', 'EX', '120', 'NX']).catch(() => null);
  if (lockAcquired !== 'OK') {
    return res.status(200).json({ ok: true, skipped: true, reason: 'Autopilot sedang berjalan di proses lain.' });
  }

  try {
    const [rawQueue, rawLogs, rawReplied, rawNimbrung] = await Promise.all([
      readJsonKey(QUEUE_KEY, []),
      readJsonKey(LOGS_KEY, []),
      readJsonKey(REPLIED_KEY, []),
      readJsonKey(NIMBRUNG_KEY, []),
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

    // 1. Terbitkan postingan terjadwal jatuh tempo
    for (const item of dueItems) {
      const acct = resolveAccount(item, accounts);
      const label = acct ? `@${acct.username}` : 'akun?';

      if (!acct) {
        item.status = 'failed';
        item.error = `Akun untuk "${item.accountId || 'default'}" tidak ditemukan.`;
        failed += 1;
        newLogs.push({ t: Date.now(), kind: 'error', msg: `Gagal terbit [${label}]: ${item.error}` });
        continue;
      }

      try {
        const postId = await publishToThreads({
          userId: acct.userId,
          token: acct.token,
          text: item.text,
          mediaType: item.mediaType,
          mediaUrl: item.mediaUrl,
        });
        item.status = 'published';
        item.accountId = acct.id;
        item.accountUsername = acct.username;
        item.threadsPostId = postId;
        item.publishedAt = new Date().toISOString();
        delete item.error;
        published += 1;
        newLogs.push({
          t: Date.now(),
          kind: 'post',
          msg: `Terbit otomatis [${label}]: ${String(item.text).slice(0, 70)}`,
        });
      } catch (err) {
        item.status = 'failed';
        item.error = err.message || 'Gagal publish';
        failed += 1;
        newLogs.push({
          t: Date.now(),
          kind: 'error',
          msg: `Gagal terbit [${label}]: ${String(item.text).slice(0, 50)} (${item.error})`,
        });
      }
    }

    // 2. Auto-reply komentar baru di postingan akun sendiri (aktif jika GEMINI_API_KEY diset)
    const replyResult = process.env.AUTO_REPLY_ENABLED === 'false'
      ? { replied: 0 }
      : await processAutoReplies(accounts, rawReplied, newLogs);

    if (replyResult.updatedRepliedIds) {
      await writeJsonKey(REPLIED_KEY, replyResult.updatedRepliedIds);
    }

    // 3. Siapkan draf komentar nimbrung untuk postingan ramai (jika DISCOVERY_KEYWORDS diset)
    const viralResult = await processViralDrafts(accounts, rawNimbrung, newLogs);
    if (viralResult.drafted > 0) {
      await writeJsonKey(NIMBRUNG_KEY, viralResult.drafts);
    }

    if (dueItems.length > 0) {
      await writeJsonKey(QUEUE_KEY, queue);
    }
    if (newLogs.length > 0) {
      const mergedLogs = [...newLogs.reverse(), ...logs].slice(0, 60);
      await writeJsonKey(LOGS_KEY, mergedLogs);
    }

    return res.status(200).json({
      ok: true,
      accountsCount: accounts.length,
      checked: queue.length,
      due: dueItems.length,
      published,
      failed,
      replied: replyResult.replied || 0,
      nimbrungDrafted: viralResult.drafted || 0,
      timestamp: new Date().toISOString(),
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message || 'Internal Server Error' });
  } finally {
    await redisCommand(['DEL', LOCK_KEY]).catch(() => {});
  }
};
