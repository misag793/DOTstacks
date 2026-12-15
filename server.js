const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');

const PORT = process.env.PORT || 3000;
const DB_FILE = path.join(__dirname, 'db.json');
const PUBLIC_DIR = path.join(__dirname, 'public');
const DATABASE_URL = process.env.DATABASE_URL || '';

function createEmptyDB() {
  return {
    users: [],
    contacts: {},
    chats: [],
    messages: [],
    codes: {},
    sessions: {},
  };
}

let pool = null;
if (DATABASE_URL) {
  pool = new Pool({
    connectionString: DATABASE_URL,
    ssl: DATABASE_URL.includes('localhost') ? false : { rejectUnauthorized: false },
  });
}

let db = createEmptyDB();
let saveQueue = Promise.resolve();

async function reloadFromStorage() {
  if (pool) {
    try {
      const res = await pool.query('SELECT payload FROM app_state WHERE id = 1');
      if (res.rows.length > 0 && res.rows[0].payload) {
        const remote = res.rows[0].payload;
        db = {
          ...createEmptyDB(),
          ...remote,
          sessions: { ...(remote.sessions || {}), ...(db.sessions || {}) },
          codes: { ...(remote.codes || {}), ...(db.codes || {}) },
        };
      }
    } catch (err) {
      console.error('Ошибка чтения из PostgreSQL:', err.message);
    }
    return;
  }
  try {
    if (fs.existsSync(DB_FILE)) {
      const raw = fs.readFileSync(DB_FILE, 'utf8');
      const parsed = JSON.parse(raw);
      db = {
        ...createEmptyDB(),
        ...parsed,
        sessions: { ...(parsed.sessions || {}), ...(db.sessions || {}) },
        codes: { ...(parsed.codes || {}), ...(db.codes || {}) },
      };
    }
  } catch (err) {
    console.error('Ошибка чтения db.json:', err.message);
  }
}

async function writeDBOnce() {
  const json = JSON.stringify(db);
  if (pool) {
    await pool.query(
      `INSERT INTO app_state (id, payload, updated_at)
       VALUES (1, $1::jsonb, NOW())
       ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()`,
      [json]
    );
    return;
  }
  await fs.promises.writeFile(DB_FILE, JSON.stringify(db, null, 2), 'utf8');
}

function saveDBNow() {
  saveQueue = saveQueue
    .then(() => writeDBOnce())
    .catch((err) => {
      console.error('Ошибка сохранения базы:', err.message);
      throw err;
    });
  return saveQueue;
}

function saveDB() {
  saveDBNow().catch(() => {});
}

async function initDB() {
  if (pool) {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS app_state (
        id INTEGER PRIMARY KEY,
        payload JSONB NOT NULL,
        updated_at TIMESTAMPTZ DEFAULT NOW()
      )
    `);
    const res = await pool.query('SELECT payload FROM app_state WHERE id = 1');
    if (res.rows.length > 0 && res.rows[0].payload) {
      db = { ...createEmptyDB(), ...res.rows[0].payload };
      console.log(`База загружена из PostgreSQL (пользователей: ${db.users.length})`);
    } else {
      await saveDBNow();
      console.log('Создана новая постоянная база в PostgreSQL');
    }
    return;
  }
  await reloadFromStorage();
  await saveDBNow();
}

function genId(prefix) {
  return `${prefix}_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
}

function cleanHandle(u) {
  const s = String(u || '').trim().replace(/^@+/, '');
  return s ? '@' + s : '';
}

function cleanDigits(s) {
  return String(s || '').replace(/\D/g, '');
}

// Строгий поиск для регистрации, входа и добавления по точному ID
function findUserExact(identifier) {
  const raw = String(identifier || '').trim().toLowerCase();
  if (!raw) return null;

  const h = raw.replace(/^@+/, '').trim();
  const d = cleanDigits(raw);

  // Если передан номер телефона (только цифры, +, пробелы, дефисы)
  const isPhoneInput = /^[\d\s+\-()]+$/.test(raw);

  if (isPhoneInput) {
    if (d.length < 7) return null;
    return db.users.find((u) => cleanDigits(u.virtualNumber) === d) || null;
  }

  if (!h) return null;
  return (
    db.users.find((u) => String(u.username || '').toLowerCase().replace(/^@+/, '') === h) || null
  );
}

// Частичный поиск ТОЛЬКО для поисковой строки контактов/чатов
function matchesUserSearch(u, rawQuery) {
  const raw = String(rawQuery || '').trim().toLowerCase();
  if (!raw) return false;

  const textQuery = raw.replace(/^@+/, '').trim();
  const digitsQuery = cleanDigits(raw);

  const uName = (u.displayName || '').toLowerCase();
  const uHandle = (u.username || '').toLowerCase().replace(/^@+/, '');
  const uFullHandle = '@' + uHandle;
  const uPhone = (u.virtualNumber || '').toLowerCase();
  const uDigits = cleanDigits(u.virtualNumber);

  if (digitsQuery.length >= 3 && uDigits.includes(digitsQuery)) {
    return true;
  }

  if (textQuery.length > 0 && !/^\+?\d[\d\s-]*$/.test(raw)) {
    if (
      uHandle.includes(textQuery) ||
      uFullHandle.includes(raw) ||
      uName.includes(textQuery) ||
      uPhone.includes(textQuery)
    ) {
      return true;
    }
  }
  return false;
}

const activeSocketsByUser = new Map();

function cleanupSocket(userId, ws) {
  const set = activeSocketsByUser.get(userId);
  if (!set) return false;
  const existed = set.delete(ws);
  for (const s of Array.from(set)) {
    if (s.readyState !== 1) set.delete(s);
  }
  if (set.size === 0) {
    activeSocketsByUser.delete(userId);
  }
  return existed;
}

function isUserOnline(u) {
  if (!u || u.hideOnline) return false;
  const sockets = activeSocketsByUser.get(u.id);
  if (!sockets || sockets.size === 0) return false;
  for (const ws of sockets) {
    if (ws.readyState === 1 && ws.isAlive !== false) return true;
  }
  return false;
}

function getOnlineUserIds() {
  const ids = [];
  for (const u of db.users) {
    if (isUserOnline(u)) ids.push(u.id);
  }
  return ids;
}

function formatUserPublic(u) {
  return {
    id: u.id,
    displayName: u.displayName,
    username: u.username,
    virtualNumber: u.virtualNumber,
    bio: u.bio || '',
    avatarColor: u.avatarColor || '#4ca3dd',
    isOnline: isUserOnline(u),
    hideOnline: Boolean(u.hideOnline),
    lastSeenAt: u.lastSeenAt,
  };
}

function ensureSavedChat(userId) {
  let saved = db.chats.find((c) => c.type === 'saved' && c.memberIds.includes(userId));
  if (!saved) {
    saved = {
      id: `saved_${userId}`,
      type: 'saved',
      title: 'Избранное',
      ownerId: userId,
      memberIds: [userId],
      unreadBy: {},
    };
    db.chats.unshift(saved);
  }
  return saved;
}

function formatMessageForUser(m, meId) {
  const sender = db.users.find((u) => u.id === m.senderId);
  let replyTo = null;
  if (m.replyToId) {
    const orig = db.messages.find((x) => x.id === m.replyToId);
    if (orig) {
      const origSender = db.users.find((u) => u.id === orig.senderId);
      replyTo = {
        id: orig.id,
        senderName: origSender?.displayName || 'Пользователь',
        content: orig.deletedForAll
          ? 'Сообщение удалено'
          : orig.content || (orig.msgType === 'img' ? 'Фотография' : orig.msgType === 'gif' ? 'GIF' : 'Видеосообщение'),
      };
    }
  }
  return {
    id: m.id,
    chatId: m.chatId,
    senderId: m.senderId,
    senderName: sender?.displayName || 'Пользователь',
    senderVirtualNumber: sender?.virtualNumber || '',
    msgType: m.msgType,
    content: m.deletedForAll ? 'Сообщение удалено' : m.content,
    mediaSrc: m.deletedForAll ? '' : m.mediaSrc || '',
    createdAt: m.createdAt,
    editedAt: m.editedAt || null,
    deletedForAll: Boolean(m.deletedForAll),
    forwardedFromName: m.forwardedFromName || '',
    replyTo,
    isOutgoing: m.senderId === meId,
    isRead: Boolean(m.isRead),
  };
}

function formatChatForUser(c, meId) {
  const visibleMsgs = db.messages.filter(
    (m) => m.chatId === c.id && !(m.hiddenFor || []).includes(meId)
  );
  const last = visibleMsgs.at(-1) || null;
  let title = c.title;
  let peer = null;

  if (c.type === 'saved') {
    title = 'Избранное';
  } else if (c.type === 'direct') {
    const peerId = c.memberIds.find((id) => id !== meId) || meId;
    const pUser = db.users.find((u) => u.id === peerId);
    if (pUser) {
      peer = formatUserPublic(pUser);
      title = pUser.displayName;
    } else {
      title = 'Диалог';
    }
  }

  const members = c.memberIds
    .map((id) => {
      const u = db.users.find((x) => x.id === id);
      if (!u) return null;
      return {
        ...formatUserPublic(u),
        role: c.ownerId === u.id ? 'owner' : 'member',
      };
    })
    .filter(Boolean);

  return {
    id: c.id,
    type: c.type,
    title,
    peer,
    members,
    membersCount: members.length,
    unreadCount: (c.unreadBy && c.unreadBy[meId]) || 0,
    lastMessage: last ? formatMessageForUser(last, meId) : null,
  };
}

function sendToUser(userId, payload) {
  const set = activeSocketsByUser.get(userId);
  if (!set || set.size === 0) return false;
  const raw = JSON.stringify(payload);
  let sent = false;
  for (const ws of Array.from(set)) {
    if (ws.readyState === 1) {
      try {
        ws.send(raw);
        sent = true;
      } catch (_) {
        cleanupSocket(userId, ws);
      }
    } else {
      cleanupSocket(userId, ws);
    }
  }
  return sent;
}

function broadcastPresence() {
  const onlineUserIds = getOnlineUserIds();
  const payload = JSON.stringify({ type: 'presence:update', onlineUserIds });
  for (const [uid, set] of Array.from(activeSocketsByUser.entries())) {
    for (const ws of Array.from(set)) {
      if (ws.readyState === 1) {
        try {
          ws.send(payload);
        } catch (_) {
          cleanupSocket(uid, ws);
        }
      } else {
        cleanupSocket(uid, ws);
      }
    }
  }
}

function buildIceServers() {
  const servers = [
    {
      urls: [
        'stun:stun.l.google.com:19302',
        'stun:stun1.l.google.com:19302',
        'stun:stun2.l.google.com:19302',
        'stun:stun.cloudflare.com:3478',
      ],
    },
  ];

  const envUrls = String(process.env.TURN_URLS || '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);

  if (envUrls.length > 0) {
    const entry = { urls: envUrls };
    if (process.env.TURN_USERNAME) entry.username = process.env.TURN_USERNAME;
    if (process.env.TURN_CREDENTIAL) entry.credential = process.env.TURN_CREDENTIAL;
    servers.push(entry);
    return servers;
  }

  servers.push({
    urls: [
      'turn:openrelay.metered.ca:80',
      'turn:openrelay.metered.ca:443',
      'turn:openrelay.metered.ca:443?transport=tcp',
    ],
    username: 'openrelayproject',
    credential: 'openrelayproject',
  });

  return servers;
}

const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '18mb' }));

app.use((req, res, next) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  next();
});

const HTML_FILE = fs.existsSync(path.join(PUBLIC_DIR, 'index.html'))
  ? path.join(PUBLIC_DIR, 'index.html')
  : path.join(__dirname, 'index.html');

if (fs.existsSync(PUBLIC_DIR)) {
  app.use(express.static(PUBLIC_DIR));
}
app.use(express.static(__dirname));

app.get('/', (req, res) => {
  if (fs.existsSync(HTML_FILE)) {
    return res.sendFile(HTML_FILE);
  }
  res.status(404).send('Файл index.html не найден.');
});

app.get('/healthz', async (req, res) => {
  res.status(200).json({
    ok: true,
    storage: pool ? 'postgresql' : 'local-json',
    usersCount: db.users.length,
    onlineUsersCount: getOnlineUserIds().length,
  });
});

app.get('/api/ice-servers', (req, res) => {
  res.json({ iceServers: buildIceServers() });
});

async function authMiddleware(req, res, next) {
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7).trim() : '';
  if (!token) return res.status(401).json({ error: 'Не авторизован' });

  let userId = db.sessions[token];
  if (!userId && pool) {
    await reloadFromStorage();
    userId = db.sessions[token];
  }
  if (!userId) return res.status(401).json({ error: 'Не авторизован' });
  const user = db.users.find((u) => u.id === userId);
  if (!user) return res.status(401).json({ error: 'Пользователь не найден' });
  req.user = user;
  req.token = token;
  next();
}

app.post('/api/register', async (req, res) => {
  try {
    await reloadFromStorage();
    const name = String(req.body.displayName || '').trim();
    const handle = cleanHandle(req.body.username);
    const password = String(req.body.password || '');

    if (!name) return res.status(400).json({ error: 'Введите ваше имя' });
    if (handle.length < 4) return res.status(400).json({ error: 'Username должен быть не короче 3 символов' });
    if (!/^@[a-zA-Z0-9_]+$/.test(handle)) {
      return res.status(400).json({ error: 'Username может содержать только латиницу, цифры и _' });
    }
    if (password.length < 4) return res.status(400).json({ error: 'Пароль должен быть не короче 4 символов' });

    // Строгая проверка только по точному совпадению @username
    const existing = findUserExact(handle);
    if (existing) {
      return res.status(400).json({ error: `Юзернейм ${handle} уже занят` });
    }

    let virtualNumber = '';
    do {
      const p1 = String(Math.floor(100 + Math.random() * 899));
      const p2 = String(Math.floor(10 + Math.random() * 89));
      const p3 = String(Math.floor(10 + Math.random() * 89));
      virtualNumber = `+999 ${p1} ${p2} ${p3}`;
    } while (findUserExact(virtualNumber));

    const colors = ['#4ca3dd', '#2ea043', '#c86d7c', '#8b5cf6', '#d97706', '#0d9488'];
    const newUser = {
      id: genId('u'),
      displayName: name,
      username: handle,
      virtualNumber,
      password,
      bio: '',
      avatarColor: colors[db.users.length % colors.length],
      hideOnline: false,
      lastSeenAt: new Date().toISOString(),
    };

    db.users.push(newUser);
    db.contacts[newUser.id] = [];
    ensureSavedChat(newUser.id);

    const code = String(Math.floor(100000 + Math.random() * 900000));
    db.codes[virtualNumber] = { code, userId: newUser.id };

    await saveDBNow();
    return res.json({ virtualNumber, verificationCode: code });
  } catch (err) {
    return res.status(500).json({ error: 'Ошибка регистрации: ' + err.message });
  }
});

app.post('/api/login', async (req, res) => {
  await reloadFromStorage();
  const identifier = String(req.body.identifier || '').trim();
  const password = String(req.body.password || '');

  if (!identifier || !password) {
    return res.status(400).json({ error: 'Введите номер/@username и пароль' });
  }

  // Только строгий поиск по точному совпадению
  const u = findUserExact(identifier);
  if (!u || !u.password || u.password !== password) {
    return res.status(401).json({ error: 'Аккаунт не найден или неверный пароль' });
  }

  u.lastSeenAt = new Date().toISOString();
  ensureSavedChat(u.id);
  const token = `tok_${crypto.randomBytes(16).toString('hex')}`;
  db.sessions[token] = u.id;
  await saveDBNow();
  return res.json({ token, user: formatUserPublic(u) });
});

app.post('/api/request-code', async (req, res) => {
  await reloadFromStorage();
  const identifier = String(req.body.identifier || '').trim();
  const u = findUserExact(identifier);
  if (!u) return res.status(404).json({ error: 'Аккаунт с таким номером или @username не найден' });

  const code = String(Math.floor(100000 + Math.random() * 900000));
  db.codes[u.virtualNumber] = { code, userId: u.id };
  await saveDBNow();
  return res.json({ virtualNumber: u.virtualNumber, username: u.username, verificationCode: code });
});

app.post('/api/verify-code', async (req, res) => {
  await reloadFromStorage();
  const identifier = String(req.body.identifier || '').trim();
  const code = String(req.body.code || '').trim();
  const u = findUserExact(identifier);
  if (!u) return res.status(404).json({ error: 'Пользователь не найден' });

  const rec = db.codes[u.virtualNumber];
  if (!rec || !code || rec.code !== code) {
    return res.status(400).json({ error: 'Неверный код подтверждения' });
  }

  delete db.codes[u.virtualNumber];
  u.lastSeenAt = new Date().toISOString();
  ensureSavedChat(u.id);
  const token = `tok_${crypto.randomBytes(16).toString('hex')}`;
  db.sessions[token] = u.id;
  await saveDBNow();
  return res.json({ token, user: formatUserPublic(u) });
});

app.get('/api/me', authMiddleware, async (req, res) => {
  req.user.lastSeenAt = new Date().toISOString();
  ensureSavedChat(req.user.id);
  saveDB();
  res.json({ user: formatUserPublic(req.user), onlineUserIds: getOnlineUserIds() });
});

app.post('/api/logout', authMiddleware, async (req, res) => {
  req.user.lastSeenAt = new Date().toISOString();
  delete db.sessions[req.token];
  const sockets = activeSocketsByUser.get(req.user.id);
  if (sockets) {
    for (const ws of Array.from(sockets)) {
      try { ws.close(4002, 'Logout'); } catch (_) {}
    }
    activeSocketsByUser.delete(req.user.id);
  }
  await saveDBNow();
  broadcastPresence();
  res.json({ ok: true });
});

app.patch('/api/profile', authMiddleware, async (req, res) => {
  const { displayName, username, bio, password, hideOnline } = req.body;
  if (displayName !== undefined) {
    if (!String(displayName).trim()) return res.status(400).json({ error: 'Имя не может быть пустым' });
    req.user.displayName = String(displayName).trim();
  }
  if (username !== undefined) {
    const h = cleanHandle(username);
    if (h.length < 4) return res.status(400).json({ error: 'Слишком короткий @username' });
    const other = findUserExact(h);
    if (other && other.id !== req.user.id) return res.status(400).json({ error: 'Этот @username уже занят' });
    req.user.username = h;
  }
  if (bio !== undefined) req.user.bio = String(bio);
  if (password) {
    if (String(password).length < 4) return res.status(400).json({ error: 'Пароль минимум 4 символа' });
    req.user.password = String(password);
  }
  if (typeof hideOnline === 'boolean') req.user.hideOnline = hideOnline;
  await saveDBNow();
  broadcastPresence();
  res.json({ user: formatUserPublic(req.user) });
});

app.get('/api/users/search', authMiddleware, async (req, res) => {
  const q = String(req.query.q || '').trim();
  if (!q) return res.json({ users: [] });

  const myContacts = new Set(db.contacts[req.user.id] || []);
  const users = db.users
    .filter((u) => u.id !== req.user.id && matchesUserSearch(u, q))
    .map((u) => ({
      ...formatUserPublic(u),
      isContact: myContacts.has(u.id),
    }));
  res.json({ users });
});

app.get('/api/contacts', authMiddleware, async (req, res) => {
  const ids = db.contacts[req.user.id] || [];
  const contacts = ids
    .map((id) => db.users.find((u) => u.id === id))
    .filter(Boolean)
    .map((u) => ({ ...formatUserPublic(u), isContact: true }));
  res.json({ contacts });
});

app.post('/api/contacts', authMiddleware, async (req, res) => {
  const target = findUserExact(req.body.identifier);
  if (!target) return res.status(404).json({ error: 'Пользователь не найден (введите точный @username или +999...)' });
  if (target.id === req.user.id) return res.status(400).json({ error: 'Нельзя добавить себя' });
  db.contacts[req.user.id] = db.contacts[req.user.id] || [];
  if (!db.contacts[req.user.id].includes(target.id)) {
    db.contacts[req.user.id].push(target.id);
    await saveDBNow();
  }
  res.json({ ok: true });
});

app.get('/api/chats', authMiddleware, async (req, res) => {
  ensureSavedChat(req.user.id);
  const chats = db.chats
    .filter((c) => c.memberIds.includes(req.user.id))
    .map((c) => formatChatForUser(c, req.user.id));
  chats.sort((a, b) => {
    if (a.type === 'saved' && b.type !== 'saved') return -1;
    if (b.type === 'saved' && a.type !== 'saved') return 1;
    const aTime = a.lastMessage ? new Date(a.lastMessage.createdAt).getTime() : 0;
    const bTime = b.lastMessage ? new Date(b.lastMessage.createdAt).getTime() : 0;
    return bTime - aTime;
  });
  res.json({ chats, onlineUserIds: getOnlineUserIds() });
});

app.post('/api/chats/direct', authMiddleware, async (req, res) => {
  const { targetUserId } = req.body;
  if (targetUserId === req.user.id) {
    const saved = ensureSavedChat(req.user.id);
    return res.json({ chat: formatChatForUser(saved, req.user.id) });
  }
  const target = db.users.find((u) => u.id === targetUserId);
  if (!target) return res.status(404).json({ error: 'Пользователь не найден' });

  const sortedPair = [req.user.id, targetUserId].sort();
  const directId = `dm_${sortedPair[0]}_${sortedPair[1]}`;
  let chat = db.chats.find(
    (c) =>
      c.id === directId ||
      (c.type === 'direct' &&
        c.memberIds.length === 2 &&
        c.memberIds.includes(req.user.id) &&
        c.memberIds.includes(targetUserId))
  );
  if (!chat) {
    chat = {
      id: directId,
      type: 'direct',
      title: '',
      memberIds: [req.user.id, targetUserId],
      unreadBy: {},
    };
    db.chats.push(chat);
    await saveDBNow();
    sendToUser(targetUserId, { type: 'chat:updated' });
  }
  res.json({ chat: formatChatForUser(chat, req.user.id) });
});

app.post('/api/chats/group', authMiddleware, async (req, res) => {
  const { title, type = 'group', members = [] } = req.body;
  if (!String(title || '').trim()) return res.status(400).json({ error: 'Введите название' });
  const memberIds = [req.user.id];
  for (const ident of members) {
    const u = findUserExact(ident);
    if (u && !memberIds.includes(u.id)) memberIds.push(u.id);
  }
  const chat = {
    id: genId('grp'),
    type: type === 'channel' ? 'channel' : 'group',
    title: String(title).trim(),
    ownerId: req.user.id,
    memberIds,
    unreadBy: {},
  };
  db.chats.push(chat);
  db.messages.push({
    id: genId('msg'),
    chatId: chat.id,
    senderId: req.user.id,
    msgType: 'system',
    content: `${req.user.displayName} создал(а) ${chat.type === 'channel' ? 'канал' : 'группу'} «${chat.title}»`,
    createdAt: new Date().toISOString(),
    isRead: true,
  });
  await saveDBNow();
  for (const mid of memberIds) {
    if (mid !== req.user.id) sendToUser(mid, { type: 'chat:updated' });
  }
  res.json({ chat: formatChatForUser(chat, req.user.id) });
});

app.post('/api/chats/:chatId/members', authMiddleware, async (req, res) => {
  const chat = db.chats.find((c) => c.id === req.params.chatId);
  if (!chat) return res.status(404).json({ error: 'Чат не найден' });
  const target = findUserExact(req.body.identifier);
  if (!target) return res.status(404).json({ error: 'Пользователь не найден (введите точный @username или +999...)' });
  if (chat.memberIds.includes(target.id)) return res.status(400).json({ error: 'Уже в списке участников' });

  chat.memberIds.push(target.id);
  const sysMsg = {
    id: genId('msg'),
    chatId: chat.id,
    senderId: req.user.id,
    msgType: 'system',
    content: `${req.user.displayName} добавил(а) ${target.displayName}`,
    createdAt: new Date().toISOString(),
    isRead: true,
  };
  db.messages.push(sysMsg);
  await saveDBNow();
  for (const mid of chat.memberIds) {
    sendToUser(mid, { type: 'chat:updated' });
    sendToUser(mid, {
      type: 'message:new',
      chatId: chat.id,
      message: formatMessageForUser(sysMsg, mid),
    });
  }
  res.json({ ok: true });
});

app.get('/api/chats/:chatId/messages', authMiddleware, async (req, res) => {
  const chat = db.chats.find((c) => c.id === req.params.chatId && c.memberIds.includes(req.user.id));
  if (!chat) return res.status(404).json({ error: 'Чат не найден' });
  const limit = Number(req.query.limit) || 120;
  const messages = db.messages
    .filter((m) => m.chatId === chat.id && !(m.hiddenFor || []).includes(req.user.id))
    .slice(-limit)
    .map((m) => formatMessageForUser(m, req.user.id));
  res.json({ messages });
});

app.post('/api/chats/:chatId/read', authMiddleware, async (req, res) => {
  const chat = db.chats.find((c) => c.id === req.params.chatId && c.memberIds.includes(req.user.id));
  if (!chat) return res.json({ ok: true });
  let changed = false;
  if (chat.unreadBy && chat.unreadBy[req.user.id]) {
    chat.unreadBy[req.user.id] = 0;
    changed = true;
  }
  for (const m of db.messages) {
    if (m.chatId === chat.id && m.senderId !== req.user.id && !m.isRead) {
      m.isRead = true;
      changed = true;
    }
  }
  if (changed) {
    await saveDBNow();
    for (const mid of chat.memberIds) {
      if (mid !== req.user.id) {
        sendToUser(mid, { type: 'chat:read', chatId: chat.id, readerId: req.user.id });
      }
    }
  }
  res.json({ ok: true });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const heartbeatInterval = setInterval(() => {
  let presenceDirty = false;
  wss.clients.forEach((client) => {
    if (client.isAlive === false) {
      if (client.userId && cleanupSocket(client.userId, client)) {
        const u = db.users.find((x) => x.id === client.userId);
        if (u) u.lastSeenAt = new Date().toISOString();
        presenceDirty = true;
      }
      return client.terminate();
    }
    client.isAlive = false;
    try {
      client.ping();
    } catch (_) {
      if (client.userId && cleanupSocket(client.userId, client)) {
        presenceDirty = true;
      }
    }
  });
  if (presenceDirty) {
    saveDB();
    broadcastPresence();
  }
}, 15000);

server.on('close', () => {
  clearInterval(heartbeatInterval);
});

wss.on('connection', async (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  let token = '';
  try {
    const parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    token = parsedUrl.searchParams.get('token') || '';
  } catch (_) {
    ws.close(4000, 'Bad Request');
    return;
  }

  let userId = db.sessions[token];
  if (!userId && pool) {
    await reloadFromStorage();
    userId = db.sessions[token];
  }

  const user = db.users.find((u) => u.id === userId);
  if (!user) {
    ws.close(4001, 'Unauthorized');
    return;
  }

  ws.userId = user.id;
  if (!activeSocketsByUser.has(user.id)) activeSocketsByUser.set(user.id, new Set());
  activeSocketsByUser.get(user.id).add(ws);

  user.lastSeenAt = new Date().toISOString();
  if (ws.readyState === 1) {
    ws.send(JSON.stringify({ type: 'auth-ok', onlineUserIds: getOnlineUserIds() }));
  }
  broadcastPresence();

  ws.on('message', async (raw) => {
    ws.isAlive = true;
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }

    if (data.type === 'ping') {
      if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    if (data.type === 'presence:sync') {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify({ type: 'presence:update', onlineUserIds: getOnlineUserIds() }));
      }
      return;
    }

    if (data.type === 'chat:send') {
      const chat = db.chats.find((c) => c.id === data.chatId && c.memberIds.includes(user.id));
      if (!chat) return;

      let msgType = data.msgType || 'text';
      let content = data.content || '';
      let mediaSrc = data.mediaSrc || '';
      let forwardedFromName = '';

      if (data.forwardFromMessageId) {
        const orig = db.messages.find((m) => m.id === data.forwardFromMessageId);
        if (orig) {
          const origSender = db.users.find((u) => u.id === orig.senderId);
          msgType = orig.msgType;
          content = orig.content;
          mediaSrc = orig.mediaSrc || '';
          forwardedFromName = origSender?.displayName || 'Пользователь';
        }
      }

      const msg = {
        id: genId('msg'),
        chatId: chat.id,
        senderId: user.id,
        msgType,
        content,
        mediaSrc,
        replyToId: data.replyToId || null,
        forwardedFromName,
        createdAt: new Date().toISOString(),
        isRead: chat.type === 'saved',
      };
      db.messages.push(msg);

      chat.unreadBy = chat.unreadBy || {};
      for (const mid of chat.memberIds) {
        if (mid !== user.id) {
          chat.unreadBy[mid] = (chat.unreadBy[mid] || 0) + 1;
        }
      }
      await saveDBNow();

      for (const mid of chat.memberIds) {
        sendToUser(mid, {
          type: 'message:new',
          chatId: chat.id,
          message: formatMessageForUser(msg, mid),
        });
      }
      return;
    }

    if (data.type === 'chat:edit') {
      const msg = db.messages.find((m) => m.id === data.messageId && m.senderId === user.id);
      if (!msg) return;
      const chat = db.chats.find((c) => c.id === msg.chatId);
      if (!chat) return;
      msg.content = String(data.content || '');
      msg.editedAt = new Date().toISOString();
      await saveDBNow();
      for (const mid of chat.memberIds) {
        sendToUser(mid, {
          type: 'message:edited',
          chatId: chat.id,
          message: formatMessageForUser(msg, mid),
        });
      }
      return;
    }

    if (data.type === 'chat:delete') {
      const msg = db.messages.find((m) => m.id === data.messageId);
      if (!msg) return;
      const chat = db.chats.find((c) => c.id === msg.chatId && c.memberIds.includes(user.id));
      if (!chat) return;

      if (data.forAll) {
        msg.deletedForAll = true;
        msg.content = 'Сообщение удалено';
        msg.mediaSrc = '';
        await saveDBNow();
        for (const mid of chat.memberIds) {
          sendToUser(mid, {
            type: 'message:deleted',
            chatId: chat.id,
            messageId: msg.id,
            forAll: true,
            message: formatMessageForUser(msg, mid),
          });
        }
      } else {
        msg.hiddenFor = msg.hiddenFor || [];
        if (!msg.hiddenFor.includes(user.id)) msg.hiddenFor.push(user.id);
        await saveDBNow();
        sendToUser(user.id, {
          type: 'message:deleted',
          chatId: chat.id,
          messageId: msg.id,
          forAll: false,
        });
      }
      return;
    }

    if (data.type === 'call:chat') {
      const chat = db.chats.find((c) => c.id === data.chatId && c.memberIds.includes(user.id));
      if (!chat) return;
      for (const mid of chat.memberIds) {
        if (mid !== user.id) {
          sendToUser(mid, {
            type: 'call:chat',
            roomId: data.roomId,
            chatId: chat.id,
            senderId: user.id,
            senderName: user.displayName,
            text: String(data.text || ''),
            createdAt: new Date().toISOString(),
          });
        }
      }
      return;
    }

    if (
      data.type === 'call:offer' ||
      data.type === 'call:answer' ||
      data.type === 'call:ice' ||
      data.type === 'call:hangup'
    ) {
      const targetId = data.targetUserId;
      if (!targetId || targetId === user.id) return;

      const delivered = sendToUser(targetId, {
        ...data,
        fromUserId: user.id,
        fromName: user.displayName,
        fromUsername: user.username,
      });

      if (!delivered && data.type === 'call:offer') {
        sendToUser(user.id, {
          type: 'call:unavailable',
          targetUserId: targetId,
          reason: 'Абонент не в сети',
        });
      }
    }
  });

  const handleDisconnect = () => {
    if (cleanupSocket(user.id, ws)) {
      user.lastSeenAt = new Date().toISOString();
      saveDB();
      broadcastPresence();
    }
  };

  ws.on('close', handleDisconnect);
  ws.on('error', handleDisconnect);
});

initDB().then(() => {
  server.listen(PORT, () => {
    console.log(`DOTstax сервер запущен на порту ${PORT}`);
  });
});
