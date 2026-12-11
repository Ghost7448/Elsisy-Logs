const path = require('path');
const fs = require('fs');
require('dotenv').config({ path: path.join(__dirname, '.env') });

const {
  Client,
  GatewayIntentBits,
  Partials,
  Events,
  EmbedBuilder,
  AuditLogEvent,
  AutoModerationActionType,
  PermissionsBitField
} = require('discord.js');
const { DatabaseSync } = require('node:sqlite');

// ============================================
// Elsisy LOGS V3 ULTIMATE - DEEP SERVER LOGGER
// ============================================

const CONFIG = {
  token: process.env.TOKEN?.trim(),
  sourceGuildId: process.env.SOURCE_GUILD_ID?.trim(),
  logGuildId: process.env.LOG_GUILD_ID,
  footerIcon: 'https://cdn.discordapp.com/attachments/1469082883498184899/1581067920535191713/discord_server_icon_warrior_v2.gif?ex=6b1dc3bf&is=6b1c723f&hm=4723c08fee0bfb0f7349c6e5fd669043dca38a40bbd0f45ea3957f1f7afb706c&',
  logBotMessages: process.env.LOG_BOT_MESSAGES === 'true',

  channels: {
    logs: process.env.LOGS_CHANNEL_ID,
    roles: process.env.ROLES_CHANNEL_ID,
    voice: process.env.VOICE_CHANNEL_ID,
    bans: process.env.BANS_CHANNEL_ID,
    kicks: process.env.KICKS_CHANNEL_ID,
    botState: process.env.BOT_STATE_CHANNEL_ID,
    timeouts: process.env.TIMEOUTS_CHANNEL_ID
  }
};

const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildMembers,
    GatewayIntentBits.GuildModeration,
    GatewayIntentBits.AutoModerationConfiguration,
    GatewayIntentBits.AutoModerationExecution,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
    GatewayIntentBits.GuildMessageReactions,
    GatewayIntentBits.GuildVoiceStates,
    GatewayIntentBits.GuildInvites,
    GatewayIntentBits.GuildEmojisAndStickers
  ],
  partials: [
    Partials.User,
    Partials.Channel,
    Partials.GuildMember,
    Partials.Message,
    Partials.Reaction
  ]
});

const messageCache = new Map();
const MESSAGE_CACHE_LIMIT = 1000;
function rememberMessage(message) {
  if (!message?.id) return;
  messageCache.set(message.id, message);
  while (messageCache.size > MESSAGE_CACHE_LIMIT) {
    messageCache.delete(messageCache.keys().next().value);
  }
}
const inviteCache = new Map();
const inviteScanQueues = new Map();
const auditEntryCache = new Map();
// Cache fresh voice-related audit entries so VoiceStateUpdate can resolve the real executor.
const voiceAuditCache = new Map();
const voiceAuditQueue = new Map();
const consumedAuditEntries = new Map();
// Correlate AutoMod timeout executions with the matching member update to avoid duplicate logs.
const autoModTimeoutCache = new Map();
// Per voice audit entry: how much of its extra.count we already attributed, and to whom.
const voiceAuditClaims = new Map();
// Pending voice leaves are held briefly so late Discord Audit Log events can identify admin disconnects.
const pendingVoiceDisconnects = new Map();
// Discord reuses one audit entry for repeated MemberMove / MemberDisconnect actions
// by the same moderator: the entry keeps its original id and timestamp and only
// extra.count grows. A reused entry stays usable while its count keeps growing, up
// to this age.
const AUDIT_REUSE_MAX_AGE = 15 * 60 * 1000;
// A repeated voice-state update for a disconnect we just attributed is not a new action.
const DUPLICATE_CLAIM_WINDOW = 5000;
// Claims live in memory, so a restart forgets them. An entry this process has never
// seen is only trusted while it is this fresh, which keeps an entry from before the
// restart from being claimed again for a member leaving on their own.
const FRESH_ENTRY_CLAIM_MAX_AGE = 20000;

// ============================================
// BULK VOICE DISCONNECT CACHE
// ============================================

const voiceDisconnectBatchCache = new Map();

function voiceDisconnectBatchKey(guildId, channelId) {
  return `${guildId}:${channelId}`;
}

function setVoiceDisconnectBatch(guild, channelId, audit) {
  if (!guild || !channelId || !audit?.executorId) return;

  const key = voiceDisconnectBatchKey(
    guild.id,
    channelId
  );

  voiceDisconnectBatchCache.set(key, {
    audit,
    executorId: audit.executorId,
    createdAt: Date.now()
  });

  setTimeout(() => {
    const current =
      voiceDisconnectBatchCache.get(key);

    if (
      current?.audit?.id === audit.id
    ) {
      voiceDisconnectBatchCache.delete(key);
    }
  }, 5000);
}

function getVoiceDisconnectBatch(
  guild,
  channelId
) {
  if (!guild || !channelId) return null;

  const key = voiceDisconnectBatchKey(
    guild.id,
    channelId
  );

  const cached =
    voiceDisconnectBatchCache.get(key);

  if (!cached) return null;

  if (
    Date.now() - cached.createdAt >
    5000
  ) {
    voiceDisconnectBatchCache.delete(key);
    return null;
  }

  return cached.audit;
}

// Persistent message database: deleted messages can still be recovered after cache expiry/restart.
// Uses Node's built-in SQLite support (Node 22.5+ / Node 24+) so no native sqlite3 package is required.
const databasePath = path.resolve(process.env.DB_PATH || path.join(__dirname, 'messages.db'));
fs.mkdirSync(path.dirname(databasePath), { recursive: true });
const messageDb = new DatabaseSync(databasePath);

messageDb.exec(`
  CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    guild_id TEXT NOT NULL,
    channel_id TEXT,
    channel_name TEXT,
    author_id TEXT,
    author_tag TEXT,
    author_bot INTEGER DEFAULT 0,
    avatar TEXT,
    content TEXT,
    attachments TEXT,
    embeds TEXT,
    stickers TEXT,
    components TEXT,
    message_type INTEGER,
    reference TEXT,
    created_timestamp INTEGER,
    updated_timestamp INTEGER
  )
`);

// Upgrade existing databases created by older Elsisy versions.
for (const [column, definition] of [
  ['author_bot', 'INTEGER DEFAULT 0'],
  ['stickers', "TEXT DEFAULT '[]'"],
  ['components', "TEXT DEFAULT '[]'"],
  ['message_type', 'INTEGER DEFAULT 0'],
  ['reference', "TEXT DEFAULT '{}'" ]
]) {
  try {
    messageDb.exec(`ALTER TABLE messages ADD COLUMN ${column} ${definition}`);
  } catch {}
}

function dbRun(sql, params = []) {
  const stmt = messageDb.prepare(sql);
  return stmt.run(...params);
}

function dbGet(sql, params = []) {
  const stmt = messageDb.prepare(sql);
  return stmt.get(...params);
}

function serializeEmbedData(embed) {
  if (!embed) return {};
  return {
    title: embed.title || null,
    description: embed.description || null,
    url: embed.url || null,
    type: embed.type || null,
    color: embed.color ?? null,
    timestamp: embed.timestamp || null,
    fields: (embed.fields || []).map(field => ({
      name: field.name,
      value: field.value,
      inline: field.inline
    })),
    author: embed.author
      ? {
          name: embed.author.name,
          url: embed.author.url,
          iconURL: embed.author.iconURL || embed.author.icon_url || null
        }
      : null,
    footer: embed.footer
      ? {
          text: embed.footer.text,
          iconURL: embed.footer.iconURL || embed.footer.icon_url || null
        }
      : null,
    image: embed.image?.url || (typeof embed.image === 'string' ? embed.image : null),
    thumbnail: embed.thumbnail?.url || (typeof embed.thumbnail === 'string' ? embed.thumbnail : null),
    video: embed.video?.url || (typeof embed.video === 'string' ? embed.video : null),
    provider: embed.provider
      ? { name: embed.provider.name, url: embed.provider.url }
      : null
  };
}

function formatEmbedsForLog(embeds = []) {
  if (!Array.isArray(embeds) || !embeds.length) return '';
  return embeds.slice(0, 10).map((embed, index) => {
    const parts = [];
    if (embed.author?.name) parts.push(`الناشر: ${embed.author.name}`);
    if (embed.title) parts.push(`العنوان: ${embed.title}`);
    if (embed.description) parts.push(embed.description);
    if (embed.fields?.length) {
      parts.push(embed.fields.slice(0, 10).map(field =>
        `• ${field.name || 'حقل'}: ${field.value || 'بدون قيمة'}`
      ).join('\n'));
    }
    if (embed.url) parts.push(`الرابط: ${embed.url}`);
    if (embed.image) parts.push(`الصورة: ${embed.image}`);
    if (embed.thumbnail) parts.push(`الصورة المصغرة: ${embed.thumbnail}`);
    if (embed.video) parts.push(`الفيديو: ${embed.video}`);
    if (embed.footer?.text) parts.push(`التذييل: ${embed.footer.text}`);
    if (embed.provider?.name) parts.push(`المصدر: ${embed.provider.name}`);
    if (embed.timestamp) parts.push(`التاريخ: ${embed.timestamp}`);
    return `[Embed ${index + 1}]\n${parts.join('\n') || 'Embed بدون نص؛ تم حفظ بياناته المرئية المتاحة.'}`;
  }).join('\n\n');
}

function formatMessageForLog(content, embeds = []) {
  return [content, formatEmbedsForLog(embeds)]
    .filter(value => typeof value === 'string' && value.trim())
    .join('\n\n');
}

async function saveMessageToDb(message) {
  if (!message?.guild || !message.id) return;

  const stickers = [...(message.stickers?.values?.() || [])].map(st => ({
    id: st.id,
    name: st.name,
    format: st.format,
    url: st.url
  }));

  const attachments = [...(message.attachments?.values?.() || [])].map(a => ({
    id: a.id,
    name: a.name,
    url: a.url,
    proxyURL: a.proxyURL,
    contentType: a.contentType,
    size: a.size,
    width: a.width,
    height: a.height,
    spoiler: a.spoiler
  }));

  const embeds = [...(message.embeds || [])].map(serializeEmbedData);

  const components = [...(message.components || [])].map(row => ({
    type: row.type,
    components: [...(row.components || [])].map(c => ({
      type: c.type, customId: c.customId, label: c.label, style: c.style,
      url: c.url, disabled: c.disabled,
      emoji: c.emoji ? { id: c.emoji.id, name: c.emoji.name, animated: c.emoji.animated } : null
    }))
  }));

  const reference = message.reference ? {
    messageId: message.reference.messageId,
    channelId: message.reference.channelId,
    guildId: message.reference.guildId
  } : null;

  dbRun(`
    INSERT INTO messages (
      id,
      guild_id,
      channel_id,
      channel_name,
      author_id,
      author_tag,
      author_bot,
      avatar,
      content,
      attachments,
      embeds,
      stickers,
      components,
      message_type,
      reference,
      created_timestamp,
      updated_timestamp
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
      channel_id=excluded.channel_id,
      channel_name=excluded.channel_name,
      author_id=excluded.author_id,
      author_tag=excluded.author_tag,
      author_bot=excluded.author_bot,
      avatar=excluded.avatar,
      content=excluded.content,
      attachments=excluded.attachments,
      embeds=excluded.embeds,
      stickers=excluded.stickers,
      components=excluded.components,
      message_type=excluded.message_type,
      reference=excluded.reference,
      updated_timestamp=excluded.updated_timestamp
  `, [
    message.id,
    message.guild.id,
    message.channel?.id || null,
    message.channel?.name || null,
    message.author?.id || null,
    message.author?.tag || null,
    message.author?.bot ? 1 : 0,
    message.author?.displayAvatarURL?.() || null,
    message.content || '',
    JSON.stringify(attachments),
    JSON.stringify(embeds),
    JSON.stringify(stickers),
    JSON.stringify(components),
    message.type ?? 0,
    JSON.stringify(reference),
    message.createdTimestamp || Date.now(),
    Date.now()
  ]);
}

const saveMessage = saveMessageToDb;

async function getMessageFromDb(messageId) {
  if (!messageId) return null;

  const row = dbGet(
    'SELECT * FROM messages WHERE id = ?',
    [messageId]
  );

  if (!row) return null;

  return {
    id: row.id,
    content: row.content || '',
    authorId: row.author_id,
    authorTag: row.author_tag,
    authorBot: Boolean(row.author_bot),
    avatar: row.avatar,
    channelId: row.channel_id,
    channelName: row.channel_name,
    attachments: JSON.parse(row.attachments || '[]'),
    embeds: JSON.parse(row.embeds || '[]'),
    stickers: JSON.parse(row.stickers || '[]'),
    components: JSON.parse(row.components || '[]'),
    messageType: row.message_type ?? 0,
    reference: JSON.parse(row.reference || '{}'),
    createdTimestamp: row.created_timestamp
  };
}

// Keep deleted-message records permanently so their content remains available after deletion/restart.
async function deleteMessageFromDb(messageId) {
  // Intentionally not deleting rows. Kept for compatibility with the existing code path.
  return;
}

const COLORS = {
  info: 0x5865F2,
  success: 0x57F287,
  warning: 0xFEE75C,
  danger: 0xED4245,
  purple: 0x9B59B6,
  voice: 0x3498DB,
  role: 0xE91E63
};

function isSource(guild) {
  return guild && guild.id === CONFIG.sourceGuildId;
}

function timestamp(value = new Date()) {
  return new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Africa/Cairo',
    day: '2-digit',
    month: '2-digit',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true
  }).format(value instanceof Date ? value : new Date(value));
}

function trim(text, max = 1000) {
  if (text === null || text === undefined || text === '') {
    return 'لا يوجد';
  }

  text = String(text);

  return text.length > max
    ? `${text.slice(0, max - 3)}...`
    : text;
}

function code(text, max = 900) {
  return `\`\`\`\n${trim(text, max)}\n\`\`\``;
}

// Timeout lengths read best in one unit: 59min, 2h, 13day, 2weeks, 1month.
// The length is measured from the moment the update arrived and rounded, not
// floored: a few seconds of latency would otherwise report a 1 minute timeout as
// 57s and a 1 day timeout as 23h.
const DURATION_TOLERANCE = 10000;

function formatDuration(ms) {
  const total = Math.max(0, Number(ms) || 0);
  const scaled = total + DURATION_TOLERANCE;

  if (scaled < 60000) return `${Math.max(1, Math.round(total / 1000))}s`;

  const minutes = Math.round(scaled / 60000);
  if (minutes < 60) return `${minutes}min`;

  const hours = Math.round(scaled / 3600000);
  if (hours < 24) return `${hours}h`;

  const days = Math.round(scaled / 86400000);
  if (days < 28) {
    // Weeks only when the length is whole weeks, otherwise keep the days.
    if (days >= 7 && days % 7 === 0) {
      const weeks = days / 7;
      return weeks === 1 ? '1week' : `${weeks}weeks`;
    }
    return `${days}day`;
  }

  const months = Math.max(1, Math.round(days / 30));
  return months === 1 ? '1month' : `${months}months`;
}

function userInfo(user) {
  if (!user) return 'لم يتم تحديد المستخدم';

  return `${user.tag || user.username}\n<@${user.id}> • \`${user.id}\``;
}

async function executorInfo(entry, fallbackUser = null) {
  const executorId =
    entry?.executorId ||
    entry?.executor?.id ||
    null;

  if (executorId) {
    const executor =
      entry?.executor ||
      await client.users.fetch(executorId).catch(() => null);

    if (executor) {
      return userInfo(executor);
    }

    return `<@${executorId}>`;
  }

  if (fallbackUser?.id) {
    return userInfo(fallbackUser);
  }

  return fallbackUser?.id ? userInfo(fallbackUser) : 'غير محدد';
}

function memberInfo(member) {
  if (!member) return 'لم يتم تحديد العضو';

  return `${member.user.tag}\n<@${member.id}> • \`${member.id}\``;
}

// اسم الرول كنص عادي فقط - بدون @Role mention
function roleInfo(role, fallbackId) {
  if (!role) {
    return `Unknown Role\n\`${fallbackId || 'Unknown'}\``;
  }

  return `**${role.name}**\n\`${role.id}\``;
}

function targetUserInfo(memberOrUser) {
  const user = memberOrUser?.user || memberOrUser;

  if (!user) return 'لم يتم تحديد العضو';

  return `<@${user.id}>\n\`${user.id}\``;
}

function wait(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function getChannel(type) {
  const guild = client.guilds.cache.get(CONFIG.logGuildId);
  if (!guild) return null;

  const channelNames = {
    logs: '〘 Logs 〙', roles: '〘 Roles 〙',
    voice: '〘 Voice・State 〙', bans: '〘 Bans 〙',
    kicks: '〘 Kicks 〙', botState: '〘 Bot・State 〙',
    timeouts: '〘 Timeouts 〙'
  };
  const configuredId = CONFIG.channels[type];
  if (configuredId) {
    const byId = guild.channels.cache.get(configuredId) ||
      await guild.channels.fetch(configuredId).catch(() => null);
    if (byId?.isTextBased()) return byId;
  }
  const expectedName = channelNames[type];
  if (expectedName) {
    const byName = guild.channels.cache.find(channel =>
      channel.name === expectedName && channel.isTextBased()
    );
    if (byName) return byName;
  }
  if (type === 'roles') return getChannel('logs');
  return null;
}

async function sendLog(type, options = {}) {
  const channel = await getChannel(type);

  if (!channel) {
    console.log(
      `[Elsisy LOGS] Missing ${type.toUpperCase()} channel ID in .env`
    );
    return false;
  }

  const embed = new EmbedBuilder()
    .setColor(options.color ?? COLORS.info)
    .setTitle(options.title ?? 'Elsisy LOG')
    .setDescription(
      trim(
        options.description ?? 'حدث جديد في السيرفر',
        4096
      )
    )
    .setTimestamp(options.timestamp ? new Date(options.timestamp) : new Date())
    .setFooter({
      text: `𝐄𝐥𝐬𝐢𝐬𝐲 𝐋𝐨𝐠𝐬 | ${timestamp(options.timestamp ? new Date(options.timestamp) : new Date())}`,
      iconURL: CONFIG.footerIcon
    });

  if (options.author) {
    embed.setAuthor({
      name: trim(options.author.name, 256),
      iconURL: options.author.iconURL || undefined
    });
  }

  if (options.thumbnail) {
    embed.setThumbnail(options.thumbnail);
  }

  if (options.image) {
    embed.setImage(options.image);
  }

  if (options.fields?.length) {
    embed.addFields(
      options.fields.slice(0, 25).map(field => ({
        name: trim(field.name, 256),
        value: trim(field.value, 1024),
        inline: Boolean(field.inline)
      }))
    );
  }

  try {
    await channel.send({
      embeds: [embed]
    });
    return true;
  } catch (error) {
    console.error(
      '[Elsisy LOGS SEND ERROR]',
      error.message
    );
    return false;
  }
}

async function findAudit(
  guild,
  type,
  targetId,
  maxAge = 15000,
  changeKey = null,
  options = {}
) {
  if (!guild) return null;

  const types = Array.isArray(type) ? type : [type];
  const minAge = options.minAge ?? -3000;
  const consume = options.consume !== false;

  for (let attempt = 0; attempt < 6; attempt++) {
    if (attempt) await wait(450);

    for (const auditType of types) {
      try {
        const logs = await guild.fetchAuditLogs({
          type: auditType,
          limit: 50
        });

        const entries = [...logs.entries.values()]
          .filter(entry => {
            if (!entry) return false;

            const age = Date.now() - entry.createdTimestamp;
            if (age < minAge || age > maxAge) return false;

            if (targetId && entry.targetId !== targetId) return false;

            if (
              changeKey &&
              !entry.changes?.some(change =>
                (Array.isArray(changeKey) ? changeKey : [changeKey]).includes(change.key)
              )
            ) {
              return false;
            }

            const consumedUntil = consumedAuditEntries.get(
              `${guild.id}:${entry.id}`
            );

            if (consumedUntil && consumedUntil > Date.now()) {
              return false;
            }

            return true;
          })
          .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

        if (!entries.length) continue;

        const entry = entries[0];

        if (consume) {
          consumedAuditEntries.set(
            `${guild.id}:${entry.id}`,
            Date.now() + 8000
          );
        }

        auditEntryCache.set(`${guild.id}:${entry.id}`, entry);
        setTimeout(() => {
          auditEntryCache.delete(`${guild.id}:${entry.id}`);
          consumedAuditEntries.delete(`${guild.id}:${entry.id}`);
        }, 15000);

        return entry;
      } catch (error) {
        // Do not break logging because one audit request failed.
      }
    }
  }

  return null;
}
// Strict timeout audit resolver: require the exact member and exact timeout value.
// This prevents unrelated MemberUpdate entries from being attributed to a timeout.
function timeoutAuditValueMatches(value, expectedTimestamp) {
  if (expectedTimestamp == null) return value == null;
  if (value == null) return false;
  let actual;
  if (value instanceof Date) actual = value.getTime();
  else if (typeof value === 'number') actual = value;
  else if (typeof value === 'string') {
    const numeric = Number(value);
    actual = Number.isFinite(numeric) && value.trim() !== '' ? numeric : Date.parse(value);
  } else if (typeof value?.timestamp === 'number') actual = value.timestamp;
  if (!Number.isFinite(actual)) return false;
  if (actual > 0 && actual < 100000000000) actual *= 1000;
  return Math.abs(actual - expectedTimestamp) <= 2000;
}

async function findTimeoutAudit(guild, memberId, expectedTimeout, maxAge = 30000) {
  if (!guild || !memberId) return null;
  for (let attempt = 0; attempt < 12; attempt++) {
    if (attempt) await wait(500);
    try {
      const logs = await guild.fetchAuditLogs({ type: AuditLogEvent.MemberUpdate, limit: 50 });
      const candidates = [...logs.entries.values()].filter(entry => {
        if (!entry || entry.targetId !== memberId || !entry.executorId) return false;
        if (!isFreshAudit(entry, maxAge)) return false;
        const consumedUntil = consumedAuditEntries.get(guild.id + ':' + entry.id);
        if (consumedUntil && consumedUntil > Date.now()) return false;
        return (entry.changes || []).some(change =>
          change.key === 'communication_disabled_until' && timeoutAuditValueMatches(change.new, expectedTimeout)
        );
      }).sort((a, b) => b.createdTimestamp - a.createdTimestamp);
      if (!candidates.length) continue;
      const entry = candidates[0];
      markAuditConsumed(guild, entry, 10000);
      return entry;
    } catch {}
  }
  return null;
}
// Strict resolver for member role changes.
// IMPORTANT: This intentionally returns null when Discord did not provide
// a matching audit entry. We never guess an executor for a role change.
function auditChangeRoleIds(change) {
  const value = change?.new ?? change?.old ?? change?.value;
  if (value == null) return [];

  const list = Array.isArray(value) ? value : [value];
  const ids = [];

  for (const item of list) {
    if (!item) continue;

    if (typeof item === 'string' || typeof item === 'number') {
      ids.push(String(item));
      continue;
    }

    if (item.id) {
      ids.push(String(item.id));
      continue;
    }

    if (item.roleId) {
      ids.push(String(item.roleId));
      continue;
    }

    if (item.id?.id) {
      ids.push(String(item.id.id));
    }
  }

  return ids;
}

async function findStrictMemberRoleAudit(
  guild,
  memberId,
  roleIds,
  actionKey,
  maxAge = 30000
) {
  if (!guild || !memberId || !roleIds?.size) return null;

  const wantedRoleIds = new Set(
    [...roleIds].map(id => String(id))
  );

  // Audit logs can arrive shortly after guildMemberUpdate.
  // Retry for a few seconds, but only accept an exact target + exact role match.
  for (let attempt = 0; attempt < 10; attempt++) {
    if (attempt) await wait(500);

    try {
      const logs = await guild.fetchAuditLogs({
        type: AuditLogEvent.MemberRoleUpdate,
        limit: 50
      });

      const now = Date.now();
      const candidates = [...logs.entries.values()]
        .filter(entry => {
          if (!entry) return false;
          if (entry.targetId !== memberId) return false;

          const age = now - entry.createdTimestamp;
          if (age < -3000 || age > maxAge) return false;

          if (consumedAuditEntries.has(`${guild.id}:${entry.id}`)) {
            return false;
          }

          const relevantChanges = (entry.changes || [])
            .filter(change => !actionKey || change.key === actionKey);

          if (!relevantChanges.length) return false;

          return relevantChanges.some(change => {
            const ids = auditChangeRoleIds(change);
            return ids.some(id => wantedRoleIds.has(id));
          });
        })
        .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

      if (!candidates.length) continue;

      const entry = candidates[0];
      consumedAuditEntries.set(
        `${guild.id}:${entry.id}`,
        Date.now() + 10000
      );
      auditEntryCache.set(`${guild.id}:${entry.id}`, entry);

      setTimeout(() => {
        auditEntryCache.delete(`${guild.id}:${entry.id}`);
        consumedAuditEntries.delete(`${guild.id}:${entry.id}`);
      }, 15000);

      return entry;
    } catch {
      // If Discord temporarily refuses/doesn't return audit logs, retry.
    }
  }

  // Deliberately no fallback here.
  return null;
}

// ============================================
// BOT STATE / PROCESS STATUS
// ============================================

let botReady = false;
let shuttingDown = false;

async function sendBotState(
  title,
  description,
  color = COLORS.info,
  extraFields = []
) {
  try {
    await sendLog('botState', {
      title,
      description,
      color,
      fields: [
        {
          name: '🤖 البوت',
          value: client.user
            ? `${client.user.tag}\n\`${client.user.id}\``
            : 'Elsisy LOGS'
        },
        {
          name: '🕒 الوقت',
          value: `<t:${Math.floor(Date.now() / 1000)}:F>`
        },
        ...extraFields
      ]
    });
  } catch (error) {
    console.error(
      '[BOT STATE]',
      error.message
    );
  }
}

async function gracefulExit(signal, exitCode = 0) {
  if (shuttingDown) return;

  shuttingDown = true;

  if (botReady) {
    await sendBotState(
      signal === 'CRASH'
        ? '💥 BOT CRASHED'
        : '🛑 BOT STOPPED',
      signal === 'CRASH'
        ? '**البوت حصل له Crash وسيتم إغلاق العملية**'
        : `**تم إيقاف البوت بشكل منظم (${signal})**`,
      signal === 'CRASH'
        ? COLORS.danger
        : COLORS.warning
    );
  }

  try {
    client.destroy();
  } catch {}

  process.exit(exitCode);
}

// Voice MOVE / DISCONNECT resolver.
// Discord may group several member actions into one audit-log entry with extra.count.
function voiceAuditCacheKey(guildId, action, memberId) {
  return `${guildId}:${action}:${memberId}`;
}

function isFreshAudit(entry, maxAge = 30000) {
  if (!entry) return false;
  const age = Date.now() - entry.createdTimestamp;
  return age >= -3000 && age <= maxAge;
}

function markAuditConsumed(guild, entry, ttl = 10000) {
  if (!guild || !entry) return;
  consumedAuditEntries.set(`${guild.id}:${entry.id}`, Date.now() + ttl);
  auditEntryCache.set(`${guild.id}:${entry.id}`, entry);
  setTimeout(() => {
    auditEntryCache.delete(`${guild.id}:${entry.id}`);
    consumedAuditEntries.delete(`${guild.id}:${entry.id}`);
  }, Math.max(ttl, 15000));
}

function voiceAuditActionKey(guildId, action) {
  return `${guildId}:${action}`;
}

function getAuditChannelId(entry) {
  const extra = entry?.extra || {};
  const channel = extra.channel;
  return (
    extra.channelId ||
    extra.channel_id ||
    (typeof channel === 'string' ? channel : channel?.id) ||
    extra.channel?.channelId ||
    null
  );
}

function getAuditCount(entry) {
  const raw = entry?.extra?.count;
  if (raw === undefined || raw === null) return 1;
  const count = Number(raw);
  return Number.isInteger(count) && count > 0 ? count : 1;
}

function queueVoiceAuditEntry(guild, entry) {
  if (!guild || !(entry?.executorId || entry?.executor?.id)) return;
  if (![AuditLogEvent.MemberMove, AuditLogEvent.MemberDisconnect].includes(entry.action)) return;
  const key = voiceAuditActionKey(guild.id, entry.action);
  const list = (voiceAuditQueue.get(key) || []).filter(item => item.id !== entry.id && isFreshAudit(item, 30000));
  list.unshift(entry);
  voiceAuditQueue.set(key, list.slice(0, 50));
  setTimeout(() => {
    const current = (voiceAuditQueue.get(key) || []).filter(item => item.id !== entry.id && isFreshAudit(item, 30000));
    if (current.length) voiceAuditQueue.set(key, current);
    else voiceAuditQueue.delete(key);
  }, 31000);
}

function getQueuedVoiceAudits(guild, action) {
  const key = voiceAuditActionKey(guild.id, action);
  const list = (voiceAuditQueue.get(key) || []).filter(item => isFreshAudit(item, 30000));
  if (list.length) voiceAuditQueue.set(key, list);
  else voiceAuditQueue.delete(key);
  return list;
}

// Discord only grows extra.count when a moderator performs another action on that
// same entry, so a disconnect really happened only when the entry's count is higher
// than what we already attributed for it. An unchanged entry (a member leaving on
// their own shortly after an earlier disconnect) is never claimed again.
function claimVoiceAuditEntry(guild, entry, memberId) {
  if (!guild || !entry || !memberId) return false;

  const key = `${guild.id}:${entry.id}`;
  const count = getAuditCount(entry);
  const id = String(memberId);
  let claim = voiceAuditClaims.get(key);

  if (!claim) {
    // First time this process sees this entry: a restart wiped the claim, so the
    // count tells us nothing about what was already handled. Only a genuinely
    // fresh entry can be attributed.
    if (Date.now() - entry.createdTimestamp > FRESH_ENTRY_CLAIM_MAX_AGE) return false;
    claim = { consumed: 0, members: new Map() };
    voiceAuditClaims.set(key, claim);
  }

  const lastClaim = claim.members.get(id);

  // Discord can repeat the same voice-state update; that is not a new action.
  if (lastClaim && Date.now() - lastClaim < DUPLICATE_CLAIM_WINDOW) {
    claim.members.set(id, Date.now());
    return true;
  }

  if (count <= claim.consumed) return false;

  claim.consumed = count;
  claim.members.set(id, Date.now());
  setTimeout(() => {
    if (voiceAuditClaims.get(key) === claim) voiceAuditClaims.delete(key);
  }, AUDIT_REUSE_MAX_AGE);

  return true;
}

async function findVoiceAudit(guild, type, memberId, channelId, maxAge = 30000, memberUser = null) {
  if (!guild || !memberId) return null;

  const types = Array.isArray(type) ? type : [type];
  const wantedMemberId = String(memberId);
  const wantedChannelId = String(channelId);

  // A reused MemberMove / MemberDisconnect entry keeps its original createdTimestamp,
  // so age alone must not reject it. The remaining extra.count budget further down
  // decides whether it still explains an action.
  const reusableAudit = entry => {
    if (!entry) return false;
    if (
      entry.action !== AuditLogEvent.MemberDisconnect &&
      entry.action !== AuditLogEvent.MemberMove
    ) return false;
    return Date.now() - entry.createdTimestamp <= AUDIT_REUSE_MAX_AGE;
  };

  const matches = entry => {
    const executorId = entry?.executorId || entry?.executor?.id;
    if (!executorId) return false;
    if (!isFreshAudit(entry, maxAge) && !reusableAudit(entry)) return false;

    // A member cannot be treated as the administrator who moved/disconnected themself.
    if (String(executorId) === wantedMemberId) return false;

    const rawTargetId = entry.targetId || entry.target?.id || null;
    const targetId = rawTargetId ? String(rawTargetId) : null;
    const target = entry.target;
    const targetNames = [
      typeof target === 'string' ? target : null,
      target?.username,
      target?.user?.username,
      target?.tag,
      target?.user?.tag,
      target?.globalName,
      target?.user?.globalName,
      target?.displayName,
      target?.user?.displayName,
      target?.name
    ].filter(Boolean).map(value => String(value).trim().toLowerCase());
    const memberNames = [
      memberUser?.username,
      memberUser?.tag,
      memberUser?.globalName,
      memberUser?.displayName,
      memberUser?.user?.username,
      memberUser?.user?.tag,
      memberUser?.user?.globalName,
      memberUser?.user?.displayName
    ].filter(Boolean).map(value => String(value).trim().toLowerCase());
    const rawTargetName = targetId && !/^\d{17,20}$/.test(targetId)
      ? targetId.trim().toLowerCase()
      : null;
    const usernameMatch = memberNames.some(name =>
      targetNames.includes(name) || (rawTargetName && rawTargetName === name)
    );
    const hasSnowflakeTarget = Boolean(targetId && /^\d{17,20}$/.test(targetId));

    const auditChannelId = getAuditChannelId(entry);

    // Discord sends target_id: null for MemberMove / MemberDisconnect, so the
    // affected member is not in the payload at all. Their identity comes from
    // the extra.count budget below instead of a target match.
    const hasTargetIdentity =
      entry.action !== AuditLogEvent.MemberDisconnect &&
      entry.action !== AuditLogEvent.MemberMove;

    // Prefer Discord's immutable user ID whenever it is available. Some
    // audit-log payloads expose the affected account by username instead.
    if (hasTargetIdentity) {
      if (hasSnowflakeTarget) {
        if (targetId !== wantedMemberId) return false;
      } else if (!usernameMatch) {
        return false;
      }
    }

    // For MemberMove, Discord supplies the destination channel and it must match.
    // MemberDisconnect audit payloads can expose extra.channel as a display name
    // rather than a snowflake ID, so channel comparison is not reliable there.
    // The exact target identity + action type are the authoritative checks.
    if (
      entry.action !== AuditLogEvent.MemberDisconnect &&
      auditChannelId &&
      channelId &&
      String(auditChannelId) !== wantedChannelId
    ) return false;

    // Whether this entry still explains an action is decided in claimVoiceAuditEntry,
    // by comparing its extra.count with what we already attributed for this entry.
    return true;
  };

  // First use the exact per-member cache when Discord supplies target_id.
  for (const action of types) {
    const cached = voiceAuditCache.get(voiceAuditCacheKey(guild.id, action, memberId));
    if (matches(cached) && claimVoiceAuditEntry(guild, cached, memberId)) return cached;
  }

  // Then try grouped entries received through GuildAuditLogEntryCreate.
  for (const action of types) {
    const candidates = getQueuedVoiceAudits(guild, action)
      .filter(matches)
      .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

    for (const entry of candidates) {
      if (claimVoiceAuditEntry(guild, entry, memberId)) return entry;
    }
  }

  // Finally fetch fresh Audit Logs; retry briefly because Discord can publish
  // the voice state event before its corresponding audit entry.
  // Audit-log propagation can lag behind the voice-state event.
  for (let attempt = 0; attempt < 12; attempt++) {
    if (attempt) await wait(250);

    for (const action of types) {
      try {
        const logs = await guild.fetchAuditLogs({ type: action, limit: 50 });
        const candidates = [...logs.entries.values()]
          .filter(matches)
          .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

        for (const entry of candidates) {
          if (!claimVoiceAuditEntry(guild, entry, memberId)) continue;
          queueVoiceAuditEntry(guild, entry);
    if (entry.action === AuditLogEvent.MemberDisconnect) {
      console.log('[VOICE AUDIT] MemberDisconnect received', {
        targetId: entry.targetId || null,
        targetName: entry.target?.username || entry.target?.tag || entry.target?.globalName || null,
        executorId: entry.executorId || entry.executor?.id || null,
        count: entry.extra?.count ?? null,
        auditId: entry.id,
        createdTimestamp: entry.createdTimestamp
      });
      resolvePendingVoiceDisconnects(guild, entry).catch(error =>
        console.error('[VOICE AUDIT] Pending match failed:', error)
      );
    }
          return entry;
        }
      } catch {
        // Keep voice logging alive if Discord temporarily rejects an audit request.
      }
    }
  }

  return null;
}


async function completePendingVoiceDisconnect(pending, audit = null) {
  if (!pending || pending.settled) return;
  pending.settled = true;
  if (pending.timer) clearTimeout(pending.timer);
  pendingVoiceDisconnects.delete(pending.key);

  const executorId = audit?.executorId || audit?.executor?.id || null;
  if (executorId && String(executorId) !== String(pending.user.id)) {
    const executor = audit.executor || await client.users.fetch(executorId).catch(() => null);
    await sendLog('voice', {
      title: '🛑 VOICE DISCONNECT',
      description: '**الإدارة فصلت العضو من الروم الصوتي**',
      color: COLORS.danger,
      thumbnail: pending.user.displayAvatarURL(),
      timestamp: pending.createdAt,
      fields: [
        { name: '👤 العضو', value: userInfo(pending.user) },
        { name: '📍 الروم اللي اتفصل منه', value: pending.channelText },
        { name: '🛡️ المسؤول عن الفصل', value: executor ? userInfo(executor) : '<@' + executorId + '>' }
      ]
    });
    console.log('[VOICE] Confirmed admin disconnect', {
      memberId: pending.user.id,
      executorId,
      auditId: audit.id,
      delayMs: Date.now() - pending.createdAt
    });
    return;
  }

  await sendLog('voice', {
    title: '👋 VOICE LEAVE',
    description: '**العضو خرج من الروم بنفسه أو انقطع اتصاله**',
    color: COLORS.warning,
    thumbnail: pending.user.displayAvatarURL(),
    timestamp: pending.createdAt,
    fields: [
      { name: '👤 العضو', value: userInfo(pending.user) },
      { name: '📍 الروم اللي خرج منه', value: pending.channelText }
    ]
  });
  console.log('[VOICE] Logged leave without matching disconnect audit', {
    memberId: pending.user.id,
    waitedMs: Date.now() - pending.createdAt
  });
}

async function resolvePendingVoiceDisconnects(guild, entry) {
  if (!guild || entry?.action !== AuditLogEvent.MemberDisconnect) return;
  const executorId = entry.executorId || entry.executor?.id;
  if (!executorId || !isFreshAudit(entry, 30000)) return;

  const rawTarget = entry.target;
  const targetId = entry.targetId || rawTarget?.id || null;
  const targetNames = [
    typeof rawTarget === 'string' ? rawTarget : null,
    rawTarget?.username,
    rawTarget?.tag,
    rawTarget?.globalName,
    rawTarget?.displayName,
    rawTarget?.user?.username,
    rawTarget?.user?.tag,
    targetId && !/^\\d{17,20}$/.test(String(targetId)) ? String(targetId) : null
  ].filter(Boolean).map(value => String(value).trim().toLowerCase());

  for (const pending of pendingVoiceDisconnects.values()) {
    if (pending.guild.id !== guild.id || pending.settled) continue;
    if (Date.now() - pending.createdAt > 30000) continue;

    const user = pending.user;
    const names = [
      user.username, user.tag, user.globalName, user.displayName
    ].filter(Boolean).map(value => String(value).trim().toLowerCase());

    const exactIdMatch = targetId && String(targetId) === String(user.id);
    const nameMatch = targetNames.length && names.some(name => targetNames.includes(name));
    if (!exactIdMatch && !nameMatch) continue;

    if (!claimVoiceAuditEntry(guild, entry, user.id)) continue;
    await completePendingVoiceDisconnect(pending, entry);
  }
}

// SERVER MUTE / SERVER DEAF / STAGE SUPPRESS are all MemberUpdate audit entries.
// We resolve the whole batch from one entry so a single Discord audit entry can
// legitimately explain more than one VoiceStateUpdate field.
async function findVoiceMemberUpdateAudit(
  guild,
  memberId,
  changeKeys,
  maxAge = 30000
) {
  if (!guild || !memberId) return null;

  const wanted = new Set(changeKeys);
  const action = AuditLogEvent.MemberUpdate;
  const cached = voiceAuditCache.get(
    voiceAuditCacheKey(guild.id, action, memberId)
  );

  if (
    isFreshAudit(cached, maxAge) &&
    cached.executorId &&
    (cached.changes || []).some(c => wanted.has(c.key))
  ) {
    markAuditConsumed(guild, cached, 10000);
    return cached;
  }

  for (let attempt = 0; attempt < 10; attempt++) {
    if (attempt) await wait(450);

    try {
      const logs = await guild.fetchAuditLogs({
        type: action,
        limit: 50
      });

      const candidates = [...logs.entries.values()]
        .filter(entry => {
          if (!entry || !entry.executorId) return false;
          if (entry.targetId !== memberId) return false;
          if (!isFreshAudit(entry, maxAge)) return false;

          const consumedUntil = consumedAuditEntries.get(
            `${guild.id}:${entry.id}`
          );
          if (consumedUntil && consumedUntil > Date.now()) return false;

          return (entry.changes || []).some(c => wanted.has(c.key));
        })
        .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

      if (candidates.length) {
        const entry = candidates[0];
        markAuditConsumed(guild, entry, 10000);
        return entry;
      }
    } catch {}
  }

  return null;
}

// For message deletion, Discord's audit entry target is the message author.
// Never reuse an old entry: the same author can have many deleted messages.
async function findMessageDeleteAudit(
  guild,
  authorId,
  channelId,
  deletedAt = Date.now()
) {
  if (!guild || !authorId) return null;

  const cacheKey =
    `${guild.id}:${authorId}`;

  const matches = entry => {
    if (
      !entry ||
      entry.action !== AuditLogEvent.MessageDelete
    ) {
      return false;
    }

    // Only attribute a deletion when Discord identifies the exact message author.
    // A missing target ID must never be treated as a match for an unrelated deletion.
    if (!entry.targetId || String(entry.targetId) !== String(authorId)) {
      return false;
    }

    const age =
      deletedAt - entry.createdTimestamp;

    if (age < -5000 || age > 15000) {
      return false;
    }

    const extra = entry.extra || {};

    const auditChannel =
      extra.channelId ||
      extra.channel_id ||
      extra.channel?.id;

    if (
      channelId &&
      auditChannel &&
      auditChannel !== channelId
    ) {
      return false;
    }

    return true;
  };

  const cached =
    messageDeleteAuditCache.get(cacheKey);

  if (matches(cached)) {
    return cached;
  }

  for (let attempt = 0; attempt < 10; attempt++) {
    if (attempt) {
      await wait(350);
    }

    try {
      const logs =
        await guild.fetchAuditLogs({
          type: AuditLogEvent.MessageDelete,
          limit: 50
        });

      const candidates =
        [...logs.entries.values()]
          .filter(matches)
          .sort(
            (a, b) =>
              b.createdTimestamp -
              a.createdTimestamp
          );

      if (candidates.length) {
        const exact = candidates[0];

        messageDeleteAuditCache.set(
          cacheKey,
          exact
        );

        setTimeout(() => {
          const current =
            messageDeleteAuditCache.get(
              cacheKey
            );

          if (
            current?.id === exact.id
          ) {
            messageDeleteAuditCache.delete(
              cacheKey
            );
          }
        }, 10000);

        return exact;
      }
    } catch {}
  }

  return null;
}

// ============================================
// HISTORICAL MESSAGE SYNC
// ============================================
// Import the complete readable message history on every startup.
// Discord returns up to 100 messages per request; pagination continues until
// the channel history is exhausted. Existing rows are updated safely by message ID.
let historicalSyncRunning = false;

async function syncHistoricalMessages(guild) {
  if (!guild || !isSource(guild) || historicalSyncRunning) return;
  historicalSyncRunning = true;

  try {
    // Refresh channels, then include active and archived threads as well.
    await guild.channels.fetch().catch(error => {
      console.warn('[Elsisy] Could not refresh guild channels:', error.message);
    });

    const channelMap = new Map();
    const addMessageChannel = channel => {
      try {
        if (
          channel?.id &&
          channel.isTextBased?.() &&
          !channel.isDMBased?.() &&
          typeof channel.messages?.fetch === 'function'
        ) {
          channelMap.set(channel.id, channel);
        }
      } catch {}
    };

    for (const channel of guild.channels.cache.values()) {
      addMessageChannel(channel);
    }

    // Active threads may not be present in the normal guild channel cache.
    try {
      const activeResult = await guild.channels.fetchActiveThreads?.();
      const activeThreads = activeResult?.threads || activeResult;
      for (const thread of activeThreads?.values?.() || []) {
        addMessageChannel(thread);
      }
    } catch (error) {
      console.warn('[Elsisy] Could not fetch active threads:', error.message);
    }

    // Fetch archived public/private threads where Discord grants access.
    // Each thread is then paginated just like an ordinary text channel.
    for (const parent of guild.channels.cache.values()) {
      if (typeof parent.threads?.fetchArchived !== 'function') continue;

      for (const type of ['public', 'private']) {
        try {
          const archivedResult = await parent.threads.fetchArchived({
            type,
            fetchAll: true
          });
          const archivedThreads = archivedResult?.threads || archivedResult;
          for (const thread of archivedThreads?.values?.() || []) {
            addMessageChannel(thread);
          }
        } catch (error) {
          // Private archived threads may require Manage Threads or prior membership.
          console.warn(
            `[Elsisy] Could not fetch ${type} archived threads for #${parent.name || parent.id}: ${error.message}`
          );
        }
      }
    }

    const channels = [...channelMap.values()]
      .sort((a, b) => (a.rawPosition ?? 0) - (b.rawPosition ?? 0));

    let channelCount = 0;
    let messageCount = 0;
    let failedChannels = 0;

    console.log(`[Elsisy] Full historical message sync started: ${channels.length} message channels (including accessible threads).`);
    console.log('[Elsisy] Message backup database:', databasePath);

    for (const channel of channels) {
      channelCount++;
      let before;
      let channelMessages = 0;
      let channelFailed = false;

      while (true) {
        let batch;
        try {
          batch = await channel.messages.fetch({
            limit: 100,
            ...(before ? { before } : {})
          });
        } catch (error) {
          channelFailed = true;
          console.warn(`[Elsisy] Could not sync #${channel.name || channel.id}: ${error.message}`);
          break;
        }

        if (!batch?.size) break;

        // Save every message in the page. The database upsert prevents duplicates.
        for (const message of [...batch.values()].reverse()) {
          if (!message.guild || message.guild.id !== guild.id) continue;
          try {
            await saveMessageToDb(message);
            channelMessages++;
            messageCount++;
          } catch (error) {
            channelFailed = true;
            console.warn(`[Elsisy] Failed to save message ${message.id}: ${error.message}`);
          }
        }

        const oldest = batch.last();
        if (!oldest || batch.size < 100) break;
        before = oldest.id;

        // Small pause between pages; discord.js also applies Discord's rate limits.
        await wait(150);
      }

      if (channelFailed) failedChannels++;
      console.log(`[Elsisy] Synced #${channel.name || channel.id}: ${channelMessages} messages (${channelCount}/${channels.length}).`);
    }

    console.log(`[Elsisy] Full historical sync completed: ${messageCount} messages across ${channelCount} channels; ${failedChannels} channel(s) had errors.`);
  } catch (error) {
    console.error('[Elsisy] Historical message sync failed:', error);
  } finally {
    historicalSyncRunning = false;
  }
}

// ============================================
// MESSAGE LOGS - CACHE EVERYTHING
// ============================================

client.on(
  Events.MessageCreate,
  async message => {
    if (
      !message.guild ||
      !isSource(message.guild)
    ) {
      return;
    }

    // Always persist every new guild message, including bot messages.
    // LOG_BOT_MESSAGES controls whether bot messages are shown in log embeds,
    // not whether their contents are backed up for later deletion recovery.
    await saveMessage(message);
    rememberMessage(message);
  }
);

client.on(
  Events.MessageDelete,
  async message => {
    const cached = messageCache.get(message.id) || null;
    const guild =
      message.guild ||
      message.channel?.guild ||
      cached?.guild ||
      client.guilds.cache.get(message.guildId || cached?.guildId);

    if (!guild || !isSource(guild)) return;

    // Never treat a cached Discord Message object as a database row:
    // their field names and attachment/embed structures are different.
    const saved = await getMessageFromDb(message.id).catch(() => null);
    let liveMessage = message;

    if (liveMessage.partial) {
      liveMessage = await liveMessage.fetch().catch(() => liveMessage);
    }

    const author =
      liveMessage.author ||
      cached?.author ||
      (saved?.authorId
        ? await client.users.fetch(saved.authorId).catch(() => null)
        : null);

    const authorId = author?.id || saved?.authorId || null;
    const authorTag =
      author?.tag ||
      (author?.username ? `${author.username}` : null) ||
      saved?.authorTag ||
      'بيانات صاحب الرسالة غير متاحة';
    const authorIsBot = Boolean(author?.bot || saved?.authorBot);

    if (!CONFIG.logBotMessages && authorIsBot) {
      messageCache.delete(message.id);
      return;
    }

    const channelId =
      liveMessage.channelId ||
      message.channelId ||
      cached?.channelId ||
      saved?.channelId ||
      null;
    const channel =
      liveMessage.channel ||
      message.channel ||
      cached?.channel ||
      (channelId ? guild.channels.cache.get(channelId) : null);

    const deletedAt = Date.now();
    const audit = authorId
      ? await findMessageDeleteAudit(guild, authorId, channelId, deletedAt)
      : null;

    let deleteExecutor = audit?.executor || null;
    if (!deleteExecutor && audit?.executorId) {
      deleteExecutor = await client.users.fetch(audit.executorId).catch(() => null);
    }

    const liveEmbeds = liveMessage.embeds?.length
      ? [...liveMessage.embeds].map(serializeEmbedData)
      : [];
    const cachedEmbeds = cached?.embeds?.length
      ? [...cached.embeds].map(serializeEmbedData)
      : [];
    const embeds = liveEmbeds.length
      ? liveEmbeds
      : cachedEmbeds.length
        ? cachedEmbeds
        : (saved?.embeds || []);

    const content =
      liveMessage.content ||
      cached?.content ||
      saved?.content ||
      '';
    const formattedContent = formatMessageForLog(content, embeds) ||
      'تعذر استرجاع محتوى الرسالة من Discord أو قاعدة البيانات.';

    const liveAttachments = liveMessage.attachments?.size
      ? [...liveMessage.attachments.values()].map(a => ({
          id: a.id, name: a.name, url: a.url, proxyURL: a.proxyURL,
          contentType: a.contentType, size: a.size, width: a.width,
          height: a.height, spoiler: a.spoiler
        }))
      : [];
    const cachedAttachments = cached?.attachments?.size
      ? [...cached.attachments.values()].map(a => ({
          id: a.id, name: a.name, url: a.url, proxyURL: a.proxyURL,
          contentType: a.contentType, size: a.size, width: a.width,
          height: a.height, spoiler: a.spoiler
        }))
      : [];
    const attachments = liveAttachments.length
      ? liveAttachments
      : cachedAttachments.length
        ? cachedAttachments
        : (saved?.attachments || []);

    const authorDisplay = author
      ? userInfo(author)
      : saved?.authorId
        ? `<@${saved.authorId}> • \`${saved.authorId}\`\n${authorTag}`
        : authorTag;

    await sendLog('logs', {
      title: '🗑️ MESSAGE DELETED',
      description: '**تم حذف رسالة من السيرفر**',
      color: COLORS.danger,
      thumbnail: author?.displayAvatarURL?.() || saved?.avatar || undefined,
      fields: [
        {
          name: '👤 صاحب الرسالة',
          value: authorDisplay
        },
        {
          name: '📍 الروم',
          value: channel
            ? `<#${channel.id}> • \`${channel.id}\``
            : channelId
              ? `<#${channelId}> • \`${channelId}\``
              : `#${saved?.channelName || 'بيانات الروم غير متاحة'}`
        },
        {
          name: '💬 الرسالة المحذوفة',
          value: code(formattedContent)
        },
        {
          name: '🛡️ تم الحذف بواسطة',
          value: deleteExecutor
            ? `${deleteExecutor.bot ? '🤖 **بوت قام بالحذف**\n' : ''}${userInfo(deleteExecutor)}`
            : authorId
              ? `<@${authorId}> **(حذف ذاتي - غير مؤكد من Discord)**`
              : 'غير محدد (لم تتوفر بيانات صاحب الرسالة أو منفذ الحذف)'
        }
      ]
    });

    if (attachments.length) {
      await sendLog('logs', {
        title: '📎 DELETED MESSAGE ATTACHMENTS',
        description: '**ملفات كانت موجودة في الرسالة المحذوفة**',
        color: COLORS.warning,
        fields: attachments.slice(0, 10).map((a, i) => ({
          name: `📎 ملف ${i + 1}`,
          value: a.url
            ? `[${a.name || 'Attachment'}](${a.url})`
            : (a.name || 'مرفق بدون رابط متاح')
        }))
      });
    }

    messageCache.delete(message.id);
  }
);

client.on(
  Events.MessageDeleteBulk,
  async messages => {
    const allMessages = [...messages.values()];
    const first = allMessages[0];
    if (!first || !allMessages.length) return;

    const guild =
      first.guild ||
      first.channel?.guild ||
      client.guilds.cache.get(first.guildId);
    const channelId = first.channelId || first.channel?.id;

    if (!guild || !isSource(guild) || !channelId) return;

    const deletedAt = Date.now();
    const channel =
      guild.channels.cache.get(channelId) ||
      first.channel ||
      null;

    const recovered = await Promise.all(
      allMessages.map(async msg => {
        const cached = messageCache.get(msg.id) || null;
        const saved = await getMessageFromDb(msg.id).catch(() => null);
        const author = msg.author || cached?.author || null;
        const authorId = author?.id || saved?.authorId || null;
        const authorTag =
          author?.tag ||
          (author?.username ? author.username : null) ||
          saved?.authorTag ||
          'Unknown';

        const msgEmbeds = msg.embeds?.length
          ? [...msg.embeds].map(serializeEmbedData)
          : cached?.embeds?.length
            ? [...cached.embeds].map(serializeEmbedData)
            : (saved?.embeds || []);

        const text = formatMessageForLog(
          msg.content || cached?.content || saved?.content || '',
          msgEmbeds
        );

        return {
          authorId,
          authorTag,
          bot: Boolean(author?.bot || saved?.authorBot),
          text: text || 'محتوى الرسالة غير متاح'
        };
      })
    );

    const visibleMessages = CONFIG.logBotMessages
      ? recovered
      : recovered.filter(item => !item.bot);

    const uniqueAuthors = new Set(
      visibleMessages.map(item => item.authorId || item.authorTag)
    );

    const audit = await findAudit(
      guild,
      AuditLogEvent.MessageBulkDelete,
      channelId,
      30000,
      null,
      { consume: false, minAge: -5000 }
    );

    const executor =
      audit?.executor ||
      (audit?.executorId
        ? await client.users.fetch(audit.executorId).catch(() => null)
        : null);

    const preview = visibleMessages
      .slice(0, 12)
      .map((item, index) =>
        `**${index + 1}. ${trim(item.authorTag, 80)}** — ${trim(item.text, 180)}`
      )
      .join('\n');

    await sendLog('logs', {
      title: '🧹 PURGE — BULK MESSAGE DELETE',
      description: `**تم حذف ${allMessages.length} رسالة دفعة واحدة (Purge).**`,
      color: COLORS.danger,
      timestamp: deletedAt,
      fields: [
        {
          name: '📍 الروم',
          value: channel ? `${channel} • \`${channelId}\`` : `<#${channelId}> • \`${channelId}\``
        },
        {
          name: '🗑️ عدد الرسائل المحذوفة',
          value: String(allMessages.length),
          inline: true
        },
        {
          name: '👥 عدد أصحاب الرسائل',
          value: String(uniqueAuthors.size),
          inline: true
        },
        {
          name: '🤖 رسائل البوتات',
          value: String(recovered.filter(item => item.bot).length),
          inline: true
        },
        {
          name: '🛡️ تم الحذف بواسطة',
          value: executor
            ? userInfo(executor)
            : audit?.executorId
              ? `<@${audit.executorId}> • \`${audit.executorId}\``
              : 'Discord لم يحدد منفذ العملية في Audit Log'
        },
        {
          name: '📋 تفاصيل الرسائل (أول 12 رسالة)',
          value: trim(preview || 'لم تتوفر بيانات الرسائل المحذوفة', 1024)
        }
      ]
    });

    for (const msg of allMessages) {
      messageCache.delete(msg.id);
    }

    console.log('[PURGE] Bulk message deletion logged', {
      guildId: guild.id,
      channelId,
      deletedCount: allMessages.length,
      recoveredCount: visibleMessages.length,
      executorId: audit?.executorId || null,
      auditEntryId: audit?.id || null
    });
  }
);

client.on(
  Events.MessageUpdate,
  async (
    oldMessage,
    newMessage
  ) => {
    if (
      !newMessage.guild ||
      !isSource(newMessage.guild)
    ) {
      return;
    }

    if (
      newMessage.author?.bot &&
      !CONFIG.logBotMessages
    ) {
      return;
    }

    const oldWasPartial = oldMessage.partial;

    if (oldMessage.partial) {
      await oldMessage
        .fetch()
        .catch(() => null);
    }

    if (newMessage.partial) {
      await newMessage
        .fetch()
        .catch(() => null);
    }

    const cached = messageCache.get(newMessage.id);
    const saved = await getMessageFromDb(newMessage.id).catch(() => null);
    const oldContent = oldWasPartial
      ? (saved?.content ?? cached?.content ?? '')
      : (oldMessage.content ?? saved?.content ?? cached?.content ?? '');
    const newContent = newMessage.content ?? '';
    const oldAttachments = oldWasPartial
      ? (saved?.attachments || []).map(a => ({ id: a.id, name: a.name, url: a.url, proxyURL: a.proxyURL, contentType: a.contentType, size: a.size, width: a.width, height: a.height, spoiler: a.spoiler }))
      : [...(oldMessage.attachments?.values?.() || [])].map(a => ({ id: a.id, name: a.name, url: a.url, proxyURL: a.proxyURL, contentType: a.contentType, size: a.size, width: a.width, height: a.height, spoiler: a.spoiler }));
    const newAttachments = [...(newMessage.attachments?.values?.() || [])].map(a => ({ id: a.id, name: a.name, url: a.url, proxyURL: a.proxyURL, contentType: a.contentType, size: a.size, width: a.width, height: a.height, spoiler: a.spoiler }));
    const oldEmbeds = oldWasPartial
      ? (saved?.embeds || [])
      : [...(oldMessage.embeds || [])].map(serializeEmbedData);
    const newEmbeds = [...(newMessage.embeds || [])].map(serializeEmbedData);
    const oldDisplayContent = formatMessageForLog(oldContent, oldEmbeds);
    const newDisplayContent = formatMessageForLog(newContent, newEmbeds);
    const attachmentsChanged = JSON.stringify(oldAttachments) !== JSON.stringify(newAttachments);
    const embedsChanged = JSON.stringify(oldEmbeds) !== JSON.stringify(newEmbeds);
    const contentChanged = oldContent !== newContent;

    // Many utility/status bots refresh embeds repeatedly (timestamps, counters,
    // live status, etc.). Keep the latest snapshot, but do not flood the log
    // channel when a bot changes only its embed payload.
    const botEmbedRefreshOnly =
      Boolean(newMessage.author?.bot) &&
      embedsChanged &&
      !contentChanged &&
      !attachmentsChanged;

    if (
      (!contentChanged && !attachmentsChanged && !embedsChanged) ||
      botEmbedRefreshOnly
    ) {
      await saveMessage(newMessage);
      rememberMessage(newMessage);
      return;
    }

    await sendLog('logs', {
      title:
        '✏️ MESSAGE EDITED',
      description:
        '**تم تعديل رسالة**',
      color: COLORS.warning,
      thumbnail:
        newMessage.author?.displayAvatarURL(),
      fields: [
        {
          name: '👤 العضو',
          value:
            newMessage.author
              ? userInfo(
                  newMessage.author
                )
              : 'بيانات صاحب الرسالة غير متاحة'
        },

        {
          name: '📍 الروم',
          value:
            `<#${newMessage.channel.id}> • \`${newMessage.channel.id}\``
        },

        {
          name:
            '⬅️ الرسالة القديمة',
          value:
            code(
              oldDisplayContent ||
                'لا يوجد نص أو Embed محفوظ في النسخة القديمة'
            )
        },

        {
          name:
            '➡️ الرسالة الجديدة',
          value:
            code(
              newDisplayContent ||
                'لا يوجد نص أو Embed في النسخة الجديدة'
            )
        },

        ...(attachmentsChanged || embedsChanged ? [{
          name: '🧩 تغييرات إضافية',
          value: [
            ...(attachmentsChanged ? ['تم تعديل المرفقات'] : []),
            ...(embedsChanged ? ['تم تعديل الـ Embeds'] : [])
          ].join('\n')
        }] : []),
        {
          name:
            '🔗 رابط الرسالة',
          value:
            newMessage.url ||
            'غير متاح'
        }
      ]
    });

    await saveMessage(newMessage);
    rememberMessage(newMessage);
  }
);

// ============================================
// REACTIONS
// ============================================

client.on(
  Events.MessageReactionAdd,
  async (
    reaction,
    user
  ) => {
    if (reaction.partial) {
      await reaction
        .fetch()
        .catch(() => null);
    }

    const message =
      reaction.message;

    if (
      !message.guild ||
      !isSource(message.guild)
    ) {
      return;
    }

    await sendLog('logs', {
      title:
        '➕ REACTION ADDED',
      description:
        '**تم إضافة رياكشن**',
      color: COLORS.success,
      thumbnail:
        user.displayAvatarURL(),
      fields: [
        {
          name: '👤 العضو',
          value: userInfo(user)
        },

        {
          name: '😀 الرياكشن',
          value:
            reaction.emoji.toString()
        },

        {
          name: '📍 الروم',
          value: `${message.channel}`
        },

        {
          name: '💬 الرسالة',
          value:
            code(
              message.content ||
                'بدون نص',
              400
            )
        },

        {
          name:
            '🔗 رابط الرسالة',
          value:
            `[اضغط هنا للذهاب للرسالة](${message.url})`
        }
      ]
    });
  }
);

client.on(
  Events.MessageReactionRemove,
  async (
    reaction,
    user
  ) => {
    if (reaction.partial) {
      await reaction
        .fetch()
        .catch(() => null);
    }

    const message =
      reaction.message;

    if (
      !message.guild ||
      !isSource(message.guild)
    ) {
      return;
    }

    await sendLog('logs', {
      title:
        '➖ REACTION REMOVED',
      description:
        '**تم إزالة رياكشن**',
      color: COLORS.warning,
      thumbnail:
        user.displayAvatarURL(),
      fields: [
        {
          name: '👤 العضو',
          value: userInfo(user)
        },

        {
          name: '😀 الرياكشن',
          value:
            reaction.emoji.toString()
        },

        {
          name: '📍 الروم',
          value: `${message.channel}`
        },

        {
          name:
            '🔗 رابط الرسالة',
          value:
            `[اضغط هنا للذهاب للرسالة](${message.url})`
        }
      ]
    });
  }
);

// ============================================
// VOICE - COMPLETE STATE LOGGING
// ============================================

client.on(
  Events.VoiceStateUpdate,
  async (oldState, newState) => {
    const guild = newState.guild || oldState.guild;
    if (!guild || !isSource(guild)) return;

    const member = newState.member || oldState.member;
    const user = member?.user;
    if (!user) return;

    const channel = newState.channel || oldState.channel;
    const base = [
      {
        name: '👤 العضو',
        value: userInfo(user)
      }
    ];

    const channelText = state =>
      state?.channel
        ? `${state.channel} • \`${state.channelId}\``
        : 'لا يوجد';

    const joined = !oldState.channelId && Boolean(newState.channelId);
    const disconnected = Boolean(oldState.channelId) && !newState.channelId;
    const moved =
      Boolean(oldState.channelId) &&
      Boolean(newState.channelId) &&
      oldState.channelId !== newState.channelId;

    // ------------------------------
    // JOIN
    // ------------------------------
    if (joined) {
      await sendLog('voice', {
        title: '🔊 VOICE JOIN',
        description: '**دخل عضو روم صوتي**',
        color: COLORS.voice,
        thumbnail: user.displayAvatarURL(),
        fields: [
          ...base,
          {
            name: '📍 الروم',
            value: channelText(newState)
          },
          {
            name: '🛡️ بواسطة',
            value: userInfo(user)
          }
        ]
      });
    }

// ------------------------------
// SELF LEAVE vs ADMIN DISCONNECT
// ------------------------------
if (disconnected) {
  // Discord may emit the voice-state event before the corresponding audit entry.
  // Keep this event pending briefly; the audit-log gateway event can resolve it.
  const pending = {
    key: `${guild.id}:${user.id}:${Date.now()}:${oldState.channelId}`,
    guild,
    user,
    channelText: channelText(oldState),
    createdAt: Date.now(),
    settled: false,
    timer: null
  };
  pendingVoiceDisconnects.set(pending.key, pending);
  pending.timer = setTimeout(() => {
    completePendingVoiceDisconnect(pending, null).catch(error =>
      console.error('[VOICE] Pending disconnect fallback failed:', error)
    );
  }, 7000);

  const audit = await findVoiceAudit(
    guild,
    AuditLogEvent.MemberDisconnect,
    user.id,
    oldState.channelId,
    10000,
    user
  );
  if (audit) {
    await completePendingVoiceDisconnect(pending, audit);
  }
}

    // ------------------------------
    // MOVE
    // ------------------------------
    if (moved) {
      const audit = await findVoiceAudit(
        guild,
        AuditLogEvent.MemberMove,
        user.id,
        newState.channelId,
        30000
      );

      const executor = audit?.executorId
        ? (audit.executor || await client.users.fetch(audit.executorId).catch(() => null))
        : null;

      await sendLog('voice', {
        title: '🔁 VOICE MOVE',
        description: executor
          ? '**تم نقل العضو بين الرومات الصوتية**'
          : '**العضو انتقل بين الرومات الصوتية**',
        color: COLORS.voice,
        thumbnail: user.displayAvatarURL(),
        fields: [
          ...base,
          {
            name: '⬅️ من',
            value: channelText(oldState)
          },
          {
            name: '➡️ إلى',
            value: channelText(newState)
          },
          {
            name: '🛡️ بواسطة',
            value: executor
              ? userInfo(executor)
              : userInfo(user)
          },
          ...(audit ? [{
            name: '🔢 عدد الـ Actions',
            value: String(getAuditCount(audit))
          }] : [])
        ]
      });
    }

    // Join/move/disconnect are channel transitions; continue with other state
    // changes only when they actually changed.
    if (joined || disconnected || moved) {
      // Do not return: Discord can deliver a channel transition together with
      // mute/deaf/video changes in the same VoiceStateUpdate.
    }

    // A member who is already muted or deafened keeps that state when they join a
    // voice channel, and Discord can report it in the same VoiceStateUpdate as the
    // join (the cached old state is empty for a member's first voice update). Only
    // a real mute/deafen change while the member is already in voice is logged.
    const inVoice = Boolean(oldState.channelId && newState.channelId);

    // ------------------------------
    // SERVER-SIDE VOICE ACTIONS
    // ------------------------------
    const adminChanges = [
      ['serverMute', 'mute', '🔇 SERVER MUTE', 'تم تغيير Server Mute للعضو'],
      ['serverDeaf', 'deaf', '🎧 SERVER DEAF', 'تم تغيير Server Deaf للعضو'],
      ['suppress', 'suppress', '🔕 STAGE SUPPRESS', 'تم تغيير حالة Stage Suppress للعضو']
    ];

    const changedAdminKeys = adminChanges
      .filter(([key]) => oldState[key] !== newState[key])
      .filter(([key]) => inVoice || (key !== 'serverMute' && key !== 'serverDeaf'))
      .map(([key]) => key);

    if (changedAdminKeys.length) {
      const audit = await findVoiceMemberUpdateAudit(
        guild,
        user.id,
        changedAdminKeys.map(key =>
          key === 'serverMute'
            ? 'mute'
            : key === 'serverDeaf'
              ? 'deaf'
              : 'suppress'
        ),
        30000
      );

      for (const [key, auditKey, title, description] of adminChanges) {
        if (oldState[key] === newState[key]) continue;

        // Joining a channel while already server-muted/deafened is not a change.
        if (!inVoice && (key === 'serverMute' || key === 'serverDeaf')) continue;

        // For server-side actions, do NOT send a log without an identified
        // executor. This prevents false staff attribution.
        if (!audit?.executorId) continue;

        await sendLog('voice', {
          title,
          description,
          color: newState[key] ? COLORS.danger : COLORS.success,
          thumbnail: user.displayAvatarURL(),
          fields: [
            ...base,
            {
              name: '📍 الروم',
              value: channelText(newState)
            },
            {
              name: '📊 الحالة',
              value: newState[key]
                ? 'تم التفعيل 🔴'
                : 'تم الإلغاء 🟢'
            },
            {
              name: '🛡️ بواسطة',
              value: userInfo(audit.executor)
            }
          ]
        });
      }
    }

    // ------------------------------
    // SELF / CLIENT STATE
    // ------------------------------
    const selfChanges = [
      ['selfMute', '🔇 SELF MUTE', 'العضو قام بتغيير حالة المايك', COLORS.warning],
      ['selfDeaf', '🎧 SELF DEAF', 'العضو قام بتغيير حالة الصوت', COLORS.warning],
      ['streaming', '🖥️ SCREEN SHARE / STREAM', 'العضو قام بتغيير حالة الـ Stream / Screen Share', COLORS.purple],
      ['selfVideo', '📹 CAMERA', 'العضو قام بتغيير حالة الكاميرا', COLORS.voice]
    ];

    for (const [key, title, description, color] of selfChanges) {
      if (Boolean(oldState[key]) === Boolean(newState[key])) continue;

      // Joining a channel while already self-muted/deafened is not a change.
      if (!inVoice && (key === 'selfMute' || key === 'selfDeaf')) continue;

      await sendLog('voice', {
        title,
        description,
        color,
        thumbnail: user.displayAvatarURL(),
        fields: [
          ...base,
          {
            name: '📍 الروم',
            value: channelText(newState)
          },
          {
            name: '📊 الحالة',
            value: newState[key] ? 'ON / ENABLED ✅' : 'OFF / DISABLED ❌'
          },
          {
            name: '🛡️ بواسطة',
            value: userInfo(user)
          }
        ]
      });
    }

    // ------------------------------
    // REQUEST TO SPEAK
    // ------------------------------
    if (
      oldState.requestToSpeakTimestamp?.valueOf() !==
      newState.requestToSpeakTimestamp?.valueOf()
    ) {
      const requested = Boolean(newState.requestToSpeakTimestamp);

      await sendLog('voice', {
        title: requested ? '🎤 REQUEST TO SPEAK' : '🎤 REQUEST TO SPEAK CLEARED',
        description: requested
          ? '**العضو طلب التحدث في Stage**'
          : '**تم إلغاء طلب التحدث في Stage**',
        color: COLORS.voice,
        thumbnail: user.displayAvatarURL(),
        fields: [
          ...base,
          {
            name: '📍 الروم',
            value: channelText(newState)
          },
          {
            name: '🛡️ بواسطة',
            value: userInfo(user)
          }
        ]
      });
    }
  }
);

// ============================================
// BAN / UNBAN
// ============================================

client.on(
  Events.GuildBanAdd,
  async ban => {
    if (
      !isSource(ban.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        ban.guild,
        AuditLogEvent.MemberBanAdd,
        ban.user.id
      );

    await sendLog('bans', {
      title:
        '🔨 MEMBER BANNED',
      description:
        '**تم حظر عضو من السيرفر**',
      color:
        COLORS.danger,
      thumbnail:
        ban.user.displayAvatarURL(),
      fields: [
        {
          name: '👤 العضو',
          value:
            userInfo(ban.user)
        },

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        },

        {
          name:
            '📝 السبب',
          value:
            audit?.reason ||
            'لا يوجد سبب'
        }
      ]
    });
  }
);

client.on(
  Events.GuildBanRemove,
  async ban => {
    if (
      !isSource(ban.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        ban.guild,
        AuditLogEvent.MemberBanRemove,
        ban.user.id
      );

    await sendLog('bans', {
      title:
        '🔓 MEMBER UNBANNED',
      description:
        '**تم فك حظر عضو**',
      color:
        COLORS.success,
      thumbnail:
        ban.user.displayAvatarURL(),
      fields: [
        {
          name: '👤 العضو',
          value:
            userInfo(ban.user)
        },

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);


// ============================================
// CHANNEL TYPE DISPLAY
// ============================================

function channelTypeName(type) {
  const types = {
    0: 'Text',
    2: 'Voice',
    4: 'Category',
    5: 'Announcement',
    10: 'Announcement Thread',
    11: 'Thread Public',
    12: 'Thread Private',
    13: 'Stage',
    15: 'Forum'
  };

  return types[type] || `Unknown (${type})`;
}

function channelMention(channel) {
  return channel?.id ? `<#${channel.id}>` : 'غير متاح';
}

// ============================================
// CHANNEL LOGS
// ============================================

client.on(
  Events.ChannelCreate,
  async channel => {
    if (
      !channel.guild ||
      !isSource(channel.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        channel.guild,
        AuditLogEvent.ChannelCreate,
        channel.id
      );

    await sendLog('logs', {
      title:
        '➕ CHANNEL CREATED',
      description:
        '**تم إنشاء روم جديد**',
      color:
        COLORS.success,
      fields: [
        {
          name: '📍 الروم',
          value: channelMention(channel)
        },
        {
          name: '📌 اسم الروم',
          value: `\`${channel.name}\``
        },
        {
          name: '📂 نوع الروم',
          value: `\`${channelTypeName(channel.type)}\``
        },
        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);

client.on(
  Events.ChannelDelete,
  async channel => {
    if (
      !channel.guild ||
      !isSource(channel.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        channel.guild,
        AuditLogEvent.ChannelDelete,
        channel.id
      );

    await sendLog('logs', {
      title:
        '🗑️ CHANNEL DELETED',
      description:
        '**تم حذف روم**',
      color:
        COLORS.danger,
      fields: [
        {
          name: '📌 الاسم',
          value: `\`${channel.name}\``
        },
        {
          name: '📂 النوع',
          value: `\`${channelTypeName(channel.type)}\``
        },
        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);

client.on(
  Events.ChannelUpdate,
  async (
    oldChannel,
    newChannel
  ) => {
    if (
      !newChannel.guild ||
      !isSource(newChannel.guild)
    ) {
      return;
    }

    const changes = [];

    if (
      oldChannel.name !==
      newChannel.name
    ) {
      changes.push(
        `**الاسم:** ${oldChannel.name} ➜ ${newChannel.name}`
      );
    }

    if (
      oldChannel.topic !==
      newChannel.topic
    ) {
      changes.push(
        `**Topic:** ${oldChannel.topic || 'لا يوجد'} ➜ ${newChannel.topic || 'لا يوجد'}`
      );
    }

    if (
      oldChannel.nsfw !==
      newChannel.nsfw
    ) {
      changes.push(
        `**NSFW:** ${oldChannel.nsfw} ➜ ${newChannel.nsfw}`
      );
    }

    if (
      oldChannel.rateLimitPerUser !==
      newChannel.rateLimitPerUser
    ) {
      changes.push(
        `**Slowmode:** ${oldChannel.rateLimitPerUser}s ➜ ${newChannel.rateLimitPerUser}s`
      );
    }

    if (
      oldChannel.bitrate !==
      newChannel.bitrate
    ) {
      changes.push(
        `**Bitrate:** ${oldChannel.bitrate} ➜ ${newChannel.bitrate}`
      );
    }

    if (
      oldChannel.userLimit !==
      newChannel.userLimit
    ) {
      changes.push(
        `**User Limit:** ${oldChannel.userLimit} ➜ ${newChannel.userLimit}`
      );
    }

    // Voice channel RTC region override. Discord exposes this as rtcRegion.
    // null means automatic/default region.
    if (oldChannel.rtcRegion !== newChannel.rtcRegion) {
      const oldRegion = oldChannel.rtcRegion || 'Automatic';
      const newRegion = newChannel.rtcRegion || 'Automatic';
      changes.push(
        `**RTC Region Override:** \`${oldRegion}\` ➜ \`${newRegion}\``
      );
    }

    const overwriteChanges =
      diffOverwrites(
        oldChannel,
        newChannel
      );

    if (
      !changes.length &&
      !overwriteChanges.length
    ) {
      return;
    }

    const cacheKey =
      `${newChannel.guild.id}:${newChannel.id}`;

    const cachedAudit =
      channelUpdateAuditCache.get(
        cacheKey
      );

    const cachedFresh =
      cachedAudit &&
      (
        Date.now() -
        cachedAudit.createdTimestamp <=
        30000
      );

    const audit =
      (
        cachedFresh
          ? cachedAudit
          : null
      ) ||
      await findAudit(
        newChannel.guild,
        [
          AuditLogEvent.ChannelUpdate,
          AuditLogEvent.ChannelOverwriteCreate,
          AuditLogEvent.ChannelOverwriteUpdate,
          AuditLogEvent.ChannelOverwriteDelete
        ].filter(Boolean),
        newChannel.id,
        30000
      );

    await sendLog('logs', {
      title:
        '✏️ CHANNEL UPDATED',
      description:
        '**تم تعديل روم**',
      color:
        COLORS.warning,
      fields: [
        {
          name: '📍 الروم',
          value: channelMention(newChannel)
        },
        {
          name: '📌 اسم الروم',
          value: `\`${newChannel.name}\``
        },
        {
          name: '📂 نوع الروم',
          value: `\`${channelTypeName(newChannel.type)}\``
        },

        ...(changes.length
          ? [
              {
                name:
                  '📝 التغييرات',
                value:
                  trim(
                    changes.join('\n'),
                    1000
                  )
              }
            ]
          : []),

        ...(overwriteChanges.length
          ? [
              {
                name:
                  '🔐 تغييرات صلاحيات الروم',
                value:
                  trim(
                    overwriteChanges.join('\n'),
                    1024
                  )
              }
            ]
          : []),

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);


// ============================================
// THREAD LOGS - PUBLIC / PRIVATE
// ============================================

function threadTypeName(channel) {
  if (!channel) return 'Unknown';

  switch (channel.type) {
    case 10:
      return 'Announcement Thread';
    case 11:
      return 'Public Thread';
    case 12:
      return 'Private Thread';
    default:
      return 'Thread';
  }
}

function threadInfo(channel) {
  return `${channel}\n\`${channel.id}\``;
}

// THREAD CREATED
client.on(
  Events.ThreadCreate,
  async thread => {
    if (
      !thread.guild ||
      !isSource(thread.guild)
    ) {
      return;
    }

    const audit = await findAudit(
      thread.guild,
      AuditLogEvent.ThreadCreate,
      thread.id,
      20000
    );

    await sendLog('logs', {
      title: '🧵 THREAD CREATED',
      description: '**تم إنشاء Thread جديد**',
      color: COLORS.success,

      fields: [
        {
          name: '📍 الروم',
          value: `${thread}`
        },

        {
          name: '📝 اسم الـ Thread',
          value: code(thread.name, 900)
        },

        {
          name: '🔹 النوع',
          value: code(threadTypeName(thread), 900)
        },

        {
          name: '📂 الروم الأساسي',
          value: thread.parent
            ? `${thread.parent}`
            : 'غير متاح'
        },

        {
          name: '🆔 ID',
          value: `\`${thread.id}\``
        },

        {
          name: '🛡️ بواسطة',
          value: await executorInfo(audit, thread.ownerId
            ? await client.users.fetch(thread.ownerId).catch(() => null)
            : null)
        }
      ]
    });
  }
);


// THREAD DELETED
client.on(
  Events.ThreadDelete,
  async thread => {
    if (
      !thread.guild ||
      !isSource(thread.guild)
    ) {
      return;
    }

    const audit = await findAudit(
      thread.guild,
      AuditLogEvent.ThreadDelete,
      thread.id,
      20000
    );

    await sendLog('logs', {
      title: '🗑️ THREAD DELETED',
      description: '**تم حذف Thread**',
      color: COLORS.danger,

      fields: [
        {
          name: '📍 الروم',
          value: `#${thread.name}`
        },

        {
          name: '📝 الاسم',
          value: code(thread.name, 900)
        },

        {
          name: '🔹 النوع',
          value: code(threadTypeName(thread), 900)
        },

        {
          name: '📂 الروم الأساسي',
          value: thread.parent
            ? `${thread.parent}`
            : 'غير متاح'
        },

        {
          name: '🆔 ID',
          value: `\`${thread.id}\``
        },

        {
          name: '🛡️ بواسطة',
          value: await executorInfo(audit)
        }
      ]
    });
  }
);


// THREAD UPDATED
client.on(
  Events.ThreadUpdate,
  async (
    oldThread,
    newThread
  ) => {
    if (
      !newThread.guild ||
      !isSource(newThread.guild)
    ) {
      return;
    }

    const changes = [];

    // الاسم
    if (
      oldThread.name !==
      newThread.name
    ) {
      changes.push(
        `📝 **الاسم:** ${oldThread.name} ➜ ${newThread.name}`
      );
    }

    // النوع
    if (
      oldThread.type !==
      newThread.type
    ) {
      changes.push(
        `🔹 **النوع:** ${threadTypeName(oldThread)} ➜ ${threadTypeName(newThread)}`
      );
    }

    // Archived
    if (
      oldThread.archived !==
      newThread.archived
    ) {
      changes.push(
        `📦 **Archived:** ${oldThread.archived ? 'نعم' : 'لا'} ➜ ${newThread.archived ? 'نعم' : 'لا'}`
      );
    }

    // Locked
    if (
      oldThread.locked !==
      newThread.locked
    ) {
      changes.push(
        `🔒 **Locked:** ${oldThread.locked ? 'نعم' : 'لا'} ➜ ${newThread.locked ? 'نعم' : 'لا'}`
      );
    }

    // Auto Archive Duration
    if (
      oldThread.autoArchiveDuration !==
      newThread.autoArchiveDuration
    ) {
      changes.push(
        `⏱️ **Auto Archive:** ${oldThread.autoArchiveDuration ?? 'غير محدد'} ➜ ${newThread.autoArchiveDuration ?? 'غير محدد'} دقيقة`
      );
    }

    // Slowmode
    if (
      oldThread.rateLimitPerUser !==
      newThread.rateLimitPerUser
    ) {
      changes.push(
        `🐌 **Slowmode:** ${oldThread.rateLimitPerUser ?? 0}s ➜ ${newThread.rateLimitPerUser ?? 0}s`
      );
    }

    if (!changes.length) {
      return;
    }

    const audit = await findAudit(
      newThread.guild,
      AuditLogEvent.ThreadUpdate,
      newThread.id,
      30000
    );

    await sendLog('logs', {
      title: '✏️ THREAD UPDATED',
      description: '**تم تعديل Thread**',
      color: COLORS.warning,

      fields: [
        {
          name: '📍 الروم',
          value: `${newThread}`
        },

        {
          name: '📝 الاسم',
          value: code(newThread.name, 900)
        },

        {
          name: '🔹 النوع',
          value: code(threadTypeName(newThread), 900)
        },

        {
          name: '📂 الروم الأساسي',
          value: newThread.parent
            ? `${newThread.parent}`
            : 'غير متاح'
        },

        {
          name: '📝 التغييرات',
          value: trim(
            changes.join('\n'),
            1000
          )
        },

        {
          name: '🛡️ بواسطة',
          value: await executorInfo(audit)
        }
      ]
    });
  }
);

// ============================================
// PERMISSION DIFF HELPERS
// ============================================

const permissionNames =
  Object.fromEntries(
    Object.entries(
      PermissionsBitField.Flags
    ).map(
      ([name, bit]) => [
        bit.toString(),
        name
      ]
    )
  );

function diffPermissions(
  oldPerms,
  newPerms
) {
  const oldSet =
    new PermissionsBitField(
      oldPerms
    ).toArray();

  const newSet =
    new PermissionsBitField(
      newPerms
    ).toArray();

  const added =
    newSet.filter(
      x => !oldSet.includes(x)
    );

  const removed =
    oldSet.filter(
      x => !newSet.includes(x)
    );

  return {
    added,
    removed
  };
}

function permissionText(list) {
  return list.length
    ? list
        .map(
          (p, i) =>
            `**${i + 1}.** \`${p}\``
        )
        .join('\n')
    : 'لا يوجد';
}

function diffOverwrites(
  oldChannel,
  newChannel
) {
  const oldMap =
    oldChannel.permissionOverwrites.cache;

  const newMap =
    newChannel.permissionOverwrites.cache;

  const lines = [];

  const targetName = (
    overwrite,
    id
  ) => {
    if (overwrite.type === 0) {
      const role =
        newChannel.guild.roles.cache.get(
          id
        );

      return role
        ? `**${role.name}**`
        : `**Unknown Role**`;
    }

    const member =
      newChannel.guild.members.cache.get(
        id
      );

    return member
      ? `**${member.user.tag}**`
      : `**Unknown User**`;
  };

  for (const [id, nw] of newMap) {
    const ow =
      oldMap.get(id);

    const target =
      targetName(nw, id);

    if (!ow) {
      const added =
        nw.allow.toArray();

      const denied =
        nw.deny.toArray();

      const parts = [];

      if (added.length) {
        parts.push(
          `➕ ${added.map(x => '`' + x + '`').join(', ')}`
        );
      }

      if (denied.length) {
        parts.push(
          `🚫 ${denied.map(x => '`' + x + '`').join(', ')}`
        );
      }

      lines.push(
        `➕ **Permission Override جديد:** ${target}${parts.length ? ` — ${parts.join(' | ')}` : ''}`
      );

      continue;
    }

    const add =
      nw.allow
        .toArray()
        .filter(
          x => !ow.allow.has(x)
        );

    const rem =
      ow.allow
        .toArray()
        .filter(
          x => !nw.allow.has(x)
        );

    if (
      add.length ||
      rem.length
    ) {
      const parts = [];

      if (add.length) {
        parts.push(
          `➕ ${add.map(x => '`' + x + '`').join(', ')}`
        );
      }

      if (rem.length) {
        parts.push(
          `➖ ${rem.map(x => '`' + x + '`').join(', ')}`
        );
      }

      lines.push(
        `${target}: ${parts.join(' | ')}`
      );
    }
  }

  for (
    const [id, ow]
    of oldMap
  ) {
    if (!newMap.has(id)) {
      lines.push(
        `🗑️ **Permission Override تم حذفه:** ${targetName(ow, id)}`
      );
    }
  }

  return lines;
}

// ============================================
// ROLE LOGS - DEEP
// ============================================

client.on(
  Events.GuildRoleCreate,
  async role => {
    if (
      !isSource(role.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        role.guild,
        AuditLogEvent.RoleCreate,
        role.id,
        20000
      );

    await sendLog('roles', {
      title:
        '➕ ROLE CREATED',
      description:
        '**تم إنشاء رتبة جديدة**',
      color:
        COLORS.success,
      fields: [
        {
          name: '🎭 الاسم',
          value:
            role.name
        },

        {
          name: '🆔 ID',
          value:
            `\`${role.id}\``
        },

        {
          name: '🎨 اللون',
          value:
            role.hexColor
        },

        {
          name:
            '📌 الترتيب',
          value:
            `\`${role.position}\``
        },

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);

client.on(
  Events.GuildRoleDelete,
  async role => {
    if (
      !isSource(role.guild)
    ) {
      return;
    }

    const audit =
      await findAudit(
        role.guild,
        AuditLogEvent.RoleDelete,
        role.id,
        20000
      );

    await sendLog('roles', {
      title:
        '🗑️ ROLE DELETED',
      description:
        '**تم حذف رتبة**',
      color:
        COLORS.danger,
      fields: [
        {
          name: '🎭 الاسم',
          value:
            role.name
        },

        {
          name: '🆔 ID',
          value:
            `\`${role.id}\``
        },

        {
          name: '🎨 اللون',
          value:
            role.hexColor
        },

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);

client.on(
  Events.GuildRoleUpdate,
  async (
    oldRole,
    newRole
  ) => {
    if (
      !isSource(newRole.guild)
    ) {
      return;
    }

    const changes = [];

    if (
      oldRole.name !==
      newRole.name
    ) {
      changes.push(
        `📝 **الاسم:** ${oldRole.name} ➜ ${newRole.name}`
      );
    }

    if (
      oldRole.hexColor !==
      newRole.hexColor
    ) {
      changes.push(
        `🎨 **اللون:** ${oldRole.hexColor} ➜ ${newRole.hexColor}`
      );
    }

    if (
      oldRole.hoist !==
      newRole.hoist
    ) {
      changes.push(
        `📌 **إظهار الرتبة:** ${oldRole.hoist ? 'نعم' : 'لا'} ➜ ${newRole.hoist ? 'نعم' : 'لا'}`
      );
    }

    if (
      oldRole.mentionable !==
      newRole.mentionable
    ) {
      changes.push(
        `🔔 **قابلة للمنشن:** ${oldRole.mentionable ? 'نعم' : 'لا'} ➜ ${newRole.mentionable ? 'نعم' : 'لا'}`
      );
    }

    const permissionDiff =
      diffPermissions(
        oldRole.permissions,
        newRole.permissions
      );

    if (
      permissionDiff.added.length ||
      permissionDiff.removed.length
    ) {
      changes.push(
        '🔐 **تم تعديل صلاحيات الرتبة**'
      );
    }

    if (!changes.length) {
      return;
    }

    const audit =
      await findAudit(
        newRole.guild,
        AuditLogEvent.RoleUpdate,
        newRole.id,
        20000
      );

    await sendLog('roles', {
      title:
        '✏️ ROLE UPDATED',
      description:
        '**تم تعديل رتبة**',
      color:
        COLORS.role,
      fields: [
        {
          name: '🎭 الرتبة',
          value:
            roleInfo(newRole)
        },

        {
          name:
            '📝 التغييرات',
          value:
            trim(
              changes.join('\n'),
              1000
            )
        },

        ...(permissionDiff.added.length
          ? [
              {
                name:
                  `➕ صلاحيات تمت إضافتها (${permissionDiff.added.length})`,
                value:
                  trim(
                    permissionText(
                      permissionDiff.added
                    ),
                    1024
                  )
              }
            ]
          : []),

        ...(permissionDiff.removed.length
          ? [
              {
                name:
                  `➖ صلاحيات تمت إزالتها (${permissionDiff.removed.length})`,
                value:
                  trim(
                    permissionText(
                      permissionDiff.removed
                    ),
                    1024
                  )
              }
            ]
          : []),

        {
          name:
            '🛡️ بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);

// ============================================
// AUTOMOD TIMEOUT LOGS
// ============================================

client.on(Events.AutoModerationActionExecution, async execution => {
  const guild = execution.guild;
  if (!guild || !isSource(guild)) return;

  if (execution.action?.type !== AutoModerationActionType.Timeout) return;

  const userId = execution.userId;
  if (!userId) return;

  const user = execution.user || await client.users.fetch(userId).catch(() => null);
  const ruleName =
    execution.autoModerationRule?.name ||
    (execution.ruleId ? `Rule ID: ${execution.ruleId}` : 'قاعدة AutoMod غير معروفة');
  const matchedKeyword = execution.matchedKeyword || 'غير متاح';
  const matchedContent = execution.matchedContent
    ? execution.matchedContent.slice(0, 150)
    : 'غير متاح';
  const durationSeconds = execution.action?.metadata?.durationSeconds;
  const durationText = Number.isFinite(durationSeconds)
    ? formatDuration(durationSeconds * 1000)
    : 'غير متاحة من Discord';

  const logged = await sendLog('timeouts', {
    title: '🤖 AUTOMOD TIMEOUT',
    description: '**تم إعطاء العضو Timeout تلقائيًا بواسطة AutoMod**',
    color: COLORS.danger,
    thumbnail: user?.displayAvatarURL?.(),
    fields: [
      { name: '👤 العضو', value: user ? targetUserInfo(user) : '<@' + userId + '>\n' + userId },
      { name: '📝 السبب', value: ['قاعدة AutoMod: **' + ruleName + '**', 'الكلمة المطابقة: **' + matchedKeyword + '**', 'النص المطابق: **' + matchedContent + '**'].join('\n') },
      { name: '⏱️ المدة', value: durationText },
      { name: '🛡️ بواسطة', value: '🤖 Discord AutoMod' }
    ]
  });

  if (logged) {
    const cacheKey = `${guild.id}:${userId}`;
    autoModTimeoutCache.set(cacheKey, Date.now() + 10000);
    setTimeout(() => {
      const expiry = autoModTimeoutCache.get(cacheKey);
      if (expiry && expiry <= Date.now()) autoModTimeoutCache.delete(cacheKey);
    }, 11000);
  }
});

// ============================================
// MEMBER ROLE ASSIGN / REMOVE LOGS
// ============================================

client.on(
  Events.GuildMemberUpdate,
  async (
    oldMember,
    newMember
  ) => {
    if (
      !isSource(newMember.guild)
    ) {
      return;
    }

    // The moment the update reached us, before the audit lookups delay this handler.
    // The timeout length is measured from here so the log does not shrink while it waits.
    const memberUpdatedAt = Date.now();

    // Nickname changes
    if (oldMember.nickname !== newMember.nickname) {
      const audit = await findAudit(
        newMember.guild,
        AuditLogEvent.MemberUpdate,
        newMember.id,
        20000,
        ['nick', 'nickname']
      );

      // A member renaming themself leaves no audit entry. Without one there is
      // nobody to attribute the change to, so that change is not logged at all.
      if (audit?.executorId || audit?.executor?.id) {
        // The audit entry carries the authoritative before/after pair. The cached
        // oldMember can hold an older name when the bot missed an earlier change, so
        // prefer what Discord recorded for this change.
        const nickChange = (audit.changes || []).find(change =>
          change.key === 'nick' || change.key === 'nickname'
        );
        const oldNickname = nickChange && 'old' in nickChange
          ? nickChange.old
          : oldMember.nickname;
        const newNickname = nickChange && 'new' in nickChange
          ? nickChange.new
          : newMember.nickname;

        await sendLog('logs', {
          title: '✏️ NICKNAME UPDATED',
          description: '**تم تغيير اسم العضو داخل السيرفر**',
          color: COLORS.warning,
          thumbnail: newMember.user.displayAvatarURL(),
          fields: [
            { name: '👤 العضو', value: memberInfo(newMember) },
            {
              name: '⬅️ الاسم القديم',
              value: oldNickname || oldMember.user.username
            },
            {
              name: '➡️ الاسم الجديد',
              value: newNickname || newMember.user.username
            },
            {
              name: '🛡️ بواسطة',
              value: await executorInfo(audit)
            }
          ]
        });
      }
    }

    // Timeout changes
    const oldTimeout = oldMember.communicationDisabledUntilTimestamp || null;
    const newTimeout = newMember.communicationDisabledUntilTimestamp || null;

    if (oldTimeout !== newTimeout) {
      // AutoMod has its own action-execution event and logs itself.
      let autoModHandled = false;
      if (newTimeout) {
        await wait(1800);
        const autoModKey = newMember.guild.id + ':' + newMember.id;
        const autoModUntil = autoModTimeoutCache.get(autoModKey);
        autoModHandled = Boolean(autoModUntil && autoModUntil > Date.now());
      }

      // A timeout that simply expired is not a moderator removal action.
      const expiredNaturally = !newTimeout && oldTimeout && oldTimeout <= Date.now();
      if (!autoModHandled && !expiredNaturally) {
        const audit = await findTimeoutAudit(newMember.guild, newMember.id, newTimeout, 30000);
        // Never emit a timeout log with an unknown actor or an unrelated audit entry.
        if (audit?.executorId) {
          await sendLog('timeouts', {
            title: newTimeout ? '⏳ MEMBER TIMEOUT' : '✅ TIMEOUT REMOVED',
            description: newTimeout ? '**تم إعطاء العضو Timeout**' : '**تم إزالة Timeout من العضو**',
            color: newTimeout ? COLORS.danger : COLORS.success,
            thumbnail: newMember.user.displayAvatarURL(),
            fields: [
              { name: '👤 العضو', value: memberInfo(newMember) },
              { name: '⏱️ المدة', value: newTimeout ? formatDuration(newTimeout - memberUpdatedAt) : 'تم الإلغاء' },
              { name: '📝 السبب', value: audit.reason?.trim() || 'لم يتم تحديد سبب' },
              { name: '🛡️ بواسطة', value: await executorInfo(audit) }
            ]
          });
        }
      }
    }

    const added = newMember.roles.cache.filter(
  role => !oldMember.roles.cache.has(role.id)
);

const removed = oldMember.roles.cache.filter(
  role => !newMember.roles.cache.has(role.id)
);

if (!added.size && !removed.size) {
  return;
}

// ================================
// ROLE AUDIT LOG
// ================================
let audit = null;

const actionKey =
  added.size && !removed.size
    ? '$add'
    : removed.size && !added.size
      ? '$remove'
      : null;

try {
  const changedRoleIds = new Set([
    ...added.keys(),
    ...removed.keys()
  ]);

  audit = await findStrictMemberRoleAudit(
    newMember.guild,
    newMember.id,
    changedRoleIds,
    actionKey,
    30000
  );
} catch (error) {
  console.warn(
    `[NMR ROLES] Audit lookup failed: ${error.message}`
  );
}

// لو مفيش Audit Log حقيقي للتغيير، متعملش لوج
if (!audit?.executorId && !audit?.executor?.id) {
  return;
}

// ================================
// GET ONLY THE CHANGED ROLE(S)
// ================================
const auditRoleIds = new Set();

for (const change of audit.changes || []) {
  if (actionKey && change.key !== actionKey) {
    continue;
  }

  for (const id of auditChangeRoleIds(change)) {
    auditRoleIds.add(String(id));
  }
}

// أهم نقطة:
// ناخد الرول اللي اتغيرت فقط، مش كل رولات العضو
const loggedAdded = added.filter(role =>
  auditRoleIds.has(String(role.id))
);

const loggedRemoved = removed.filter(role =>
  auditRoleIds.has(String(role.id))
);

// لو الـ Audit Log أكد رول معينة، استخدمها فقط
if (
  actionKey === '$add' &&
  !loggedAdded.size
) {
  return;
}

if (
  actionKey === '$remove' &&
  !loggedRemoved.size
) {
  return;
}

const fields = [
  {
    name: '👤 العضو',
    value: memberInfo(newMember)
  }
];

if (loggedAdded.size) {
  fields.push({
    name: `➕ الرول المضافة (${loggedAdded.size})`,
    value: trim(
      [...loggedAdded.values()]
        .map(
          role =>
            `• **${role.name}**\n\`${role.id}\``
        )
        .join('\n'),
      1024
    )
  });
}

if (loggedRemoved.size) {
  fields.push({
    name: `➖ الرول المحذوفة (${loggedRemoved.size})`,
    value: trim(
      [...loggedRemoved.values()]
        .map(
          role =>
            `• **${role.name}**\n\`${role.id}\``
        )
        .join('\n'),
      1024
    )
  });
}

fields.push({
  name: '🛡️ بواسطة',
  value: await executorInfo(audit)
});

await sendLog('roles', {
  title:
    loggedAdded.size && loggedRemoved.size
      ? '🔄 MEMBER ROLES UPDATED'
      : loggedAdded.size
        ? '➕ ROLE ADDED TO MEMBER'
        : '➖ ROLE REMOVED FROM MEMBER',

  description: '**تم تغيير رول للعضو**',

  color:
    loggedAdded.size
      ? COLORS.success
      : COLORS.danger,

  fields
});
  }
);

// ============================================
// MEMBER JOIN / LEAVE + INVITE TRACKING
// ============================================

async function refreshInviteCache(guild) {
  if (
    !guild ||
    !isSource(guild)
  ) {
    return null;
  }

  const invites =
    await guild.invites
      .fetch()
      .catch(() => null);

  if (!invites) {
    return null;
  }

  const map = new Map();

  for (
    const invite
    of invites.values()
  ) {
    map.set(
      invite.code,
      {
        uses:
          invite.uses ?? 0,
        inviterId:
          invite.inviter?.id ||
          null,
        inviterTag:
          invite.inviter?.tag ||
          null
      }
    );
  }

  inviteCache.set(
    guild.id,
    map
  );

  return map;
}

async function findUsedInvite(guild) {
  const previous = inviteScanQueues.get(guild.id) || Promise.resolve();
  let release;
  const current = new Promise(resolve => { release = resolve; });
  const queued = previous.then(() => current);
  inviteScanQueues.set(guild.id, queued);
  await previous;

  try {
    return await findUsedInviteUnlocked(guild);
  } finally {
    release();
    if (inviteScanQueues.get(guild.id) === queued) {
      inviteScanQueues.delete(guild.id);
    }
  }
}

async function findUsedInviteUnlocked(guild) {
  const hadSnapshot = inviteCache.has(guild.id);
  const oldInvites = inviteCache.get(guild.id) || new Map();

  const newInvites =
    await guild.invites
      .fetch()
      .catch(() => null);

  if (!newInvites) return null;
  if (!hadSnapshot) {
    const initial = new Map();
    for (const invite of newInvites.values()) {
      initial.set(invite.code, {
        uses: invite.uses ?? 0,
        inviterId: invite.inviter?.id || null,
        inviterTag: invite.inviter?.tag || null
      });
    }
    inviteCache.set(guild.id, initial);
    return null;
  }

  let usedInvite = null;
  let matchedCount = 0;

  for (
    const invite
    of newInvites.values()
  ) {
    const old =
      oldInvites.get(
        invite.code
      );

    const oldUses =
      old?.uses ?? 0;

    const newUses =
      invite.uses ?? 0;

    if (newUses > oldUses) {
      usedInvite = invite;
      matchedCount++;
    }
  }

  if (matchedCount !== 1) usedInvite = null;

  const newCache =
    new Map();

  for (
    const invite
    of newInvites.values()
  ) {
    newCache.set(
      invite.code,
      {
        uses:
          invite.uses ?? 0,
        inviterId:
          invite.inviter?.id ||
          null,
        inviterTag:
          invite.inviter?.tag ||
          null
      }
    );
  }

  inviteCache.set(
    guild.id,
    newCache
  );

  return usedInvite;
}

client.on(
  Events.ClientReady,
  async () => {
    botReady = true;

    await sendBotState(
      '🟢 BOT ONLINE',
      '**البوت اشتغل واتصل بـ Discord بنجاح.**',
      COLORS.success
    );

    for (
      const guild
      of client.guilds.cache.values()
    ) {
      if (
        isSource(guild)
      ) {
        await refreshInviteCache(
          guild
        );
      }
    }

    const sourceGuild = client.guilds.cache.get(CONFIG.sourceGuildId);
    if (sourceGuild) {
      await syncHistoricalMessages(sourceGuild);
    }
  }
);

client.on(
  Events.GuildMemberAdd,
  async member => {
    if (!isSource(member.guild)) {
      return;
    }

    const invite = await findUsedInvite(member.guild);

    let inviterText = '⚠️ لم يتم تحديد صاحب الدعوة';

    if (invite?.inviter) {
      inviterText = userInfo(invite.inviter);
    } else if (invite?.inviterId) {
      inviterText = `<@${invite.inviterId}>`;
    }

    // عدد أعضاء السيرفر الحالي
    const memberCount = member.guild.memberCount;

    // تاريخ إنشاء حساب العضو
    const accountCreated = Math.floor(
      member.user.createdTimestamp / 1000
    );

    await sendLog('logs', {
      title: '📥 MEMBER JOINED',

      description:
        '**عضو جديد دخل السيرفر**',

      color: COLORS.success,

      thumbnail:
        member.user.displayAvatarURL(),

      fields: [
        {
          name: '👤 العضو',
          value: userInfo(member.user)
        },

        {
          name: '🔗 تمت دعوته بواسطة',
          value: inviterText
        },

        {
          name: '🔑 كود الدعوة',
          value: invite?.code
            ? `\`${invite.code}\``
            : 'غير متاح'
        },

        {
          name: '📅 تاريخ إنشاء الحساب',
          value: `<t:${accountCreated}:F>\n<t:${accountCreated}:R>`
        },

        {
          name: '👥 عدد أعضاء السيرفر',
          value: `\`${memberCount}\` عضو`,
          inline: true
        },

        {
          name: '🕒 وقت الدخول',
          value:
            `<t:${Math.floor(Date.now() / 1000)}:F>`,
          inline: true
        }
      ]
    });
  }
);

client.on(
  Events.GuildMemberRemove,
  async member => {
    if (
      !isSource(member.guild)
    ) {
      return;
    }

    // Kick/Ban already have dedicated logs. Do not create a fake "left server" log.
    const kickAudit = await findAudit(
      member.guild,
      AuditLogEvent.MemberKick,
      member.id,
      12000,
      null,
      { consume: false }
    );

    if (kickAudit) return;

    const banAudit = await findAudit(
      member.guild,
      AuditLogEvent.MemberBanAdd,
      member.id,
      12000,
      null,
      { consume: false }
    );

    if (banAudit) return;

    await sendLog('logs', {
      title:
        '📤 MEMBER LEFT',

      description:
        '**عضو خرج من السيرفر**',

      color:
        COLORS.warning,

      thumbnail:
        member.user.displayAvatarURL(),

      fields: [
        {
          name: '👤 العضو',
          value:
            userInfo(member.user)
        },

        {
          name:
            '🕒 وقت الخروج',
          value:
            `<t:${Math.floor(Date.now() / 1000)}:F>`
        }
      ]
    });
  }
);

// ============================================
// INVITES / EMOJIS / STICKERS
// ============================================

client.on(
  Events.InviteCreate,
  async invite => {
    if (
      !invite.guild ||
      !isSource(invite.guild)
    ) {
      return;
    }

    const invites =
      await invite.guild.invites
        .fetch()
        .catch(() => null);

    if (invites) {
      const map = new Map();
      for (const item of invites.values()) {
        map.set(item.code, {
          uses: item.uses ?? 0,
          inviterId: item.inviter?.id || null,
          inviterTag: item.inviter?.tag || null
        });
      }
      inviteCache.set(invite.guild.id, map);
    }

    await sendLog('logs', {
      title:
        '🔗 INVITE CREATED',
      description:
        '**تم إنشاء دعوة جديدة**',
      color:
        COLORS.success,
      fields: [
        {
          name:
            '🔗 الدعوة',
          value:
            `\`discord.gg/${invite.code}\``
        },

        {
          name:
            '👤 بواسطة',
          value:
            invite.inviter
              ? userInfo(
                  invite.inviter
                )
              : '⚠️ Discord لم يرسل بيانات منشئ الدعوة'
        },

        {
          name:
            '📍 الروم',
          value:
            invite.channel
              ? `${invite.channel}`
              : 'بيانات الروم غير متاحة'
        },

        {
          name:
            '⏳ تنتهي بعد',
          value:
            invite.maxAge
              ? `${invite.maxAge} ثانية`
              : 'لا تنتهي'
        },

        {
          name:
            '🔢 الحد الأقصى',
          value:
            invite.maxUses
              ? `${invite.maxUses}`
              : 'غير محدود'
        }
      ]
    });
  }
);

// ============================================
// INVITE DELETE LOG - FIXED AUDIT LOG
// ============================================

client.on(
  Events.InviteDelete,
  async invite => {
    if (
      !invite.guild ||
      !isSource(invite.guild)
    ) {
      return;
    }

    let audit = null;
    // Only accept an Audit Log entry matching this exact invite code.
    // Never attribute this deletion to an unrelated, merely recent entry.

    for (let attempt = 0; attempt < 20; attempt++) {
      try {
        const logs =
          await invite.guild.fetchAuditLogs({
            type: AuditLogEvent.InviteDelete,
            limit: 50
          });

        const now = Date.now();

        const entries = [
          ...logs.entries.values()
        ]
          .filter(entry => {
            if (!entry) return false;

            const created =
              entry.createdTimestamp || 0;

            const age = now - created;

            // Audit Log لازم يكون حديث
            if (
              age < -5000 ||
              age > 60000
            ) {
              return false;
            }

            return String(entry.targetId || '') === String(invite.code);
          })
          .sort((a, b) => b.createdTimestamp - a.createdTimestamp);

        if (entries.length) {

          /*
           * أولاً نحاول نلاقي الـ entry المطابق
           * لكود الدعوة لو Discord أرسله.
           */
          const exactMatch =
            entries.find(entry => {

              if (!entry.targetId) {
                return false;
              }

              return (
                String(entry.targetId) ===
                String(invite.code)
              );
            });

          if (exactMatch) audit = exactMatch;

          if (audit) {
            break;
          }
        }

      } catch (error) {
        console.warn(
          '[Elsisy INVITE DELETE] Audit fetch failed:',
          error.message
        );
      }

      // ندي Discord وقت يسجل الـ Audit Log
      await wait(500);
    }

    // ============================================
    // GET REAL EXECUTOR
    // ============================================

    inviteCache.get(invite.guild.id)?.delete(invite.code);

    let executor = null;

    if (audit) {

      // Discord.js أحياناً يكون جاب executor بالفعل
      if (audit.executor) {
        executor = audit.executor;
      }

      // لو مش موجود، نجيبه بالـ ID
      if (
        !executor &&
        audit.executorId
      ) {
        executor =
          await client.users
            .fetch(audit.executorId)
            .catch(() => null);
      }
    }

    // ============================================
    // SEND LOG
    // ============================================

    await sendLog('logs', {
      title:
        '🗑️ INVITE DELETED',

      description:
        '**تم حذف دعوة من السيرفر**',

      color:
        COLORS.danger,

      fields: [
        {
          name:
            '🔗 الدعوة',

          value:
            `\`discord.gg/${invite.code}\``
        },

        {
          name:
            '🔑 Code',

          value:
            `\`${invite.code}\``
        },

        {
          name:
            '📍 الروم',

          value:
            invite.channel
              ? `${invite.channel}`
              : 'بيانات الروم غير متاحة'
        },

        {
          name:
            '🛡️ تم الحذف بواسطة',

          value:
            executor
              ? userInfo(executor)
              : audit?.executorId
                ? `<@${audit.executorId}>`
                : '⚠️ غير محدد - لم يتم العثور على منفذ العملية'
        },

        {
          name:
            '📝 السبب',

          value:
            audit?.reason ||
            'لم يتم تقديم سبب'
        },

        {
          name:
            '🆔 Audit Log ID',

          value:
            audit?.id
              ? `\`${audit.id}\``
              : 'غير متاح'
        },

        {
          name:
            '🕒 وقت الحذف',

          value:
            `<t:${Math.floor(
              Date.now() / 1000
            )}:F>`
        }
      ]
    });
  }
);

client.on(
  Events.GuildEmojiCreate,
  async emoji => {
    if (
      !isSource(emoji.guild)
    ) {
      return;
    }

    const audit = await findAudit(emoji.guild, AuditLogEvent.EmojiCreate, emoji.id, 20000);

    await sendLog('logs', {
      title:
        '😀 EMOJI CREATED',
      description:
        '**تم إضافة Emoji**',
      color:
        COLORS.success,
      thumbnail:
        emoji.url,
      fields: [
        {
          name:
            '😀 Emoji',
          value:
            emoji.toString()
        },

        {
          name:
            '📌 الاسم',
          value:
            emoji.name
        },

        {
          name:
            '🆔 ID',
          value:
            `\`${emoji.id}\``
        },
        { name: '🛡️ بواسطة', value: await executorInfo(audit) }
      ]
    });
  }
);

client.on(
  Events.GuildEmojiDelete,
  async emoji => {
    if (
      !isSource(emoji.guild)
    ) {
      return;
    }

    await sendLog('logs', {
      title:
        '🗑️ EMOJI DELETED',
      description:
        '**تم حذف Emoji**',
      color:
        COLORS.danger,
      fields: [
        {
          name:
            '📌 الاسم',
          value:
            emoji.name
        },

        {
          name:
            '🆔 ID',
          value:
            `\`${emoji.id}\``
        }
      ]
    });
  }
);

client.on(
  Events.GuildStickerCreate,
  async sticker => {
    if (
      !isSource(sticker.guild)
    ) {
      return;
    }

    await sendLog('logs', {
      title:
        '🎟️ STICKER CREATED',
      description:
        '**تم إضافة Sticker**',
      color:
        COLORS.success,
      fields: [
        {
          name:
            '📌 الاسم',
          value:
            sticker.name
        },

        {
          name:
            '🆔 ID',
          value:
            `\`${sticker.id}\``
        }
      ]
    });
  }
);

client.on(
  Events.GuildStickerDelete,
  async sticker => {
    if (
      !isSource(sticker.guild)
    ) {
      return;
    }

    await sendLog('logs', {
      title:
        '🗑️ STICKER DELETED',
      description:
        '**تم حذف Sticker**',
      color:
        COLORS.danger,
      fields: [
        {
          name:
            '📌 الاسم',
          value:
            sticker.name
        },

        {
          name:
            '🆔 ID',
          value:
            `\`${sticker.id}\``
        }
      ]
    });
  }
);

// ============================================
// KICKS + EXTRA AUDIT EVENTS
// ============================================

const auditSeen =
  new Set();

const channelUpdateAuditCache =
  new Map();

const messageDeleteAuditCache =
  new Map();

client.on(
  Events.GuildAuditLogEntryCreate,
  async (
    entry,
    guild
  ) => {
    if (
      !isSource(guild)
    ) {
      return;
    }

    const key =
      `${guild.id}-${entry.id}`;

    if (
      auditSeen.has(key)
    ) {
      return;
    }

    auditSeen.add(key);

    setTimeout(
      () =>
        auditSeen.delete(key),
      60000
    );

    if (
      entry.action ===
        AuditLogEvent.MessageDelete &&
      entry.targetId
    ) {
      messageDeleteAuditCache.set(
        `${guild.id}:${entry.targetId}`,
        entry
      );

      setTimeout(() => {
        const current =
          messageDeleteAuditCache.get(
            `${guild.id}:${entry.targetId}`
          );

        if (
          current?.id ===
          entry.id
        ) {
          messageDeleteAuditCache.delete(
            `${guild.id}:${entry.targetId}`
          );
        }
      }, 60000);
    }

    if (
      [
        AuditLogEvent.ChannelUpdate,
        AuditLogEvent.ChannelOverwriteCreate,
        AuditLogEvent.ChannelOverwriteUpdate,
        AuditLogEvent.ChannelOverwriteDelete
      ]
        .filter(Boolean)
        .includes(entry.action) &&
      entry.targetId
    ) {
      channelUpdateAuditCache.set(
        `${guild.id}:${entry.targetId}`,
        entry
      );

      setTimeout(
        () =>
          channelUpdateAuditCache.delete(
            `${guild.id}:${entry.targetId}`
          ),
        60000
      );
    }


    // Cache voice-related audit entries immediately. This greatly reduces the
    // race between VoiceStateUpdate and Discord's audit-log propagation.
    const voiceTargetId = entry.targetId || entry.target?.id;
    if (
      [
        AuditLogEvent.MemberMove,
        AuditLogEvent.MemberDisconnect,
        AuditLogEvent.MemberUpdate
      ].filter(Boolean).includes(entry.action) &&
      voiceTargetId &&
      (entry.executorId || entry.executor?.id)
    ) {
      const cacheKey = voiceAuditCacheKey(guild.id, entry.action, voiceTargetId);
      voiceAuditCache.set(cacheKey, entry);

      setTimeout(() => {
        const current = voiceAuditCache.get(cacheKey);
        if (current?.id === entry.id) {
          voiceAuditCache.delete(cacheKey);
        }
      }, 60000);
    }

    queueVoiceAuditEntry(guild, entry);

    const webhookActions = [
      AuditLogEvent.WebhookCreate,
      AuditLogEvent.WebhookUpdate,
      AuditLogEvent.WebhookDelete
    ].filter(Boolean);

    if (webhookActions.includes(entry.action)) {
      const webhookNames = {
        [AuditLogEvent.WebhookCreate]: '➕ WEBHOOK CREATED',
        [AuditLogEvent.WebhookUpdate]: '✏️ WEBHOOK UPDATED',
        [AuditLogEvent.WebhookDelete]: '🗑️ WEBHOOK DELETED'
      };

      await sendLog('logs', {
        title: webhookNames[entry.action] || '🔗 WEBHOOK ACTION',
        description: '**تم تنفيذ عملية على Webhook**',
        color: entry.action === AuditLogEvent.WebhookDelete
          ? COLORS.danger
          : entry.action === AuditLogEvent.WebhookCreate
            ? COLORS.success
            : COLORS.warning,
        fields: [
          {
            name: '🆔 Webhook ID',
            value: entry.targetId ? "`" + entry.targetId + "`" : 'غير متاح'
          },
          {
            name: '🛡️ بواسطة',
            value: await executorInfo(entry)
          },
          {
            name: '📝 السبب',
            value: entry.reason || 'لم يتم تقديم سبب'
          }
        ]
      });
    }

    if (
      entry.action ===
      AuditLogEvent.MemberKick
    ) {
      await sendLog('kicks', {
        title:
          '👢 MEMBER KICKED',

        description:
          '**تم طرد عضو من السيرفر**',

        color:
          COLORS.danger,

        fields: [
          {
            name:
              '👤 الشخص الذي تم طرده',

            value:
              entry.target
                ? targetUserInfo(
                    entry.target
                  )
                : `\`${entry.targetId}\``
          },

          {
            name:
              '🛡️ تم الطرد بواسطة',

            value:
              entry.executor
                ? targetUserInfo(
                    entry.executor
                  )
                : (
                    entry.executorId
                      ? `<@${entry.executorId}>`
                      : '⚠️ Discord لم يرسل بيانات منفذ العملية'
                  )
          },

          {
            name:
              '📝 سبب الطرد',

            value:
              entry.reason ||
              'لم يتم تقديم سبب'
          }
        ]
      });
    }
  }
);

// ============================================
// ERROR HANDLING + BOT STATE
// ============================================

client.on(
  Events.Error,
  async error => {
    console.error(
      '[DISCORD ERROR]',
      error
    );

    if (botReady) {
      await sendBotState(
        '⚠️ BOT ERROR',
        `حدث خطأ في اتصال Discord أو البوت:\n\`${trim(error?.message || error, 800)}\``,
        COLORS.warning
      );
    }
  }
);

process.on(
  'SIGINT',
  () =>
    gracefulExit(
      'SIGINT',
      0
    )
);

process.on(
  'SIGTERM',
  () =>
    gracefulExit(
      'SIGTERM',
      0
    )
);

process.on(
  'unhandledRejection',
  async error => {
    console.error(
      '[UNHANDLED REJECTION]',
      error
    );

    if (botReady) {
      await sendBotState(
        '⚠️ UNHANDLED ERROR',
        `حدث خطأ غير متوقع:\n\`${trim(error?.message || error, 800)}\``,
        COLORS.warning
      );
    }
  }
);

process.on(
  'uncaughtException',
  async error => {
    console.error(
      '[UNCAUGHT EXCEPTION]',
      error
    );

    if (botReady) {
      try {
        await sendBotState(
          '💥 BOT CRASHED',
          `حدث Crash:\n\`${trim(error?.stack || error?.message || error, 900)}\``,
          COLORS.danger
        );
      } catch {}
    }

    setTimeout(
      () =>
        gracefulExit(
          'CRASH',
          1
        ),
      800
    );
  }
);

if (
  !CONFIG.sourceGuildId ||
  !CONFIG.logGuildId
) {
  console.warn(
    '⚠️ SOURCE_GUILD_ID or LOG_GUILD_ID is missing in .env'
  );
}

if (!CONFIG.token) {
  console.error(
    '❌ TOKEN is missing in .env'
  );

  process.exit(1);
}

client.login(
  CONFIG.token
);

// ============================================
// DEEP SERVER SETTINGS LOGS
// ============================================

client.on(
  Events.GuildUpdate,
  async (
    oldGuild,
    newGuild
  ) => {
    if (
      !isSource(newGuild)
    ) {
      return;
    }

    const changes = [];

    if (
      oldGuild.name !==
      newGuild.name
    ) {
      changes.push(
        `📝 **الاسم:** ${oldGuild.name} ➜ ${newGuild.name}`
      );
    }

    if (
      oldGuild.icon !==
      newGuild.icon
    ) {
      changes.push(
        '🖼️ **تم تغيير صورة السيرفر**'
      );
    }

    if (
      oldGuild.banner !==
      newGuild.banner
    ) {
      changes.push(
        '🎨 **تم تغيير Banner السيرفر**'
      );
    }

    if (
      oldGuild.splash !==
      newGuild.splash
    ) {
      changes.push(
        '✨ **تم تغيير Splash السيرفر**'
      );
    }

    if (
      oldGuild.vanityURLCode !==
      newGuild.vanityURLCode
    ) {
      changes.push(
        `🔗 **Vanity Link:** ${oldGuild.vanityURLCode || 'لا يوجد'} ➜ ${newGuild.vanityURLCode || 'لا يوجد'}`
      );
    }

    if (
      oldGuild.description !==
      newGuild.description
    ) {
      changes.push(
        '📄 **تم تغيير وصف السيرفر**'
      );
    }

    if (
      oldGuild.verificationLevel !==
      newGuild.verificationLevel
    ) {
      changes.push(
        '🛡️ **تم تغيير Verification Level**'
      );
    }

    if (
      oldGuild.defaultMessageNotifications !==
      newGuild.defaultMessageNotifications
    ) {
      changes.push(
        '🔔 **تم تغيير Message Notifications**'
      );
    }

    if (
      oldGuild.explicitContentFilter !==
      newGuild.explicitContentFilter
    ) {
      changes.push(
        '🔞 **تم تغيير Content Filter**'
      );
    }

    if (
      oldGuild.afkChannelId !==
      newGuild.afkChannelId
    ) {
      changes.push(
        '💤 **تم تغيير AFK Channel**'
      );
    }

    if (
      oldGuild.afkTimeout !==
      newGuild.afkTimeout
    ) {
      changes.push(
        `⏱️ **AFK Timeout:** ${oldGuild.afkTimeout} ➜ ${newGuild.afkTimeout}`
      );
    }

    if (!changes.length) {
      return;
    }

    const audit =
      await findAudit(
        newGuild,
        AuditLogEvent.GuildUpdate,
        newGuild.id,
        30000
      );

    await sendLog('logs', {
      title:
        '⚙️ SERVER UPDATED',

      description:
        '**تم تعديل إعدادات أو بيانات السيرفر**',

      color:
        COLORS.warning,

      thumbnail:
        newGuild.iconURL({
          size: 512
        }) || null,

      image:
        oldGuild.banner !==
          newGuild.banner &&
        newGuild.bannerURL
          ? newGuild.bannerURL({
              size: 1024
            })
          : null,

      fields: [
        {
          name:
            '🏠 السيرفر',
          value:
            `**${newGuild.name}** • \`${newGuild.id}\``
        },

        {
          name:
            '📝 التعديلات',
          value:
            trim(
              changes.join('\n'),
              1024
            )
        },

        {
          name:
            '🛡️ تم بواسطة',
          value:
            await executorInfo(audit)
        }
      ]
    });
  }
);
