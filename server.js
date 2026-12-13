
'use strict';

const express = require('express');
const mqtt = require('mqtt');
const path = require('path');
const crypto = require('crypto');

// ================= CAU HINH =================

const PORT = Number(process.env.PORT) || 3001;
const REDIS_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const REDIS_KEY = 'becamolly:settings:v2';
const MQTT_PREFIX = process.env.MOLLY_MQTT_PREFIX || 'molly_tank';
const ADMIN_PIN = process.env.MOLLY_ADMIN_PIN || '';

const MAX_SCHEDULES = 20;
const FEED_TIMEOUT_MS = 15000;
const ESP_OFFLINE_AFTER_MS = 20000;
const HISTORY_LIMIT = 500;

if (!REDIS_URL.startsWith('https://') || !REDIS_TOKEN) {
  console.error('THIEU CAU HINH UPSTASH REDIS');
  process.exit(1);
}

// ================= MQTT =================

const TOPIC = {
  control: `${MQTT_PREFIX}/control`,
  result: `${MQTT_PREFIX}/feed_result`,
  motor: `${MQTT_PREFIX}/motor_current`,
  device: `${MQTT_PREFIX}/device_status`,
  food: `${MQTT_PREFIX}/food_level`,
  mode: `${MQTT_PREFIX}/mode`,
  setTime: `${MQTT_PREFIX}/set_time`,
  schedules: `${MQTT_PREFIX}/schedules`,
  history: `${MQTT_PREFIX}/history/event`,
  historyAck: `${MQTT_PREFIX}/history/ack`,
  scheduleOp: `${MQTT_PREFIX}/schedule/op`,
  scheduleState: `${MQTT_PREFIX}/schedule/state`,
  scheduleAck: `${MQTT_PREFIX}/schedule/ack`,
  scheduleApplied: `${MQTT_PREFIX}/schedule/applied`
};

// ================= EXPRESS =================

const app = express();

app.disable('x-powered-by');
app.use(express.json({ limit: '10kb' }));

app.use((req, res, next) => {
  res.set('Cache-Control', 'no-store');
  next();
});

// ================= BIEN HE THONG =================

let settings;
let client;
let writeQueue = Promise.resolve();
let appliedSchedule = null;

let foodLevel = null;
let foodUpdatedAt = null;

let motorStatus = null;
let motorUpdatedAt = null;
let lastMotorId = null;

let lastEspHeartbeatAt = null;
let lastEspSignal = 'UNKNOWN';
let espObserveSince = Date.now();
let lastReportedEspState = 'UNKNOWN';

let activitySeq = 0;

const activities = [];
const pendingFeeds = new Map();
const confirmedIds = new Set();

const MOTOR_STATES = [
  'NORMAL',
  'WATCH',
  'HIGH_CURRENT_RISK',
  'BENCH_TEST',
  'SENSOR_FAULT',
  'ROTATION_TIMEOUT',
  'BUSY'
];

function validTime(t) {
  return typeof t === 'string' &&
    /^([01]\d|2[0-3]):[0-5]\d$/.test(t);
}

function validId(id) {
  return typeof id === 'string' &&
    /^[a-zA-Z0-9_-]{1,80}$/.test(id);
}

// ================= REDIS =================

function normalize(value) {
  if (
    !value ||
    typeof value !== 'object' ||
    !Array.isArray(value.schedules) ||
    !['AUTO', 'MANUAL'].includes(value.mode) ||
    value.schedules.length > MAX_SCHEDULES ||
    !value.schedules.every(validTime)
  ) {
    throw new Error('Du lieu Redis khong hop le');
  }

  return {
    mode: value.mode,
    schedules: [...new Set(value.schedules)].sort(),

    localOps: Array.isArray(value.localOps)
      ? value.localOps.filter(x =>
          x &&
          /^[a-f0-9]{32}$/.test(x.id) &&
          ['OK', 'FULL'].includes(x.status)
        ).slice(-128)
      : [],

    revision:
      Number.isSafeInteger(value.revision) &&
      value.revision >= 0
        ? value.revision : 0
  };
}

async function redisCommand(...parts) {
  const response = await fetch(REDIS_URL, {
    method: 'POST',

    headers: {
      Authorization: `Bearer ${REDIS_TOKEN}`,
      'Content-Type': 'application/json'
    },

    body: JSON.stringify(parts),
    signal: AbortSignal.timeout(10000)
  });

  if (!response.ok) {
    throw new Error(`Upstash HTTP ${response.status}`);
  }

  const payload = await response.json();

  if (payload.error) {
    throw new Error(payload.error);
  }

  return payload.result;
}

// ================= LICH SU CHO AN =================

const HISTORY_KEYS = [
  `becamolly:{${MQTT_PREFIX}:feeding-history}:data:v2`,
  `becamolly:{${MQTT_PREFIX}:feeding-history}:order:v2`
];

const historyProcessing = new Set();

const HISTORY_SAVE = `
local existing = redis.call('HGET', KEYS[1], ARGV[1])

if existing then
  if cjson.decode(existing).raw == ARGV[2] then
    return 1
  else
    return -1
  end
end

redis.call(
  'HSET',
  KEYS[1],
  ARGV[1],
  cjson.encode({
    raw=ARGV[2],
    receivedAt=ARGV[5]
  })
)

redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])

local extra =
  redis.call('ZCARD', KEYS[2]) - tonumber(ARGV[4])

if extra > 0 then
  local old = redis.call('ZRANGE', KEYS[2], 0, extra-1)

  for _, id in ipairs(old) do
    redis.call('HDEL', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
  end
end

return 1
`;

const HISTORY_READ = `
local ids = redis.call(
  'ZREVRANGE', KEYS[2], 0, tonumber(ARGV[1])-1
)

local rows = {}

for _, id in ipairs(ids) do
  local row = redis.call('HGET', KEYS[1], id)

  if row then
    table.insert(rows, row)
  end
end

return rows
`;

function validateHistory(raw) {
  if (Buffer.byteLength(raw) > 700) {
    throw new Error('history payload too large');
  }

  const e = JSON.parse(raw);

  if (
    !e ||
    typeof e !== 'object' ||
    Array.isArray(e) ||
    typeof e.id !== 'string' ||
    !/^[a-f0-9]{32}$/.test(e.id) ||
    !validId(e.commandId) ||
    !['WEB', 'BUTTON', 'AUTO'].includes(e.source) ||
    !['DONE', 'ERROR'].includes(e.status) ||
    typeof e.offline !== 'boolean' ||
    !MOTOR_STATES.includes(e.motorState) ||
    !['current_mA', 'rolling_max_mA', 'vcc_mV']
      .every(k => e[k] === null || Number.isFinite(e[k])) ||
    !Number.isInteger(e.steps) ||
    e.steps < 0 ||
    e.steps > 100000 ||
    !(
      e.occurredAt === null ||
      (
        typeof e.occurredAt === 'string' &&
        /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+07:00$/
          .test(e.occurredAt) &&
        Number.isFinite(Date.parse(e.occurredAt))
      )
    )
  ) {
    throw new Error('invalid history event');
  }

  return e;
}

async function receiveHistory(raw) {
  let id;

  try {
    const e = validateHistory(raw);

    if (historyProcessing.has(e.id)) return;

    id = e.id;
    historyProcessing.add(id);

    const received = new Date();

    const saved = await redisCommand(
      'EVAL',
      HISTORY_SAVE,
      2,
      ...HISTORY_KEYS,
      id,
      raw,
      received.getTime(),
      HISTORY_LIMIT,
      received.toISOString()
    );

    if (Number(saved) !== 1) {
      throw new Error('history event ID conflict');
    }

    if (client && client.connected) {
      client.publish(
        TOPIC.historyAck,
        id,
        { qos: 1, retain: false },
        err => {
          if (err) console.error('HISTORY ACK ERROR:', err.message);
        }
      );
    }

    console.log('HISTORY SAVED / ACK:', id);

  } catch (err) {
    console.error('HISTORY NOT ACKNOWLEDGED:', err.message);

  } finally {
    if (id) historyProcessing.delete(id);
  }
}

// ================= DONG BO LICH =================

function scheduleSnapshot() {
  return settings.revision + '|' +
    (settings.schedules.join(',') || '-');
}

function publishScheduleState() {
  if (!client || !client.connected) return;

  client.publish(
    TOPIC.scheduleState,
    scheduleSnapshot(),
    { qos: 1, retain: true }
  );
}

function sendSettingsToEsp() {
  if (!client || !client.connected) return;

  publishScheduleState();

  // Giu tuong thich firmware cu.
  client.publish(
    TOPIC.schedules,
    settings.schedules.join(',') || '-',
    { qos: 1, retain: true }
  );

  client.publish(
    TOPIC.mode,
    settings.mode,
    { qos: 1, retain: true }
  );
}

function updateSettings(mutator) {
  const work = writeQueue.then(async () => {

    const draft = {
      ...settings,
      schedules: [...settings.schedules]
    };

    const next = mutator(draft);

    if (
      next.mode === settings.mode &&
      JSON.stringify(next.schedules) ===
        JSON.stringify(settings.schedules)
    ) {
      return settings;
    }

    next.revision = settings.revision + 1;

    await redisCommand(
      'SET',
      REDIS_KEY,
      JSON.stringify(next)
    );

    settings = next;

    sendSettingsToEsp();

    console.log(
      'REDIS SAVED, REVISION:',
      settings.revision
    );

    return settings;
  });

  writeQueue = work.catch(err => {
    console.error('UPDATE ERROR:', err.message);
  });

  return work;
}

// Nhan them/xoa lich tu keypad.

function receiveLocalSchedule(text) {
  const parts = text.split('|');

  if (parts.length !== 3) return;

  const [id, action, time] = parts;

  if (
    !/^[a-f0-9]{32}$/.test(id) ||
    !['A', 'D'].includes(action) ||
    !validTime(time)
  ) return;

  const work = writeQueue.then(async () => {

    let entry = (settings.localOps || [])
      .find(x => x.id === id);

    if (!entry) {

      const next = {
        ...settings,
        schedules: [...settings.schedules]
      };

      let result = 'OK';

      if (
        action === 'A' &&
        !next.schedules.includes(time)
      ) {
        if (next.schedules.length >= MAX_SCHEDULES) {
          result = 'FULL';
        } else {
          next.schedules.push(time);
        }
      }

      if (action === 'D') {
        next.schedules = next.schedules
          .filter(x => x !== time);
      }

      next.schedules.sort();

      entry = { id, status: result };

      next.localOps = [
        ...(settings.localOps || []),
        entry
      ].slice(-128);

      next.revision = settings.revision + 1;

      // Luu Redis thanh cong truoc khi ACK.

      await redisCommand(
        'SET',
        REDIS_KEY,
        JSON.stringify(next)
      );

      settings = next;

      sendSettingsToEsp();
    }

    if (client && client.connected) {
      client.publish(
        TOPIC.scheduleAck,
        id + '|' +
          entry.status + '|' +
          scheduleSnapshot(),
        { qos: 1, retain: false }
      );
    }

    console.log(
      'LOCAL SCHEDULE ACK:',
      id,
      entry.status
    );
  });

  writeQueue = work.catch(err => {
    console.error('SCHEDULE OP ERROR:', err.message);
  });
}

// ================= NHAT KY =================

function addActivity(event) {
  const result = {
    seq: ++activitySeq,
    ...event
  };

  activities.push(result);

  if (activities.length > 100) {
    activities.shift();
  }

  return result;
}

// ================= TRANG THAI ESP32 =================

function getEspStatus() {
  if (!client || !client.connected) {
    return 'UNKNOWN';
  }

  if (lastEspSignal === 'OFFLINE') {
    return 'OFFLINE';
  }

  if (
    lastEspSignal === 'ONLINE' &&
    lastEspHeartbeatAt !== null &&
    Date.now() - lastEspHeartbeatAt <=
      ESP_OFFLINE_AFTER_MS
  ) {
    return 'ONLINE';
  }

  if (lastEspHeartbeatAt !== null) {
    return 'OFFLINE';
  }

  return Date.now() - espObserveSince >
    ESP_OFFLINE_AFTER_MS
      ? 'OFFLINE'
      : 'UNKNOWN';
}

function syncEspStatusEvent() {
  const state = getEspStatus();

  if (state !== 'ONLINE') {
    appliedSchedule = null;
  }

  if (state === lastReportedEspState) return;

  const previous = lastReportedEspState;

  lastReportedEspState = state;

  if (
    state === 'OFFLINE' ||
    (state === 'ONLINE' && previous === 'OFFLINE')
  ) {
    addActivity({
      type: 'device_status',
      state,
      receivedAt: new Date().toISOString()
    });
  }
}

// ================= NHAN MQTT =================

function onMqttMessage(topic, raw, packet) {
  const text = raw.toString().trim();
  const retained = !!(packet && packet.retain);

  // Nhat ky offline.
  if (topic === TOPIC.history) {
    if (!retained) void receiveHistory(text);
    return;
  }

  // Them/xoa lich tu keypad.
  if (topic === TOPIC.scheduleOp) {
    if (!retained) receiveLocalSchedule(text);
    return;
  }

  // ESP32 xac nhan da ap dung lich.
  if (topic === TOPIC.scheduleApplied) {
    if (!retained && /^\d+\|\d+$/.test(text)) {

      const [revision, pending] =
        text.split('|').map(Number);

      if (
        Number.isSafeInteger(revision) &&
        Number.isSafeInteger(pending) &&
        pending >= 0 &&
        pending <= 20
      ) {
        appliedSchedule = {
          revision,
          pending,
          at: Date.now()
        };
      }
    }

    return;
  }

  // Online/offline.
  if (topic === TOPIC.device) {

    if (text === 'OFFLINE') {
      lastEspSignal = 'OFFLINE';
      appliedSchedule = null;

    } else if (text === 'ONLINE' && !retained) {
      lastEspHeartbeatAt = Date.now();
      lastEspSignal = 'ONLINE';
    }

    syncEspStatusEvent();
    return;
  }

  // Muc thuc an.
  if (topic === TOPIC.food) {

    const number = Number(text);

    if (
      text !== '' &&
      Number.isInteger(number) &&
      number >= 0 &&
      number <= 100
    ) {
      foodLevel = number;
      foodUpdatedAt = Date.now();
    }

    return;
  }

  // Dong dien ACS712.
  if (topic === TOPIC.motor) {

    let data;

    try {
      data = JSON.parse(text);
    } catch {
      return;
    }

    if (
      !data ||
      !validId(data.id) ||
      !MOTOR_STATES.includes(data.state) ||
      !Number.isFinite(data.current_mA) ||
      !Number.isFinite(data.rolling_max_mA) ||
      !Number.isFinite(data.vcc_mV) ||
      data.current_mA < 0 ||
      data.current_mA > 5000 ||
      data.rolling_max_mA < 0 ||
      data.rolling_max_mA > 5000 ||
      data.vcc_mV < 0 ||
      data.vcc_mV > 5500
    ) return;

    if (data.id === lastMotorId) return;

    lastMotorId = data.id;

    motorStatus = {
      id: data.id,
      source: data.source === 'AUTO' ? 'AUTO' : 'MANUAL',
      state: data.state,
      current_mA: data.current_mA,
      rolling_max_mA: data.rolling_max_mA,
      vcc_mV: data.vcc_mV,

      threshold_mA:
        Number.isFinite(data.threshold_mA)
          ? data.threshold_mA : 280,

      samples:
        Number.isInteger(data.samples)
          ? data.samples : null,

      time: validTime(data.time) ? data.time : ''
    };

    motorUpdatedAt = Date.now();

    if (data.state === 'HIGH_CURRENT_RISK') {
      addActivity({
        type: 'motor_warning',
        id: data.id,
        state: data.state,
        rolling_max_mA: data.rolling_max_mA,
        threshold_mA: motorStatus.threshold_mA,
        receivedAt: new Date().toISOString()
      });
    }

    return;
  }

  // Ket qua cho an.
  if (topic === TOPIC.result) {

    let data;

    try {
      data = JSON.parse(text);
    } catch {
      return;
    }

    if (
      !data ||
      !validId(data.id) ||
      !['DONE', 'ERROR'].includes(data.status)
    ) return;

    if (confirmedIds.has(data.id)) return;

    confirmedIds.add(data.id);

    if (confirmedIds.size > 500) {
      confirmedIds.delete(confirmedIds.values().next().value);
    }

    const event = addActivity({
      type: 'feed',
      id: data.id,
      status: data.status,
      source: data.source === 'AUTO' ? 'AUTO' : 'MANUAL',
      time: validTime(data.time) ? data.time : '',
      receivedAt: new Date().toISOString()
    });

    const pending = pendingFeeds.get(data.id);

    if (pending) {
      clearTimeout(pending.timer);
      pendingFeeds.delete(data.id);

      pending.resolve({
        ok: data.status === 'DONE',
        event
      });
    }

    return;
  }

  if (retained) return;

  // Doi che do tu nut nhan.
  if (topic === TOPIC.mode) {

    if (!['AUTO', 'MANUAL'].includes(text)) return;

    updateSettings(draft => {
      draft.mode = text;
      return draft;
    }).catch(err => {
      console.error('MODE ERROR:', err.message);
    });

    return;
  }

  // Ho tro ung dung cu.
  if (topic === TOPIC.setTime) {

    if (!validTime(text)) return;

    updateSettings(draft => {
      if (
        !draft.schedules.includes(text) &&
        draft.schedules.length < MAX_SCHEDULES
      ) {
        draft.schedules.push(text);
        draft.schedules.sort();
      }

      return draft;

    }).catch(err => {
      console.error('TIME ERROR:', err.message);
    });
  }
}

// ================= MA PIN =================

function requirePin(req, res, next) {
  if (!ADMIN_PIN) return next();

  const a = Buffer.from(req.get('x-molly-pin') || '');
  const b = Buffer.from(ADMIN_PIN);

  if (
    a.length !== b.length ||
    !crypto.timingSafeEqual(a, b)
  ) {
    return res.status(401).json({
      ok: false,
      message: 'Mã PIN điều khiển không đúng.'
    });
  }

  next();
}

function errorResponse(res, error) {
  console.error('REQUEST ERROR:', error.message);

  return res.status(503).json({
    ok: false,
    message: 'Không lưu được dữ liệu Cloud.'
  });
}

// ================= API TRANG THAI =================

function status() {

  const espStatus = getEspStatus();

  const scheduleSync =
    espStatus !== 'ONLINE' ||
    !appliedSchedule ||
    Date.now() - appliedSchedule.at > 15000
      ? 'UNKNOWN'
      : appliedSchedule.pending === 0 &&
        appliedSchedule.revision === settings.revision
          ? 'SYNCED'
          : 'PENDING';

  return {
    mode: settings.mode,
    time: settings.schedules[0] || '',
    schedules: settings.schedules,
    revision: settings.revision,
    scheduleSync,

    schedulePending:
      scheduleSync === 'UNKNOWN'
        ? null : appliedSchedule.pending,

    foodLevel,
    foodLevelAt: foodUpdatedAt,

    motor: motorStatus,
    motorUpdatedAt,

    espStatus,
    espLastSeenAt: lastEspHeartbeatAt,

    mqttConnected: !!(client && client.connected),
    storage: 'upstash'
  };
}

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/api/status', (req, res) => {
  res.json(status());
});

app.get('/status', (req, res) => {
  res.json(status());
});

app.get('/food-level', (req, res) => {
  res.send(foodLevel === null ? '--' : String(foodLevel));
});

app.get('/api/activity', (req, res) => {
  const after = Number(req.query.after) || 0;

  res.json({
    events: activities.filter(x => x.seq > after)
  });
});

// ================= API LICH SU =================

app.get('/api/feeding-history', async (req, res) => {
  try {

    const limit = Math.max(
      1,
      Math.min(
        HISTORY_LIMIT,
        Number.parseInt(req.query.limit, 10) || 100
      )
    );

    const rows = await redisCommand(
      'EVAL',
      HISTORY_READ,
      2,
      ...HISTORY_KEYS,
      limit
    );

    const events = rows.map(row => {
      const stored =
        typeof row === 'string' ? JSON.parse(row) : row;

      return {
        ...validateHistory(stored.raw),
        receivedAt: stored.receivedAt
      };
    });

    res.json({
      events,
      retention: HISTORY_LIMIT
    });

  } catch (err) {
    console.error('HISTORY READ ERROR:', err.message);

    res.status(503).json({
      ok: false,
      message: 'Không đọc được lịch sử cho ăn từ Redis.'
    });
  }
});

// ================= THEM LICH =================

app.post('/api/schedules', requirePin, async (req, res) => {

  const time = req.body && req.body.time;

  if (!validTime(time)) {
    return res.status(400).json({
      ok: false,
      message: 'Giờ không hợp lệ (HH:MM).'
    });
  }

  try {

    const next = await updateSettings(draft => {

      if (draft.schedules.includes(time)) {
        throw new Error('DUPLICATE');
      }

      if (draft.schedules.length >= MAX_SCHEDULES) {
        throw new Error('LIMIT');
      }

      draft.schedules.push(time);
      draft.schedules.sort();

      return draft;
    });

    res.status(201).json({
      ok: true,
      schedules: next.schedules,
      revision: next.revision,
      mqttConnected: !!client.connected
    });

  } catch (err) {

    if (err.message === 'DUPLICATE') {
      return res.status(409).json({
        ok: false,
        message: 'Giờ đã tồn tại.'
      });
    }

    if (err.message === 'LIMIT') {
      return res.status(400).json({
        ok: false,
        message: 'Tối đa 20 giờ.'
      });
    }

    return errorResponse(res, err);
  }
});

// ================= XOA LICH =================

app.delete('/api/schedules/:time', requirePin, async (req, res) => {

  const time = req.params.time;

  if (!validTime(time)) {
    return res.status(400).json({
      ok: false,
      message: 'Giờ không hợp lệ.'
    });
  }

  try {

    const next = await updateSettings(draft => {

      if (!draft.schedules.includes(time)) {
        throw new Error('NOT_FOUND');
      }

      draft.schedules = draft.schedules.filter(x => x !== time);

      return draft;
    });

    res.json({
      ok: true,
      schedules: next.schedules,
      revision: next.revision,
      mqttConnected: !!client.connected
    });

  } catch (err) {

    if (err.message === 'NOT_FOUND') {
      return res.status(404).json({
        ok: false,
        message: 'Không tìm thấy giờ.'
      });
    }

    return errorResponse(res, err);
  }
});

// ================= DOI CHE DO =================

app.post('/api/mode', requirePin, async (req, res) => {

  const selected =
    String((req.body && req.body.mode) || '').toUpperCase();

  if (!['AUTO', 'MANUAL'].includes(selected)) {
    return res.status(400).json({
      ok: false,
      message: 'Chế độ không hợp lệ.'
    });
  }

  try {

    const next = await updateSettings(draft => {
      draft.mode = selected;
      return draft;
    });

    res.json({
      ok: true,
      mode: next.mode,
      revision: next.revision,
      mqttConnected: !!client.connected
    });

  } catch (err) {
    return errorResponse(res, err);
  }
});

// ================= CHO AN THU CONG =================

async function feed(req, res) {

  if (!client || !client.connected) {
    return res.status(503).json({
      ok: false,
      message: 'MQTT chưa kết nối.'
    });
  }

  if (getEspStatus() !== 'ONLINE') {
    return res.status(503).json({
      ok: false,
      message: 'ESP32 chưa trực tuyến.'
    });
  }

  if (settings.mode !== 'MANUAL') {
    return res.status(409).json({
      ok: false,
      message: 'Chuyển sang Thủ công trước khi cho ăn ngay.'
    });
  }

  if (pendingFeeds.size > 0) {
    return res.status(409).json({
      ok: false,
      message: 'Đang chờ kết quả lần cho ăn trước.'
    });
  }

  const id = crypto.randomUUID();

  const confirm = new Promise(resolve => {

    const timer = setTimeout(() => {

      pendingFeeds.delete(id);

      resolve({
        ok: false,
        message: 'Chưa nhận xác nhận trong 15 giây. Kiểm tra thiết bị trước khi thử lại.'
      });

    }, FEED_TIMEOUT_MS);

    pendingFeeds.set(id, { resolve, timer });
  });

  client.publish(
    TOPIC.control,
    'FEED:' + id,
    { qos: 1, retain: false },
    err => {

      if (!err) return;

      const pending = pendingFeeds.get(id);

      if (pending) {
        clearTimeout(pending.timer);
        pendingFeeds.delete(id);

        pending.resolve({
          ok: false,
          message: 'Không gửi được lệnh MQTT.'
        });
      }
    }
  );

  const result = await confirm;

  if (!result.ok) {
    return res.status(504).json({
      ok: false,
      id,
      message: result.message || 'ESP32 báo lỗi.'
    });
  }

  res.json({
    ok: true,
    id,
    event: result.event,
    message: 'ESP32 đã phát đủ lệnh bước.'
  });
}

app.post('/api/feed', requirePin, feed);

// ================= API TUONG THICH =================

app.get('/feed', requirePin, feed);

app.get('/set-mode/:mode', requirePin, async (req, res) => {

  const selected = String(req.params.mode).toUpperCase();

  if (!['AUTO', 'MANUAL'].includes(selected)) {
    return res.status(400).send('Chế độ không hợp lệ.');
  }

  try {

    await updateSettings(draft => {
      draft.mode = selected;
      return draft;
    });

    res.send('Đã đổi chế độ: ' + selected);

  } catch {
    res.status(503).send('Không lưu được lên Cloud.');
  }
});

app.get('/set-time/:time', requirePin, async (req, res) => {

  const time = req.params.time.replace('-', ':');

  if (!validTime(time)) {
    return res.status(400).send('Giờ không hợp lệ.');
  }

  try {

    await updateSettings(draft => {

      if (!draft.schedules.includes(time)) {

        if (draft.schedules.length >= MAX_SCHEDULES) {
          throw new Error('LIMIT');
        }

        draft.schedules.push(time);
        draft.schedules.sort();
      }

      return draft;
    });

    res.send('Đã lưu giờ: ' + time);

  } catch {
    res.status(503).send('Không lưu được lên Cloud.');
  }
});

// ================= KHOI DONG =================

async function start() {

  const stored = await redisCommand('GET', REDIS_KEY);

  if (stored === null) {

    settings = {
      mode: 'MANUAL',
      schedules: [],
      revision: 0,
      localOps: []
    };

    await redisCommand(
      'SET',
      REDIS_KEY,
      JSON.stringify(settings)
    );

  } else {

    settings = normalize(
      typeof stored === 'string'
        ? JSON.parse(stored) : stored
    );
  }

  console.log('CAU HINH CLOUD:', settings);

  client = mqtt.connect(
    process.env.MOLLY_MQTT_URL || 'mqtt://broker.hivemq.com',
    {
      clientId:
        'molly_cloud_' +
        crypto.randomBytes(6).toString('hex'),

      reconnectPeriod: 3000
    }
  );

  client.on('connect', () => {

    espObserveSince = Date.now();
    lastEspHeartbeatAt = null;
    lastEspSignal = 'UNKNOWN';
    appliedSchedule = null;

    console.log('MQTT CONNECTED');

    client.subscribe(
      [
        TOPIC.food,
        TOPIC.mode,
        TOPIC.setTime,
        TOPIC.result,
        TOPIC.motor,
        TOPIC.device,
        TOPIC.history,
        TOPIC.scheduleOp,
        TOPIC.scheduleApplied
      ],
      { qos: 1 },
      err => {

        if (err) {
          console.error('MQTT SUBSCRIBE ERROR:', err.message);
          return;
        }

        sendSettingsToEsp();
      }
    );
  });

  client.on('message', onMqttMessage);

  client.on('error', err => {
    console.error('MQTT ERROR:', err.message);
  });

  client.on('close', () => {
    appliedSchedule = null;
    syncEspStatusEvent();
  });

  setInterval(syncEspStatusEvent, 2000);

  app.listen(PORT, () => {
    console.log(`Molly Cloud running on port ${PORT}`);
  });
}

start().catch(err => {
  console.error('KHONG DOC DUOC UPSTASH:', err.message);
  process.exit(1);
});
