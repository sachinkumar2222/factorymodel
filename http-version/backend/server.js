require("dotenv").config();

const express = require("express");
const http = require("http");
const path = require("path");
const fs = require("fs");
const WebSocket = require("ws");
const Database = require("better-sqlite3");

// ============================================================
// SQLite historical database
// ============================================================

const DB_PATH = process.env.DB_PATH || path.join(__dirname, "factory_model.db");
const dbDir = path.dirname(DB_PATH);
if (!fs.existsSync(dbDir)) {
  fs.mkdirSync(dbDir, { recursive: true });
}
const db = new Database(DB_PATH);

// Improve reliability for concurrent telemetry + dashboard reads
db.pragma("journal_mode = WAL");
db.pragma("busy_timeout = 5000");

// Raw telemetry history
db.exec(`
  CREATE TABLE IF NOT EXISTS telemetry_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp REAL NOT NULL,
    lighting_power_w REAL,
    conveyor_power_w REAL,
    total_power_w REAL,
    product_count INTEGER,
    product_count_total INTEGER
  );

  CREATE INDEX IF NOT EXISTS idx_telemetry_history_timestamp
  ON telemetry_history(timestamp);

  CREATE TABLE IF NOT EXISTS hourly_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    hour_bucket INTEGER NOT NULL UNIQUE,
    lighting_power_avg_w REAL,
    conveyor_power_avg_w REAL,
    total_power_avg_w REAL,
    production_count_total INTEGER,
    sample_count INTEGER
  );

  CREATE INDEX IF NOT EXISTS idx_hourly_history_bucket
  ON hourly_history(hour_bucket);

  CREATE TABLE IF NOT EXISTS daily_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    day_date TEXT NOT NULL UNIQUE,
    lighting_power_avg_w REAL,
    lighting_power_max_w REAL,
    conveyor_power_avg_w REAL,
    conveyor_power_max_w REAL,
    total_power_avg_w REAL,
    total_power_max_w REAL,
    production_count_total INTEGER,
    sample_count INTEGER
  );

  CREATE INDEX IF NOT EXISTS idx_daily_history_date
  ON daily_history(day_date);

  -- Industrial Batch Management (MES Execution)
  CREATE TABLE IF NOT EXISTS batch_management (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL UNIQUE,
    product_name TEXT DEFAULT 'Standard Unit',
    target_units INTEGER DEFAULT 100,
    start_total_count INTEGER NOT NULL,
    current_output INTEGER DEFAULT 0,
    status TEXT DEFAULT 'RUNNING', -- RUNNING, PAUSED, COMPLETED
    start_time TEXT NOT NULL,
    end_time TEXT
  );

  CREATE INDEX IF NOT EXISTS idx_batch_status
  ON batch_management(status);
`);

console.log(`[SQLITE] Database ready: ${DB_PATH}`);

// Preload last recorded values from DB so dashboard shows real history even before first telemetry
try {
  const lastRow = db.prepare("SELECT * FROM telemetry_history ORDER BY id DESC LIMIT 1").get();
  if (lastRow) {
    console.log(`[SQLITE] Preloaded last telemetry: Lifetime=${lastRow.product_count_total}, Power=${lastRow.total_power_w}W`);
    if (deviceState.sensors) {
      if (lastRow.product_count_total !== undefined) deviceState.sensors.productCountTotal = lastRow.product_count_total;
      if (lastRow.product_count !== undefined) deviceState.sensors.productCount = lastRow.product_count;
    }
  }
} catch (e) { }

// Prepared statement for telemetry history
const insertTelemetryHistory = db.prepare(`
  INSERT INTO telemetry_history (
    timestamp,
    lighting_power_w,
    conveyor_power_w,
    total_power_w,
    product_count,
    product_count_total
  )
  VALUES (
    @timestamp,
    @lightingPowerW,
    @conveyorPowerW,
    @totalPowerW,
    @productCount,
    @productCountTotal
  )
`);

function updateActiveBatchProgress(productCountTotal) {
  if (!Number.isFinite(productCountTotal)) return;
  try {
    const activeBatch = db.prepare("SELECT * FROM batch_management WHERE status = 'RUNNING' ORDER BY id DESC LIMIT 1").get();
    if (activeBatch && productCountTotal >= activeBatch.start_total_count) {
      const produced = productCountTotal - activeBatch.start_total_count;
      db.prepare("UPDATE batch_management SET current_output = ? WHERE id = ?").run(produced, activeBatch.id);

      if (activeBatch.target_units > 0 && produced >= activeBatch.target_units) {
        console.log(`[MES BATCH] Target reached: ${produced}/${activeBatch.target_units} pcs. Auto-stopping conveyor.`);
        db.prepare("UPDATE batch_management SET status = 'COMPLETED', end_time = ? WHERE id = ?").run(new Date().toISOString(), activeBatch.id);
        if (typeof setConveyorState === "function") {
          setConveyorState(false);
        }
      }
    }
  } catch (bErr) {
    console.error("[MES BATCH PROGRESS ERROR]:", bErr.message);
  }
}

function saveTelemetryHistory(state) {
  try {
    // Only save genuine ESP32 telemetry. The initial/default deviceState
    // must never create a fake history row.
    if (!state || !state.online || !state.sensors) {
      return false;
    }

    const sensors = state.sensors;

    const lightingPowerW = Number(sensors.lightingPowerW);
    const conveyorPowerW = Number(sensors.conveyorPowerW);
    const totalPowerW = Number(sensors.powerW);
    const productCountTotal = Number(sensors.productCountTotal);
    const productCount = Number(sensors.productCount);

    // Require the core historical values to be real numbers.
    if (
      !Number.isFinite(lightingPowerW) ||
      !Number.isFinite(conveyorPowerW) ||
      !Number.isFinite(totalPowerW) ||
      !Number.isFinite(productCountTotal)
    ) {
      return false;
    }

    insertTelemetryHistory.run({
      timestamp: Date.now() / 1000,
      lightingPowerW,
      conveyorPowerW,
      totalPowerW,
      productCount: Number.isFinite(productCount) ? productCount : null,
      productCountTotal
    });

    // Update active running batch output dynamically & auto-stop conveyor when target is reached
    updateActiveBatchProgress(productCountTotal);

    return true;
  } catch (error) {
    console.error("[SQLITE] Failed to save telemetry:", error.message);
    return false;
  }
}

/* ============================================================
   HISTORY AGGREGATION / RETENTION
   ============================================================ */

const RAW_RETENTION_DAYS = 7;
const RAW_RETENTION_SECONDS = RAW_RETENTION_DAYS * 24 * 60 * 60;

function refreshHourlyHistory() {
  try {
    const now = Math.floor(Date.now() / 1000);
    const currentHour = Math.floor(now / 3600) * 3600;
    const start = currentHour - (7 * 24 * 3600);

    const rows = db.prepare(`
      SELECT
        CAST(timestamp / 3600 AS INTEGER) * 3600 AS hour_bucket,
        AVG(lighting_power_w) AS lighting_power_avg_w,
        AVG(conveyor_power_w) AS conveyor_power_avg_w,
        AVG(total_power_w) AS total_power_avg_w,
        MAX(product_count_total) AS production_count_total,
        COUNT(*) AS sample_count
      FROM telemetry_history
      WHERE timestamp >= ?
      GROUP BY CAST(timestamp / 3600 AS INTEGER)
      ORDER BY hour_bucket ASC
    `).all(start);

    const upsert = db.prepare(`
      INSERT INTO hourly_history (
        hour_bucket,
        lighting_power_avg_w,
        conveyor_power_avg_w,
        total_power_avg_w,
        production_count_total,
        sample_count
      ) VALUES (
        @hour_bucket,
        @lighting_power_avg_w,
        @conveyor_power_avg_w,
        @total_power_avg_w,
        @production_count_total,
        @sample_count
      )
      ON CONFLICT(hour_bucket) DO UPDATE SET
        lighting_power_avg_w = excluded.lighting_power_avg_w,
        conveyor_power_avg_w = excluded.conveyor_power_avg_w,
        total_power_avg_w = excluded.total_power_avg_w,
        production_count_total = excluded.production_count_total,
        sample_count = excluded.sample_count
    `);

    const transaction = db.transaction((items) => {
      for (const row of items) {
        upsert.run(row);
      }
    });

    transaction(rows);
  } catch (error) {
    console.error("[SQLITE] Hourly aggregation failed:", error.message);
  }
}

function refreshDailyHistory() {
  try {
    const rows = db.prepare(`
      SELECT
        date(timestamp, 'unixepoch', 'localtime') AS day_date,
        AVG(lighting_power_w) AS lighting_power_avg_w,
        MAX(lighting_power_w) AS lighting_power_max_w,
        AVG(conveyor_power_w) AS conveyor_power_avg_w,
        MAX(conveyor_power_w) AS conveyor_power_max_w,
        AVG(total_power_w) AS total_power_avg_w,
        MAX(total_power_w) AS total_power_max_w,
        MAX(product_count_total) AS production_count_total,
        COUNT(*) AS sample_count
      FROM telemetry_history
      WHERE timestamp >= ?
      GROUP BY date(timestamp, 'unixepoch', 'localtime')
      ORDER BY day_date ASC
    `).all(Date.now() / 1000 - RAW_RETENTION_SECONDS);

    const upsert = db.prepare(`
      INSERT INTO daily_history (
        day_date,
        lighting_power_avg_w,
        lighting_power_max_w,
        conveyor_power_avg_w,
        conveyor_power_max_w,
        total_power_avg_w,
        total_power_max_w,
        production_count_total,
        sample_count
      ) VALUES (
        @day_date,
        @lighting_power_avg_w,
        @lighting_power_max_w,
        @conveyor_power_avg_w,
        @conveyor_power_max_w,
        @total_power_avg_w,
        @total_power_max_w,
        @production_count_total,
        @sample_count
      )
      ON CONFLICT(day_date) DO UPDATE SET
        lighting_power_avg_w = excluded.lighting_power_avg_w,
        lighting_power_max_w = excluded.lighting_power_max_w,
        conveyor_power_avg_w = excluded.conveyor_power_avg_w,
        conveyor_power_max_w = excluded.conveyor_power_max_w,
        total_power_avg_w = excluded.total_power_avg_w,
        total_power_max_w = excluded.total_power_max_w,
        production_count_total = excluded.production_count_total,
        sample_count = excluded.sample_count
    `);

    const transaction = db.transaction((items) => {
      for (const row of items) {
        upsert.run(row);
      }
    });

    transaction(rows);
  } catch (error) {
    console.error("[SQLITE] Daily aggregation failed:", error.message);
  }
}

function cleanupRawTelemetry() {
  try {
    const cutoff = Date.now() / 1000 - RAW_RETENTION_SECONDS;
    const result = db.prepare(`
      DELETE FROM telemetry_history
      WHERE timestamp < ?
    `).run(cutoff);

    if (result.changes > 0) {
      console.log(`[SQLITE] Removed ${result.changes} old raw telemetry rows`);
    }
  } catch (error) {
    console.error("[SQLITE] Raw telemetry cleanup failed:", error.message);
  }
}

function refreshHistoryAggregates() {
  refreshHourlyHistory();
  refreshDailyHistory();
  cleanupRawTelemetry();
}

// Refresh aggregates periodically. Historical data is read from SQLite,
// while live state remains in RAM/WebSocket.
setTimeout(() => {
  refreshHistoryAggregates();
  setInterval(refreshHistoryAggregates, 5 * 60 * 1000);
}, 1000);



const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 4000;

const DEVICE_ID = process.env.DEVICE_ID || "factory-esp32";
const ESP32_URL =
  process.env.ESP32_URL ||
  (process.env.DEVICE_IP ? `http://${process.env.DEVICE_IP}` : "http://10.10.12.75");
const DEVICE_KEY = process.env.DEVICE_KEY || "";
const CAMERA_URL = process.env.CAMERA_URL || "http://camera-recorder:8081";

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

/* ============================================================
   DEVICE STATE
   ============================================================ */

function getLastDbState() {
  try {
    const row = db.prepare("SELECT * FROM telemetry_history ORDER BY id DESC LIMIT 1").get();
    if (row) {
      return {
        powerW: row.total_power_w,
        conveyorPowerW: row.conveyor_power_w,
        lightingPowerW: row.lighting_power_w,
        productCount: row.product_count,
        productCountTotal: row.product_count_total
      };
    }
  } catch (e) { }
  return {};
}

const initialDb = getLastDbState();

let deviceState = {
  device: DEVICE_ID,
  online: false,

  network: {
    ip: null,
    gateway: null,
    rssi: null,
    wifiConnected: false
  },

  actuators: {
    conveyor: false,
    mist1: false,
    mist2: false,
    heater: false,
    lighting: false
  },

  sensors: {
    temperatureC: null,
    coolingTower1TempC: null,
    coolingTower1Humidity: null,
    coolingTower2TempC: null,
    coolingTower2Humidity: null,
    lightingPowerW: initialDb.lightingPowerW ?? null,
    conveyorPowerW: initialDb.conveyorPowerW ?? null,
    powerW: initialDb.powerW ?? null,
    productCount: initialDb.productCount ?? null,
    productCountTotal: initialDb.productCountTotal ?? null
  },

  laserZones: {
    zone1: "SAFE",
    zone2: "SAFE",
    zone3: "SAFE",
    zone4: "SAFE"
  },

  servos: {
    person1Angle: 180,
    person2Angle: 0
  },

  camera: {
    connected: false,
    recording: false,
    zone: 0
  },

  system: {
    lightingIna_ok: false,
    conveyorIna_ok: false,
    coolingTower1_ok: false,
    coolingTower2_ok: false,
    switchyardTemp_ok: false,
    uptime_ms: 0,
    freeHeap: null,
    firmwareVersion: null,
    heaterTempTrusted: false
  },

  deviceId: DEVICE_ID,
  timestamp: null,
  lastTelemetry: null,
  lastSeen: null
};

/* ============================================================
   CAMERA SERVICE HEALTH MONITOR
   ============================================================ */

async function pollCameraService() {
  try {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 2000);
    const resp = await fetch(`${CAMERA_URL}/status`, { signal: controller.signal });
    clearTimeout(timeout);
    if (resp.ok) {
      const data = await resp.json();
      const isRec = Boolean(data.recording || (data.active_recording_count > 0));
      const activeZone = data.active_recordings && Object.keys(data.active_recordings).length > 0
        ? Number(Object.keys(data.active_recordings)[0])
        : 0;

      const prevConnected = deviceState.camera?.connected;
      const prevRec = deviceState.camera?.recording;

      deviceState.camera = {
        connected: true,
        recording: isRec,
        zone: activeZone || (deviceState.camera?.zone ?? 0),
        activeRecordings: data.active_recordings || {}
      };

      if (prevConnected !== true || prevRec !== isRec) {
        broadcastState();
      }
      return;
    }
  } catch (err) {
    // service not reachable
  }

  if (deviceState.camera) {
    const prevConnected = deviceState.camera.connected;
    deviceState.camera.connected = false;
    if (prevConnected !== false) {
      broadcastState();
    }
  }
}

const lastIntrusionTriggerAt = {};

async function triggerCameraIntrusion(zoneNum) {
  const now = Date.now();
  if (lastIntrusionTriggerAt[zoneNum] && now - lastIntrusionTriggerAt[zoneNum] < 12000) {
    return;
  }
  lastIntrusionTriggerAt[zoneNum] = now;
  try {
    console.log(`[CAMERA TRIGGER] Laser Zone ${zoneNum} INTRUSION -> POST ${CAMERA_URL}/intrusion`);
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 3000);
    const resp = await fetch(`${CAMERA_URL}/intrusion`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        switchyardIntrusion: true,
        switchyardZone: zoneNum,
        source: "backend_telemetry"
      }),
      signal: controller.signal
    });
    clearTimeout(timeout);
    if (resp.ok || resp.status === 409) {
      setTimeout(pollCameraService, 250);
    } else {
      console.error(`[CAMERA TRIGGER] HTTP ${resp.status} for zone ${zoneNum}`);
    }
  } catch (err) {
    console.error(`[CAMERA TRIGGER ERROR] Zone ${zoneNum}:`, err.message);
  }
}

setInterval(pollCameraService, 4000);
pollCameraService();

/* ============================================================
   HELPER FUNCTIONS
   ============================================================ */

// Correct the swapped Cooling Tower / Mist 1 and Mist 2 sensor mapping
// at the backend boundary, so all dashboards and display APIs see the
// intended values. Only swap when both fields are present.
function normalizeCoolingTowerSensorMapping(state) {
  if (!state || typeof state !== "object") {
    return state;
  }

  const normalized = { ...state };

  if (state.sensors && typeof state.sensors === "object") {
    const sensors = { ...state.sensors };

    if (
      Object.prototype.hasOwnProperty.call(sensors, "coolingTower1TempC") &&
      Object.prototype.hasOwnProperty.call(sensors, "coolingTower2TempC")
    ) {
      const tower1Temp = sensors.coolingTower1TempC;
      sensors.coolingTower1TempC = sensors.coolingTower2TempC;
      sensors.coolingTower2TempC = tower1Temp;
    }

    if (
      Object.prototype.hasOwnProperty.call(sensors, "coolingTower1Humidity") &&
      Object.prototype.hasOwnProperty.call(sensors, "coolingTower2Humidity")
    ) {
      const tower1Humidity = sensors.coolingTower1Humidity;
      sensors.coolingTower1Humidity = sensors.coolingTower2Humidity;
      sensors.coolingTower2Humidity = tower1Humidity;
    }

    normalized.sensors = sensors;
  }

  return normalized;
}

function broadcastState() {
  const fullState = {
    ...deviceState,
    backend: { connected: true },
    esp32: { connected: Boolean(deviceState.online) }
  };
  const message = JSON.stringify({
    type: "state",
    state: fullState
  });

  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });
}


function monitorResponse(res, type, data) {
  res.json({
    success: true,
    type,
    deviceId: DEVICE_ID,
    timestamp: new Date().toISOString(),
    data
  });
}


async function esp32Post(endpoint, body = null, timeoutMs = 4000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const options = {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Device-Key": DEVICE_KEY
      },
      signal: controller.signal
    };
    if (body !== null && body !== undefined) {
      options.body = JSON.stringify(body);
    }

    const response = await fetch(`${ESP32_URL}${endpoint}`, options);
    clearTimeout(timer);

    const text = await response.text();

    let data;
    try {
      data = JSON.parse(text);
    } catch {
      data = {
        success: response.ok,
        raw: text
      };
    }

    if (!response.ok) {
      throw new Error(
        `ESP32 returned HTTP ${response.status}: ${text}`
      );
    }

    return data;
  } catch (err) {
    clearTimeout(timer);
    throw err;
  }
}


async function setConveyorState(enable) {
  try {
    if (!deviceState.actuators) deviceState.actuators = {};
    deviceState.actuators.conveyor = Boolean(enable);
    const endpoint = enable ? "/api/control/conveyor/on" : "/api/control/conveyor/off";
    console.log(`[MES AUTOMATION] Conveyor state -> ${enable ? 'ON' : 'OFF'} (${endpoint})`);
    const result = await esp32Post(endpoint);
    if (result && result.state) {
      const incomingState = normalizeCoolingTowerSensorMapping(result.state);
      deviceState = {
        ...deviceState,
        ...incomingState,
        deviceId: incomingState.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
      broadcastState();
    }
    return true;
  } catch (err) {
    console.error(`[MES AUTOMATION CONVEYOR ERROR]:`, err.message);
    return false;
  }
}

async function forwardControl(req, res, endpoint) {
  try {
    const result = await esp32Post(endpoint);

    // Sync actuator state immediately even if ESP32 didn't include full result.state
    const match = String(endpoint || "").match(/^\/api\/control\/(conveyor|lighting|mist1|mist2|heater)\/(on|off)$/);
    if (match) {
      if (!deviceState.actuators) deviceState.actuators = {};
      deviceState.actuators[match[1]] = match[2] === "on";
    }

    if (result && result.state) {
      const incomingState = normalizeCoolingTowerSensorMapping(result.state);

      deviceState = {
        ...deviceState,
        ...incomingState,
        deviceId: incomingState.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
    }

    broadcastState();
    setTimeout(pollEsp32Status, 350);

    res.json({
      success: true,
      endpoint,
      result
    });

  } catch (error) {
    console.error(`[CONTROL ERROR] ${endpoint}`);
    console.error(error.message);

    res.status(500).json({
      success: false,
      endpoint,
      error: error.message
    });
  }
}

let esp32PollInFlight = false;
async function pollEsp32Status() {
  if (esp32PollInFlight) return;
  const lastTelMs = deviceState.lastTelemetry ? Date.parse(deviceState.lastTelemetry) : 0;
  if (lastTelMs && Date.now() - lastTelMs < 3500) return;

  esp32PollInFlight = true;
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 2000);
    const headers = {};
    if (DEVICE_KEY) headers["X-Device-Key"] = DEVICE_KEY;
    const resp = await fetch(`${ESP32_URL}/api/status`, { headers, signal: controller.signal });
    clearTimeout(timer);
    if (!resp.ok) return;
    const json = await resp.json();
    const incomingState = normalizeCoolingTowerSensorMapping(json.state || json);
    if (!incomingState || (!incomingState.sensors && !incomingState.actuators)) return;

    deviceState = {
      ...deviceState,
      ...incomingState,
      deviceId: incomingState.deviceId || DEVICE_ID,
      online: true,
      lastSeen: new Date().toISOString()
    };
    saveTelemetryHistory(deviceState);
    broadcastState();
  } catch {
    // ESP32 unreachable on this network; ignore silently
  } finally {
    esp32PollInFlight = false;
  }
}

setInterval(pollEsp32Status, 3000);
pollEsp32Status();


/* ============================================================
   HEALTH
   ============================================================ */

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    service: "Factory Model HTTP Backend",
    deviceId: DEVICE_ID,
    online: Boolean(deviceState.online),
    timestamp: new Date().toISOString()
  });
});


/* ============================================================
   COMPLETE STATE
   ============================================================ */

app.get("/api/state", (req, res) => {
  res.json({
    success: true,
    state: {
      ...deviceState,
      backend: { connected: true },
      esp32: { connected: Boolean(deviceState.online) }
    }
  });
});


/* ============================================================
   DEVICE STATE
   ============================================================ */

app.get("/api/device/:id", (req, res) => {
  if (req.params.id !== DEVICE_ID) {
    return res.status(404).json({
      success: false,
      error: "Device not found"
    });
  }

  res.json({
    success: true,
    deviceId: DEVICE_ID,
    state: deviceState
  });
});


/* ============================================================
   ESP32 TELEMETRY
   ============================================================ */

app.post("/api/device/telemetry", (req, res) => {
  try {
    const telemetry = req.body;

    const incomingState = normalizeCoolingTowerSensorMapping(
      telemetry.state || telemetry
    );

    const wasCameraConnected = deviceState.camera?.connected ?? true;
    const prevZones = { ...(deviceState.laserZones || {}) };

    deviceState = {
      ...deviceState,
      ...incomingState,

      deviceId:
        telemetry.deviceId ||
        incomingState.deviceId ||
        DEVICE_ID,

      timestamp:
        telemetry.timestamp ||
        incomingState.timestamp ||
        new Date().toISOString(),

      online: true,

      lastTelemetry:
        new Date().toISOString(),

      lastSeen:
        new Date().toISOString()
    };

    if (deviceState.camera) {
      deviceState.camera.connected = wasCameraConnected;
    }

    // Persist only genuine ESP32 telemetry.
    saveTelemetryHistory(deviceState);

    // Ensure active batch progress updates immediately on every telemetry arrival
    if (deviceState.sensors && Number.isFinite(Number(deviceState.sensors.productCountTotal))) {
      updateActiveBatchProgress(Number(deviceState.sensors.productCountTotal));
    }

    console.log(`[TELEMETRY] ${DEVICE_ID}`);

    if (incomingState.sensors) {
      console.log(
        `  Temperature: ${incomingState.sensors.temperatureC}`
      );

      console.log(
        `  Power: ${incomingState.sensors.powerW}`
      );

      console.log(
        `  Product Count: ${incomingState.sensors.productCount}`
      );
    }

    // Trigger camera recording if any laser zone transitioned to INTRUSION
    if (incomingState.laserZones) {
      for (let z = 1; z <= 4; z++) {
        const key = `zone${z}`;
        const prevVal = String(prevZones[key] || "SAFE").toUpperCase();
        const currVal = String(incomingState.laserZones[key] || "SAFE").toUpperCase();
        if (currVal === "INTRUSION" && prevVal !== "INTRUSION") {
          triggerCameraIntrusion(z);
        }
      }
    }

    broadcastState();

    res.json({
      success: true
    });

  } catch (error) {
    console.error("[TELEMETRY ERROR]", error);

    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


/* ============================================================
   CONTROL APIs
   ============================================================ */

/* ---------- Conveyor ---------- */

app.post("/api/control/conveyor/on", async (req, res) => {
  if (!deviceState.actuators) deviceState.actuators = {};
  deviceState.actuators.conveyor = true;
  await forwardControl(
    req,
    res,
    "/api/control/conveyor/on"
  );
});

app.post("/api/control/conveyor/off", async (req, res) => {
  if (!deviceState.actuators) deviceState.actuators = {};
  deviceState.actuators.conveyor = false;
  await forwardControl(
    req,
    res,
    "/api/control/conveyor/off"
  );
});


/* ---------- Lighting ---------- */

app.post("/api/control/lighting/on", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/lighting/on"
  );
});

app.post("/api/control/lighting/off", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/lighting/off"
  );
});


/* ---------- Mist 1 ---------- */

app.post("/api/control/mist1/on", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/mist1/on"
  );
});

app.post("/api/control/mist1/off", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/mist1/off"
  );
});


/* ---------- Mist 2 ---------- */

app.post("/api/control/mist2/on", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/mist2/on"
  );
});

app.post("/api/control/mist2/off", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/mist2/off"
  );
});


/* ---------- Heater ---------- */

app.post("/api/control/heater/on", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/heater/on"
  );
});

app.post("/api/control/heater/off", async (req, res) => {
  await forwardControl(
    req,
    res,
    "/api/control/heater/off"
  );
});


/* ---------- Person 1 ---------- */

app.post("/api/control/person1/home", async (req, res) => {
  try {
    let result = null;
    try {
      result = await esp32Post("/api/control/person1/home");
    } catch (e1) {
      // Fallback: try direct angle endpoint 180 (home for Person 1) or device command
      try {
        result = await esp32Post("/api/control/person1/180");
      } catch (e2) {
        result = await esp32Post("/api/device/command", { command: "homePerson1" });
      }
    }

    if (!deviceState.servos) deviceState.servos = {};
    deviceState.servos.person1Angle = 180;
    if (result && result.state) {
      deviceState = {
        ...deviceState,
        ...normalizeCoolingTowerSensorMapping(result.state),
        deviceId: result.state.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
    }
    broadcastState();

    res.json({
      success: true,
      message: "Person 1 returned to Home (180°)",
      angle: 180,
      state: deviceState,
      result
    });
  } catch (error) {
    console.error("[PERSON1 HOME ERROR]", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


app.post("/api/control/person1/move", async (req, res) => {
  try {
    const currentAngle = Number(deviceState.servos?.person1Angle);
    // Person 1 range: 0° - 180°. If at or near 180, move to 0; otherwise move to 180.
    const targetAngle = currentAngle === 180 ? 0 : 180;

    let result = null;
    try {
      result = await esp32Post(`/api/control/person1/${targetAngle}`);
    } catch (e1) {
      // Fallback: try device command format
      result = await esp32Post("/api/device/command", { command: "person1", value: targetAngle });
    }

    if (!deviceState.servos) deviceState.servos = {};
    deviceState.servos.person1Angle = targetAngle;
    if (result && result.state) {
      deviceState = {
        ...deviceState,
        ...normalizeCoolingTowerSensorMapping(result.state),
        deviceId: result.state.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
    }
    broadcastState();

    res.json({
      success: true,
      message: `Person 1 moved to ${targetAngle}°`,
      targetAngle,
      state: deviceState,
      result
    });
  } catch (error) {
    console.error("[PERSON1 MOVE ERROR]", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


/* ---------- Person 2 ---------- */

app.post("/api/control/person2/home", async (req, res) => {
  try {
    let result = null;
    try {
      result = await esp32Post("/api/control/person2/home");
    } catch (e1) {
      // Fallback: try direct angle endpoint 0 (home for Person 2) or device command
      try {
        result = await esp32Post("/api/control/person2/0");
      } catch (e2) {
        result = await esp32Post("/api/device/command", { command: "homePerson2" });
      }
    }

    if (!deviceState.servos) deviceState.servos = {};
    deviceState.servos.person2Angle = 0;
    if (result && result.state) {
      deviceState = {
        ...deviceState,
        ...normalizeCoolingTowerSensorMapping(result.state),
        deviceId: result.state.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
    }
    broadcastState();

    res.json({
      success: true,
      message: "Person 2 returned to Home (0°)",
      angle: 0,
      state: deviceState,
      result
    });
  } catch (error) {
    console.error("[PERSON2 HOME ERROR]", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


app.post("/api/control/person2/move", async (req, res) => {
  try {
    const currentAngle = Number(deviceState.servos?.person2Angle);
    // Person 2 range: 0° - 150°. If at or near 0, move to 150; otherwise move to 0.
    const targetAngle = currentAngle === 0 ? 150 : 0;

    let result = null;
    try {
      result = await esp32Post(`/api/control/person2/${targetAngle}`);
    } catch (e1) {
      // Fallback: try device command format
      result = await esp32Post("/api/device/command", { command: "person2", value: targetAngle });
    }

    if (!deviceState.servos) deviceState.servos = {};
    deviceState.servos.person2Angle = targetAngle;
    if (result && result.state) {
      deviceState = {
        ...deviceState,
        ...normalizeCoolingTowerSensorMapping(result.state),
        deviceId: result.state.deviceId || DEVICE_ID,
        online: true,
        lastSeen: new Date().toISOString()
      };
    }
    broadcastState();

    res.json({
      success: true,
      message: `Person 2 moved to ${targetAngle}°`,
      targetAngle,
      state: deviceState,
      result
    });
  } catch (error) {
    console.error("[PERSON2 MOVE ERROR]", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


/* ============================================================
   LEGACY GENERIC COMMAND
   ============================================================ */

app.post("/api/device/:id/command", async (req, res) => {
  if (req.params.id !== DEVICE_ID) {
    return res.status(404).json({
      success: false,
      error: "Device not found"
    });
  }

  try {
    const command = req.body || {};

    let endpoint = null;

    if (command.conveyor === true) {
      endpoint = "/api/control/conveyor/on";
    }

    if (command.conveyor === false) {
      endpoint = "/api/control/conveyor/off";
    }

    if (command.lighting === true) {
      endpoint = "/api/control/lighting/on";
    }

    if (command.lighting === false) {
      endpoint = "/api/control/lighting/off";
    }

    if (command.mist1 === true) {
      endpoint = "/api/control/mist1/on";
    }

    if (command.mist1 === false) {
      endpoint = "/api/control/mist1/off";
    }

    if (command.mist2 === true) {
      endpoint = "/api/control/mist2/on";
    }

    if (command.mist2 === false) {
      endpoint = "/api/control/mist2/off";
    }

    if (command.heater === true) {
      endpoint = "/api/control/heater/on";
    }

    if (command.heater === false) {
      endpoint = "/api/control/heater/off";
    }

    if (!endpoint) {
      return res.status(400).json({
        success: false,
        error: "No supported command"
      });
    }

    await forwardControl(req, res, endpoint);

  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


/* ============================================================
   HISTORICAL DATA APIs
   ============================================================ */

function normalizeHistoryRange(value) {
  const allowed = new Set(["1h", "1d", "1w", "1m", "1y"]);
  return allowed.has(value) ? value : "1h";
}

function historyStartSeconds(range) {
  const now = Date.now() / 1000;

  switch (range) {
    case "1h":
      return now - (60 * 60);
    case "1d":
      return now - (24 * 60 * 60);
    case "1w":
      return now - (7 * 24 * 60 * 60);
    case "1m":
      return now - (30 * 24 * 60 * 60);
    case "1y":
      return now - (365 * 24 * 60 * 60);
    default:
      return now - (60 * 60);
  }
}

function computeEnergySummary(range) {
  const now = Math.floor(Date.now() / 1000);
  const USD_PER_KWH = 0.15;

  const integrateTelemetry = (startSec) => {
    const pts = db.prepare(`
      SELECT timestamp, total_power_w AS w
      FROM telemetry_history
      WHERE timestamp >= ?
      ORDER BY timestamp ASC
    `).all(startSec);
    let wh = 0;
    let activeSec = 0;
    for (let i = 1; i < pts.length; i++) {
      const dt = Math.max(0, Math.min(60, Number(pts[i].timestamp) - Number(pts[i - 1].timestamp)));
      const wPrev = Math.max(0, Number(pts[i - 1].w || 0));
      const wCurr = Math.max(0, Number(pts[i].w || 0));
      wh += ((wPrev + wCurr) / 2) * (dt / 3600);
      if (wPrev > 0.5 || wCurr > 0.5) activeSec += dt;
    }
    return { wh, activeSec };
  };

  const sumHourly = (startSec) => {
    refreshHourlyHistory();
    const rows = db.prepare(`
      SELECT hour_bucket, total_power_avg_w AS w
      FROM hourly_history
      WHERE hour_bucket >= ?
      ORDER BY hour_bucket ASC
    `).all(startSec);
    let wh = 0;
    let activeSec = 0;
    for (const r of rows) {
      const w = Math.max(0, Number(r.w || 0));
      wh += w; // 1 hour bucket * W = Wh
      if (w > 0.5) activeSec += 3600;
    }
    // Also include daily_history for days strictly before the oldest hourly_history row
    const minHourRow = db.prepare(`SELECT MIN(hour_bucket) AS minH FROM hourly_history`).get();
    const minHour = minHourRow?.minH ? Number(minHourRow.minH) : now;
    if (startSec < minHour) {
      refreshDailyHistory();
      const dRows = db.prepare(`
        SELECT day_date, total_power_avg_w AS w
        FROM daily_history
        WHERE CAST(strftime('%s', day_date || ' 00:00:00') AS INTEGER) >= ?
          AND CAST(strftime('%s', day_date || ' 00:00:00') AS INTEGER) < ?
      `).all(startSec, minHour);
      for (const d of dRows) {
        const w = Math.max(0, Number(d.w || 0));
        wh += w * 24;
        if (w > 0.5) activeSec += 24 * 3600;
      }
    }
    return { wh, activeSec };
  };

  let res;
  if (range === "1h") {
    res = integrateTelemetry(now - 3600);
  } else if (range === "1d") {
    const h1 = integrateTelemetry(now - 3600);
    const d1 = integrateTelemetry(now - 86400);
    const hSum = sumHourly(now - 86400);
    res = {
      wh: Math.max(h1.wh, d1.wh, hSum.wh),
      activeSec: Math.max(h1.activeSec, d1.activeSec)
    };
  } else if (range === "1w") {
    const d1 = computeEnergySummary("1d");
    const w1 = sumHourly(now - 7 * 86400);
    res = {
      wh: Math.max(d1.energyWh, w1.wh),
      activeSec: Math.max(d1.runTimeSec, w1.activeSec)
    };
  } else {
    const w1 = computeEnergySummary("1w");
    const m1 = sumHourly(now - 30 * 86400);
    res = {
      wh: Math.max(w1.energyWh, m1.wh),
      activeSec: Math.max(w1.runTimeSec, m1.activeSec)
    };
  }

  return {
    energyWh: res.wh,
    runTimeSec: res.activeSec,
    usdBill: (res.wh / 1000) * USD_PER_KWH
  };
}

app.get("/api/history/power", (req, res) => {
  try {
    const range = normalizeHistoryRange(req.query.range);
    const start = historyStartSeconds(range);

    let rows;

    if (range === "1h") {
      rows = db.prepare(`
        SELECT
          timestamp,
          lighting_power_w AS lightingPowerW,
          conveyor_power_w AS conveyorPowerW,
          total_power_w AS totalPowerW
        FROM telemetry_history
        WHERE timestamp >= ?
        ORDER BY timestamp ASC
      `).all(start);

      // If device is offline and last hour is empty, return the most recent 60 recorded points
      if (!rows.length) {
        rows = db.prepare(`
          SELECT
            timestamp,
            lighting_power_w AS lightingPowerW,
            conveyor_power_w AS conveyorPowerW,
            total_power_w AS totalPowerW
          FROM telemetry_history
          ORDER BY timestamp DESC
          LIMIT 60
        `).all().reverse();
      }
    } else if (range === "1d") {
      rows = db.prepare(`
        SELECT
          CAST(timestamp / 60 AS INTEGER) * 60 AS timestamp,
          AVG(lighting_power_w) AS lightingPowerW,
          AVG(conveyor_power_w) AS conveyorPowerW,
          AVG(total_power_w) AS totalPowerW
        FROM telemetry_history
        WHERE timestamp >= ?
        GROUP BY CAST(timestamp / 60 AS INTEGER)
        ORDER BY timestamp ASC
      `).all(start);

      if (rows.length < 2) {
        refreshHourlyHistory();
        rows = db.prepare(`
          SELECT
            hour_bucket AS timestamp,
            lighting_power_avg_w AS lightingPowerW,
            conveyor_power_avg_w AS conveyorPowerW,
            total_power_avg_w AS totalPowerW
          FROM hourly_history
          WHERE hour_bucket >= ?
          ORDER BY hour_bucket ASC
        `).all(start);
      }
    } else if (range === "1w") {
      refreshHourlyHistory();
      rows = db.prepare(`
        SELECT
          hour_bucket AS timestamp,
          lighting_power_avg_w AS lightingPowerW,
          conveyor_power_avg_w AS conveyorPowerW,
          total_power_avg_w AS totalPowerW
        FROM hourly_history
        WHERE hour_bucket >= ?
        ORDER BY hour_bucket ASC
      `).all(start);
    } else {
      refreshDailyHistory();
      rows = db.prepare(`
        SELECT
          CAST(strftime('%s', day_date || ' 00:00:00') AS INTEGER) AS timestamp,
          lighting_power_avg_w AS lightingPowerW,
          conveyor_power_avg_w AS conveyorPowerW,
          total_power_avg_w AS totalPowerW
        FROM daily_history
        WHERE day_date >= date('now', 'localtime', ?)
        ORDER BY day_date ASC
      `).all(range === "1m" ? "-30 days" : "-365 days");
    }

    const summary = computeEnergySummary(range);

    res.json({
      success: true,
      type: "power-history",
      range,
      summary,
      data: rows
    });
  } catch (error) {
    console.error("[HISTORY POWER ERROR]", error.message);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


app.get("/api/history/production", (req, res) => {
  try {
    const range = normalizeHistoryRange(req.query.range);
    const start = historyStartSeconds(range);

    let rows;

    if (range === "1h") {
      rows = db.prepare(`
        SELECT
          timestamp,
          product_count_total AS productionCount
        FROM telemetry_history
        WHERE timestamp >= ?
        ORDER BY timestamp ASC
      `).all(start);

      // If device is offline and last hour is empty, return the most recent 60 recorded points
      if (!rows.length) {
        rows = db.prepare(`
          SELECT
            timestamp,
            product_count_total AS productionCount
          FROM telemetry_history
          ORDER BY timestamp DESC
          LIMIT 60
        `).all().reverse();
      }
    } else if (range === "1d") {
      rows = db.prepare(`
        SELECT
          CAST(timestamp / 60 AS INTEGER) * 60 AS timestamp,
          MAX(product_count_total) AS productionCount
        FROM telemetry_history
        WHERE timestamp >= ?
        GROUP BY CAST(timestamp / 60 AS INTEGER)
        ORDER BY timestamp ASC
      `).all(start);

      if (rows.length < 2) {
        refreshHourlyHistory();
        rows = db.prepare(`
          SELECT
            hour_bucket AS timestamp,
            production_count_total AS productionCount
          FROM hourly_history
          WHERE hour_bucket >= ?
          ORDER BY hour_bucket ASC
        `).all(start);
      }
    } else if (range === "1w") {
      refreshHourlyHistory();
      rows = db.prepare(`
        SELECT
          hour_bucket AS timestamp,
          production_count_total AS productionCount
        FROM hourly_history
        WHERE hour_bucket >= ?
        ORDER BY hour_bucket ASC
      `).all(start);
    } else {
      refreshDailyHistory();
      rows = db.prepare(`
        SELECT
          CAST(strftime('%s', day_date || ' 00:00:00') AS INTEGER) AS timestamp,
          production_count_total AS productionCount
        FROM daily_history
        WHERE day_date >= date('now', 'localtime', ?)
        ORDER BY day_date ASC
      `).all(range === "1m" ? "-30 days" : "-365 days");
    }

    res.json({
      success: true,
      type: "production-history",
      range,
      data: rows
    });
  } catch (error) {
    console.error("[HISTORY PRODUCTION ERROR]", error.message);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


/* ============================================================
   BATCH MANAGEMENT (MES) & ANALYTICS APIs
   ============================================================ */

function getActiveBatch() {
  let batch = db.prepare("SELECT * FROM batch_management WHERE status IN ('RUNNING', 'PAUSED') ORDER BY id DESC LIMIT 1").get();
  if (!batch) {
    batch = db.prepare("SELECT * FROM batch_management ORDER BY id DESC LIMIT 1").get();
    if (!batch) {
      const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
      const startTime = new Date().toISOString();
      const info = db.prepare(`
        INSERT INTO batch_management (batch_id, product_name, target_units, start_total_count, current_output, status, start_time)
        VALUES (?, 'Standard Unit', 100, ?, 0, 'RUNNING', ?)
      `).run('BATCH-1001', liveLifetime, startTime);
      batch = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(info.lastInsertRowid);
    }
  }
  return batch;
}

function getBatchAnalytics(fromDate = null, toDate = null) {
  // Keep hourly & daily aggregates fresh for live/today accuracy
  refreshHourlyHistory();
  refreshDailyHistory();

  const todayLocal = new Date(Date.now() - new Date().getTimezoneOffset() * 60000).toISOString().slice(0, 10);
  const dateRe = /^\d{4}-\d{2}-\d{2}$/;
  let fDate = (fromDate && dateRe.test(fromDate)) ? fromDate : null;
  let tDate = (toDate && dateRe.test(toDate)) ? toDate : null;
  if (fDate && fDate > todayLocal) fDate = todayLocal;
  if (tDate && tDate > todayLocal) tDate = todayLocal;
  if (fDate && !tDate) tDate = fDate;
  if (!fDate && tDate) fDate = tDate;
  if (fDate && tDate && fDate > tDate) {
    const tmp = fDate;
    fDate = tDate;
    tDate = tmp;
  }
  const hasRange = Boolean(fDate && tDate);

  let hourly = [];
  try {
    if (hasRange && fDate !== tDate) {
      hourly = [];
    } else if (hasRange) {
      const startTs = Math.floor(new Date(fDate + 'T00:00:00').getTime() / 1000);
      const endTs = Math.floor(new Date(tDate + 'T23:59:59').getTime() / 1000);
      const priorHour = db.prepare(`
        SELECT hour_bucket, production_count_total
        FROM hourly_history
        WHERE hour_bucket < ?
        ORDER BY hour_bucket DESC
        LIMIT 1
      `).get(startTs);
      const rangeHours = db.prepare(`
        SELECT hour_bucket, production_count_total
        FROM hourly_history
        WHERE hour_bucket >= ? AND hour_bucket <= ?
        ORDER BY hour_bucket ASC
      `).all(startTs, endTs);

      const combined = priorHour ? [priorHour, ...rangeHours] : rangeHours;
      if (combined.length >= 2) {
        for (let i = 1; i < combined.length; i++) {
          const diff = Math.max(0, combined[i].production_count_total - combined[i-1].production_count_total);
          const d = new Date(combined[i].hour_bucket * 1000);
          const hourStr = d.getHours().toString().padStart(2, '0') + ':00';
          hourly.push({
            label: hourStr,
            timestamp: combined[i].hour_bucket,
            output: diff
          });
        }
      } else {
        const rawHourly = db.prepare(`
          SELECT CAST(timestamp / 3600 AS INTEGER) * 3600 AS hour_bucket,
                 MAX(product_count_total) - MIN(product_count_total) AS diff
          FROM telemetry_history
          WHERE timestamp >= ? AND timestamp <= ?
          GROUP BY CAST(timestamp / 3600 AS INTEGER)
          ORDER BY hour_bucket ASC
        `).all(startTs, endTs);
        hourly = rawHourly.map(r => {
          const d = new Date(r.hour_bucket * 1000);
          return {
            label: d.getHours().toString().padStart(2, '0') + ':00',
            timestamp: r.hour_bucket,
            output: Math.max(0, r.diff || 0)
          };
        });
      }
    } else {
      const hourlyRows = db.prepare(`
        SELECT hour_bucket, production_count_total
        FROM hourly_history
        ORDER BY hour_bucket DESC
        LIMIT 13
      `).all().reverse();

      if (hourlyRows.length >= 2) {
        for (let i = 1; i < hourlyRows.length; i++) {
          const diff = Math.max(0, hourlyRows[i].production_count_total - hourlyRows[i-1].production_count_total);
          const d = new Date(hourlyRows[i].hour_bucket * 1000);
          const hourStr = d.getHours().toString().padStart(2, '0') + ':00';
          hourly.push({
            label: hourStr,
            timestamp: hourlyRows[i].hour_bucket,
            output: diff
          });
        }
      } else {
        const rawHourly = db.prepare(`
          SELECT CAST(timestamp / 3600 AS INTEGER) * 3600 AS hour_bucket,
                 MAX(product_count_total) - MIN(product_count_total) AS diff
          FROM telemetry_history
          GROUP BY CAST(timestamp / 3600 AS INTEGER)
          ORDER BY hour_bucket DESC
          LIMIT 10
        `).all().reverse();
        hourly = rawHourly.map(r => {
          const d = new Date(r.hour_bucket * 1000);
          return {
            label: d.getHours().toString().padStart(2, '0') + ':00',
            timestamp: r.hour_bucket,
            output: Math.max(0, r.diff || 0)
          };
        });
      }
    }
  } catch (e) {
    console.error("[ANALYTICS] Hourly error:", e.message);
  }

  let daily = [];
  try {
    const monthsList = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
    let dailyRows = [];
    if (hasRange) {
      const priorDay = db.prepare(`
        SELECT day_date, production_count_total
        FROM daily_history
        WHERE day_date < ?
        ORDER BY day_date DESC
        LIMIT 1
      `).get(fDate);
      const rangeDays = db.prepare(`
        SELECT day_date, production_count_total
        FROM daily_history
        WHERE day_date >= ? AND day_date <= ?
        ORDER BY day_date ASC
      `).all(fDate, tDate);
      dailyRows = priorDay ? [priorDay, ...rangeDays] : rangeDays;
      if (!priorDay && dailyRows.length > 0) {
        const firstDay = dailyRows[0];
        const parts = (firstDay.day_date || '').split('-');
        const formattedDate = (parts.length === 3)
          ? (parts[2] + ' ' + (monthsList[parseInt(parts[1], 10) - 1] || parts[1]))
          : firstDay.day_date.slice(5);
        daily.push({
          date: firstDay.day_date,
          label: formattedDate,
          output: 0,
          totalCumulative: firstDay.production_count_total
        });
      }
    } else {
      dailyRows = db.prepare(`
        SELECT day_date, production_count_total
        FROM daily_history
        ORDER BY day_date DESC
        LIMIT 8
      `).all().reverse();
    }

    for (let i = 1; i < dailyRows.length; i++) {
      const diff = Math.max(0, dailyRows[i].production_count_total - dailyRows[i-1].production_count_total);
      const parts = (dailyRows[i].day_date || '').split('-');
      const formattedDate = (parts.length === 3)
        ? (parts[2] + ' ' + (monthsList[parseInt(parts[1], 10) - 1] || parts[1]))
        : dailyRows[i].day_date.slice(5);

      daily.push({
        date: dailyRows[i].day_date,
        label: formattedDate,
        output: diff,
        totalCumulative: dailyRows[i].production_count_total
      });
    }
  } catch (e) {
    console.error("[ANALYTICS] Daily error:", e.message);
  }

  let weekly = [];
  try {
    const monthsList = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
    if (hasRange && fDate !== tDate) {
      for (let i = 0; i < daily.length; i += 7) {
        const chunk = daily.slice(i, i + 7);
        const weekNum = Math.floor(i / 7) + 1;
        const first = chunk[0];
        const last = chunk[chunk.length - 1];
        const weekSum = chunk.reduce((s, d) => s + (Number(d.output) || 0), 0);
        const rangeLabel = (first.label === last.label)
          ? first.label
          : (first.label + ' - ' + last.label);
        weekly.push({
          isWeekSummary: true,
          weekNum,
          day: 'Week ' + weekNum,
          rangeLabel,
          daysCount: chunk.length,
          date: first.date,
          output: weekSum
        });
      }
    } else {
      const weekRows = daily.slice(-7);
      weekly = weekRows.map(d => {
        const parts = (d.date || '').split('-');
        const formattedDate = (parts.length === 3)
          ? (parts[2] + ' ' + (monthsList[parseInt(parts[1], 10) - 1] || parts[1]))
          : d.date;

        return {
          isWeekSummary: false,
          day: formattedDate,
          date: d.date,
          output: d.output
        };
      });
    }
  } catch (e) {
    console.error("[ANALYTICS] Weekly error:", e.message);
  }

  let monthly = [];
  try {
    if (hasRange) {
      const monthMap = new Map();
      for (const d of daily) {
        const mKey = (d.date || '').slice(0, 7);
        if (!mKey) continue;
        if (!monthMap.has(mKey)) {
          monthMap.set(mKey, { month: mKey, output: 0, endTotal: d.totalCumulative || 0, activeDays: 0 });
        }
        const entry = monthMap.get(mKey);
        entry.output += Number(d.output) || 0;
        entry.endTotal = d.totalCumulative || entry.endTotal;
        entry.activeDays += 1;
      }
      monthly = Array.from(monthMap.values());
    } else {
      const monthlyRows = db.prepare(`
        SELECT substr(day_date, 1, 7) AS month_str,
               MAX(production_count_total) - MIN(production_count_total) AS output,
               MAX(production_count_total) AS month_end_total,
               COUNT(DISTINCT day_date) AS active_days
        FROM daily_history
        GROUP BY substr(day_date, 1, 7)
        ORDER BY month_str DESC
        LIMIT 6
      `).all().reverse();

      monthly = monthlyRows.map(r => ({
        month: r.month_str,
        output: Math.max(0, r.output || 0),
        endTotal: r.month_end_total,
        activeDays: r.active_days
      }));
    }
  } catch (e) {
    console.error("[ANALYTICS] Monthly error:", e.message);
  }

  let batches = [];
  try {
    batches = hasRange
      ? db.prepare(`
          SELECT id, batch_id, product_name, target_units, start_total_count, current_output, status, start_time, end_time
          FROM batch_management
          WHERE date(start_time, 'localtime') >= ? AND date(start_time, 'localtime') <= ?
          ORDER BY id DESC
          LIMIT 50
        `).all(fDate, tDate)
      : db.prepare(`
          SELECT id, batch_id, product_name, target_units, start_total_count, current_output, status, start_time, end_time
          FROM batch_management
          ORDER BY id DESC
          LIMIT 6
        `).all();
  } catch (e) {
    console.error("[ANALYTICS] Batches error:", e.message);
  }

  const totalRangeOutput = daily.reduce((sum, d) => sum + (Number(d.output) || 0), 0);
  const daysCount = hasRange
    ? Math.max(1, Math.round((new Date(tDate + 'T00:00:00') - new Date(fDate + 'T00:00:00')) / 86400000) + 1)
    : 0;

  return {
    hourly,
    daily,
    weekly,
    monthly,
    batches,
    filter: hasRange ? {
      from: fDate,
      to: tDate,
      daysCount,
      isSingleDay: fDate === tDate,
      totalOutput: totalRangeOutput
    } : null
  };
}

app.get("/api/batch/active", async (req, res) => {
  try {
    const batch = getActiveBatch();
    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const conveyorOn = Boolean(deviceState.actuators?.conveyor);

    let output = batch.current_output || 0;
    if (batch.status === "RUNNING" && liveLifetime >= batch.start_total_count) {
      output = Math.max(output, liveLifetime - batch.start_total_count);
      if (output !== batch.current_output) {
        db.prepare("UPDATE batch_management SET current_output = ? WHERE id = ?").run(output, batch.id);
      }
    }

    const target = Number(batch.target_units) || 100;

    // Check if target reached while running -> auto stop conveyor
    if (batch.status === "RUNNING" && target > 0 && output >= target) {
      batch.status = "COMPLETED";
      db.prepare("UPDATE batch_management SET status = 'COMPLETED', current_output = ?, end_time = ? WHERE id = ?").run(output, new Date().toISOString(), batch.id);
      if (typeof setConveyorState === "function") {
        setConveyorState(false);
      }
    }

    const progressPct = Math.min(100, Math.round((output / target) * 100));
    const remainingUnits = Math.max(0, target - output);

    res.json({
      success: true,
      conveyorOn,
      batch: {
        ...batch,
        current_output: output,
        progressPct,
        remainingUnits
      },
      sensors: {
        productCount: output,
        productCountTotal: liveLifetime,
        conveyorPowerW: (deviceState.sensors?.conveyorPowerW !== null && deviceState.sensors?.conveyorPowerW !== undefined && !Number.isNaN(Number(deviceState.sensors?.conveyorPowerW))) ? Number(deviceState.sensors?.conveyorPowerW).toFixed(2) : '0.00'
      }
    });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post(["/api/batch/new", "/api/batch/next"], async (req, res) => {
  try {
    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const nowIso = new Date().toISOString();

    const active = db.prepare("SELECT * FROM batch_management WHERE status IN ('RUNNING', 'PAUSED') ORDER BY id DESC LIMIT 1").get();
    if (active) {
      const finalOutput = Math.max(active.current_output || 0, liveLifetime - active.start_total_count);
      const isMet = (Number(active.target_units) > 0 && finalOutput >= Number(active.target_units));
      const endStatus = isMet ? 'COMPLETED' : 'INCOMPLETE';
      db.prepare("UPDATE batch_management SET status = ?, end_time = ?, current_output = ? WHERE id = ?").run(endStatus, nowIso, finalOutput, active.id);
    }

    const countRow = db.prepare("SELECT COUNT(*) AS c FROM batch_management").get();
    const nextNum = 1000 + (countRow.c + 1);
    const batchId = (req.body && req.body.batchId) ? req.body.batchId : `BATCH-${nextNum}`;
    const targetUnits = (req.body && Number(req.body.targetUnits) > 0) ? Number(req.body.targetUnits) : 100;
    const productName = (req.body && req.body.productName) ? req.body.productName : "Standard Unit";

    const info = db.prepare(`
      INSERT INTO batch_management (batch_id, product_name, target_units, start_total_count, current_output, status, start_time)
      VALUES (?, ?, ?, ?, 0, 'RUNNING', ?)
    `).run(batchId, productName, targetUnits, liveLifetime, nowIso);

    // Auto-start conveyor for new batch
    if (typeof setConveyorState === "function") {
      await setConveyorState(true);
    }

    const newBatch = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(info.lastInsertRowid);
    return res.json({ success: true, message: `New Batch ${batchId} initialized with target ${targetUnits} pcs. Conveyor started.`, batch: newBatch });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/batch/pause", async (req, res) => {
  try {
    const active = db.prepare("SELECT * FROM batch_management WHERE status = 'RUNNING' ORDER BY id DESC LIMIT 1").get();
    if (!active) {
      return res.status(400).json({ success: false, error: "No active running batch found to pause" });
    }
    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const currentOutput = Math.max(active.current_output || 0, liveLifetime - active.start_total_count);
    db.prepare("UPDATE batch_management SET status = 'PAUSED', current_output = ? WHERE id = ?").run(currentOutput, active.id);

    // Auto-stop conveyor when paused
    if (typeof setConveyorState === "function") {
      await setConveyorState(false);
    }

    const updated = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(active.id);
    return res.json({ success: true, message: "Batch paused, conveyor stopped", batch: updated });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/batch/resume", async (req, res) => {
  try {
    let active = db.prepare("SELECT * FROM batch_management WHERE status IN ('PAUSED', 'RUNNING') ORDER BY id DESC LIMIT 1").get();
    if (!active) {
      active = db.prepare("SELECT * FROM batch_management ORDER BY id DESC LIMIT 1").get();
    }
    if (!active) {
      return res.status(400).json({ success: false, error: "No batch found to resume" });
    }
    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const currentOut = Number(active.current_output) || 0;
    const adjustedStart = liveLifetime - currentOut;
    let target = Number(active.target_units) || 100;

    // If batch was already completed or target reached, extend target by 50 pcs so production can continue
    if (active.status === 'COMPLETED' || currentOut >= target) {
      target = Math.max(target + 50, currentOut + 50);
    }

    db.prepare("UPDATE batch_management SET status = 'RUNNING', target_units = ?, start_total_count = ?, end_time = NULL WHERE id = ?").run(target, adjustedStart, active.id);

    // Auto-resume conveyor
    if (typeof setConveyorState === "function") {
      await setConveyorState(true);
    }

    const updated = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(active.id);
    return res.json({ success: true, message: "Batch resumed, conveyor started", batch: updated });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/batch/complete", async (req, res) => {
  try {
    const active = db.prepare("SELECT * FROM batch_management WHERE status IN ('RUNNING', 'PAUSED') ORDER BY id DESC LIMIT 1").get();
    if (!active) {
      return res.status(400).json({ success: false, error: "No active batch found to complete" });
    }
    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const finalOutput = Math.max(active.current_output || 0, liveLifetime - active.start_total_count);
    const endTime = new Date().toISOString();
    const isMet = (Number(active.target_units) > 0 && finalOutput >= Number(active.target_units));
    const endStatus = isMet ? 'COMPLETED' : 'INCOMPLETE';
    db.prepare("UPDATE batch_management SET status = ?, end_time = ?, current_output = ? WHERE id = ?").run(endStatus, endTime, finalOutput, active.id);

    // Auto-stop conveyor
    if (typeof setConveyorState === "function") {
      await setConveyorState(false);
    }

    const updated = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(active.id);
    return res.json({ success: true, message: "Batch completed successfully, conveyor stopped", batch: updated });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/batch/extend", async (req, res) => {
  try {
    let active = db.prepare("SELECT * FROM batch_management ORDER BY id DESC LIMIT 1").get();
    if (!active) {
      return res.status(400).json({ success: false, error: "No batch found" });
    }
    const addUnits = Number(req.body && req.body.addUnits) || 0;
    let newTarget = Number(req.body && req.body.targetUnits) || 0;
    if (newTarget <= 0 && addUnits > 0) {
      newTarget = (Number(active.target_units) || 0) + addUnits;
    }
    if (newTarget <= 0) {
      newTarget = (Number(active.target_units) || 100) + 50;
    }

    const liveLifetime = Number(deviceState.sensors?.productCountTotal) || 0;
    const currentOut = Number(active.current_output) || 0;
    const adjustedStart = liveLifetime - currentOut;

    // Update target, synchronize start_total_count and resume running
    db.prepare("UPDATE batch_management SET target_units = ?, status = 'RUNNING', start_total_count = ?, end_time = NULL WHERE id = ?").run(newTarget, adjustedStart, active.id);

    // Auto-start conveyor for additional pcs
    if (typeof setConveyorState === "function") {
      await setConveyorState(true);
    }

    const updated = db.prepare("SELECT * FROM batch_management WHERE id = ?").get(active.id);
    return res.json({ success: true, message: `Batch target extended to ${newTarget} pcs. Conveyor running.`, batch: updated });
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.get("/api/batch/analytics", (req, res) => {
  try {
    const fromDate = typeof req.query.from === "string" ? req.query.from.trim() : null;
    const toDate = typeof req.query.to === "string" ? req.query.to.trim() : null;
    const analytics = getBatchAnalytics(fromDate, toDate);
    res.json({
      success: true,
      analytics
    });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});


/* ============================================================
   MONITORING APIs
   ============================================================ */

app.get("/api/monitor/all", (req, res) => {
  monitorResponse(res, "all", deviceState);
});


app.get("/api/monitor/temperature", (req, res) => {
  monitorResponse(res, "temperature", {
    temperatureC:
      deviceState.sensors?.temperatureC ?? null
  });
});


app.get("/api/monitor/cooling-tower-1", (req, res) => {
  monitorResponse(res, "cooling-tower-1", {
    temperatureC:
      deviceState.sensors?.coolingTower1TempC ?? null,

    humidity:
      deviceState.sensors?.coolingTower1Humidity ?? null
  });
});


app.get("/api/monitor/cooling-tower-2", (req, res) => {
  monitorResponse(res, "cooling-tower-2", {
    temperatureC:
      deviceState.sensors?.coolingTower2TempC ?? null,

    humidity:
      deviceState.sensors?.coolingTower2Humidity ?? null
  });
});


app.get("/api/monitor/lighting-power", (req, res) => {
  monitorResponse(res, "lighting-power", {
    powerW:
      deviceState.sensors?.lightingPowerW ?? null
  });
});


app.get("/api/monitor/conveyor-power", (req, res) => {
  monitorResponse(res, "conveyor-power", {
    powerW:
      deviceState.sensors?.conveyorPowerW ?? null
  });
});


app.get("/api/monitor/power", (req, res) => {
  monitorResponse(res, "power", {
    lightingPowerW:
      deviceState.sensors?.lightingPowerW ?? null,

    conveyorPowerW:
      deviceState.sensors?.conveyorPowerW ?? null,

    totalPowerW:
      deviceState.sensors?.powerW ?? null
  });
});


app.get("/api/monitor/product-count", (req, res) => {
  monitorResponse(res, "product-count", {
    productCount:
      deviceState.sensors?.productCount ?? null,

    productCountTotal:
      deviceState.sensors?.productCountTotal ?? null
  });
});


/* ---------- Laser ---------- */

app.get("/api/monitor/laser/1", (req, res) => {
  monitorResponse(res, "laser-1", {
    zone1:
      deviceState.laserZones?.zone1 ?? null
  });
});


app.get("/api/monitor/laser/2", (req, res) => {
  monitorResponse(res, "laser-2", {
    zone2:
      deviceState.laserZones?.zone2 ?? null
  });
});


app.get("/api/monitor/laser/3", (req, res) => {
  monitorResponse(res, "laser-3", {
    zone3:
      deviceState.laserZones?.zone3 ?? null
  });
});


app.get("/api/monitor/laser/4", (req, res) => {
  monitorResponse(res, "laser-4", {
    zone4:
      deviceState.laserZones?.zone4 ?? null
  });
});


/* ---------- Person ---------- */

app.get("/api/monitor/person1", (req, res) => {
  monitorResponse(res, "person1", {
    angle:
      deviceState.servos?.person1Angle ?? null
  });
});


app.get("/api/monitor/person2", (req, res) => {
  monitorResponse(res, "person2", {
    angle:
      deviceState.servos?.person2Angle ?? null
  });
});


/* ---------- Camera ---------- */

app.get("/api/monitor/camera", (req, res) => {
  monitorResponse(res, "camera", {
    recording:
      Boolean(deviceState.camera?.recording),

    zone:
      deviceState.camera?.zone ?? 0
  });
});


/* ---------- Actuators ---------- */

app.get("/api/monitor/actuators", (req, res) => {
  monitorResponse(
    res,
    "actuators",
    deviceState.actuators
  );
});


/* ---------- System ---------- */

app.get("/api/monitor/system", (req, res) => {
  monitorResponse(res, "system", {
    ...deviceState.system,

    online:
      Boolean(deviceState.online),

    network: {
      rssi:
        deviceState.network?.rssi ?? null,

      wifiConnected:
        deviceState.network?.wifiConnected ?? null
    }
  });
});


/* ============================================================
   DT IFRAME DISPLAY ROUTES
   ============================================================ */

function iframeDisplayPage(arg1, arg2, arg3, arg4) {
  let title, valueExpression, unit, theme, icon, type, metricLabel, rowLabel, controlBase;

  if (typeof arg1 === "object" && arg1 !== null) {
    title = arg1.title || "Display";
    valueExpression = arg1.valueExpression || "''";
    unit = arg1.unit || "";
    theme = arg1.theme || "emerald";
    icon = arg1.icon || "📊";
    type = arg1.type || "sensor";
    metricLabel = arg1.metricLabel || title;
    rowLabel = arg1.rowLabel || title;
    controlBase = arg1.controlBase || "";
  } else {
    title = arg1 || "Display";
    valueExpression = arg2 || "''";
    unit = arg3 || "";
    const options = typeof arg4 === "object" && arg4 !== null ? arg4 : {};
    const isLaser = arg4 === true || options.isLaserStatus;
    theme = options.theme || (isLaser ? "laser" : "emerald");
    icon = options.icon || (isLaser ? "🚨" : "📊");
    type = options.type || (isLaser ? "laser" : "sensor");
    metricLabel = options.metricLabel || title;
    rowLabel = options.rowLabel || title;
    controlBase = options.controlBase || "";
  }

  let bodyHtml = "";
  if (type === "sensor") {
    bodyHtml = `
      <div class="sensor-box">
        <div class="sensor-label">${metricLabel}</div>
        <div class="sensor-value-row">
          <span class="sensor-value" id="display-val">--</span>
          <span class="sensor-unit">${unit}</span>
        </div>
      </div>`;
  } else if (type === "switch") {
    bodyHtml = controlBase
      ? `
      <div class="control-row">
        <div class="btn-group">
          <button class="state-btn btn-on" id="btn-on" onclick="triggerSwitch('on')">ON</button>
          <button class="state-btn btn-off" id="btn-off" onclick="triggerSwitch('off')">OFF</button>
        </div>
      </div>`
      : `
      <div class="control-row">
        <div class="btn-group">
          <span class="state-btn btn-on" id="btn-on">ON</span>
          <span class="state-btn btn-off" id="btn-off">OFF</span>
        </div>
      </div>`;
  } else if (type === "laser") {
    bodyHtml = `
      <div class="control-row">
        <div class="btn-group">
          <span class="laser-pill safe" id="laser-pill">SAFE</span>
        </div>
      </div>`;
  } else if (type === "servo") {
    const isP2 = title.includes("2");
    const personNum = isP2 ? 2 : 1;
    bodyHtml = `
      <div class="control-row">
        <div class="btn-group">
          <button class="state-btn btn-home" id="btn-home" onclick="triggerServo(${personNum}, 'home')">HOME</button>
          <button class="state-btn btn-move" id="btn-move" onclick="triggerServo(${personNum}, 'move')">MOVED</button>
        </div>
      </div>`;
  } else if (type === "camera") {
    bodyHtml = `
      <div class="control-row">
        <div class="btn-group">
          <span class="state-btn btn-rec" id="btn-rec">REC</span>
          <span class="state-btn btn-idle" id="btn-idle">IDLE</span>
        </div>
      </div>`;
  }

  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>${title}</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      padding: 6px;
      display: inline-flex;
    }

    /* Glassmorphic Compact Card (Cupola 360 Style) */
    .card {
      width: 330px;
      border-radius: 18px;
      padding: 13px 15px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      display: flex;
      flex-direction: column;
      gap: 10px;
      user-select: none;
      transition: transform 0.2s ease, box-shadow 0.2s ease, background 0.3s ease, border-color 0.3s ease;
    }

    /* 1. Emerald (Vibrant Mint / Emerald Green) */
    .theme-emerald {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(52, 211, 153, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(16, 185, 129, 0.22);
    }
    .theme-emerald .sensor-label { color: #a7f3d0; }
    .theme-emerald .sensor-unit { color: #6ee7b7; }

    /* 2. Amber / Hot Flame Orange (Switchyard Temp) */
    .theme-amber {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(251, 146, 60, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(249, 115, 22, 0.22);
    }
    .theme-amber .sensor-label { color: #fed7aa; }
    .theme-amber .sensor-unit { color: #fdba74; }

    /* 3. Teal / Electric Cyan (Cooling Tower 1) -> Re-mapped to Warm Amber/Gold */
    .theme-teal {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(255, 190, 11, 0.65);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(255, 190, 11, 0.35);
    }
    .theme-teal .sensor-label { color: #fde047; }
    .theme-teal .sensor-unit { color: #fef08a; }

    /* 4. Gold / Sunburst Golden Yellow (Lighting & Power) */
    .theme-gold {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(253, 224, 71, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(234, 179, 8, 0.22);
    }
    .theme-gold .sensor-label { color: #fef08a; }
    .theme-gold .sensor-unit { color: #fde047; }

    /* 5. Rose / Ruby Crimson (Industrial Heater) */
    .theme-rose, .theme-coral {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(251, 113, 133, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(225, 29, 72, 0.22);
    }
    .theme-rose .sensor-label, .theme-coral .sensor-label { color: #fecdd3; }
    .theme-rose .sensor-unit, .theme-coral .sensor-unit { color: #fda4af; }

    /* 6. Indigo / Electric Purple (Conveyor System) */
    .theme-indigo {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(192, 132, 252, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(147, 51, 234, 0.22);
    }
    .theme-indigo .sensor-label { color: #e9d5ff; }
    .theme-indigo .sensor-unit { color: #c084fc; }

    /* 7. Blue / Deep Indigo Navy -> Re-mapped to Flame Orange */
    .theme-blue {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(255, 119, 0, 0.65);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(255, 119, 0, 0.35);
    }
    .theme-blue .sensor-label { color: #fed7aa; }
    .theme-blue .sensor-unit { color: #ffbe0b; }

    /* 8. Slate / Gunmetal Platinum (Security Camera) */
    .theme-slate {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(203, 213, 225, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(148, 163, 184, 0.22);
    }
    .theme-slate .sensor-label { color: #cbd5e1; }
    .theme-slate .sensor-unit { color: #94a3b8; }

    /* 9. Lime / Electric Spring Green */
    .theme-lime {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(190, 242, 100, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(132, 204, 22, 0.22);
    }
    .theme-lime .sensor-label { color: #d9f99d; }
    .theme-lime .sensor-unit { color: #bef264; }

    /* 10. Cyan / Royal Deep Blue (Cooling Tower 2) -> Re-mapped to Flame Orange */
    .theme-cyan {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(255, 119, 0, 0.65);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(255, 119, 0, 0.35);
    }
    .theme-cyan .sensor-label { color: #fed7aa; }
    .theme-cyan .sensor-unit { color: #ffbe0b; }

    /* 11. Violet / Purple */
    .theme-violet {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(216, 180, 254, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(168, 85, 247, 0.22);
    }
    .theme-violet .sensor-label { color: #ddd6fe; }
    .theme-violet .sensor-unit { color: #c4b5fd; }

    /* 12. Crimson / Blood Red */
    .theme-crimson {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(248, 113, 113, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(220, 38, 38, 0.22);
    }
    .theme-crimson .sensor-label { color: #fecdd3; }
    .theme-crimson .sensor-unit { color: #fda4af; }

    /* 13. Copper / Warm Bronze */
    .theme-copper {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(251, 191, 36, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(217, 119, 6, 0.22);
    }
    .theme-copper .sensor-label { color: #fde68a; }
    .theme-copper .sensor-unit { color: #fbbf24; }

    /* 15. Fuchsia / Hot Magenta Pink (Person 2 Servo) */
    .theme-fuchsia {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(244, 114, 182, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(236, 72, 153, 0.22);
    }
    .theme-fuchsia .sensor-label { color: #fbcfe8; }
    .theme-fuchsia .sensor-unit { color: #f472b6; }

    /* 16. Laser Hazard State */
    .theme-laser-safe {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(239, 68, 68, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(239, 68, 68, 0.22);
    }
    .theme-laser-intrusion {
      background: rgba(185, 28, 28, 0.28);
      border: 1.5px solid #fca5a5;
      box-shadow: 0 0 30px rgba(239, 68, 68, 0.70), inset 0 0 20px rgba(239, 68, 68, 0.35);
      animation: alert-border-pulse 0.8s infinite alternate;
    }
    @keyframes alert-border-pulse {
      0% { box-shadow: 0 0 15px rgba(239, 68, 68, 0.4), inset 0 0 15px rgba(239, 68, 68, 0.2); }
      100% { box-shadow: 0 0 30px rgba(239, 68, 68, 0.8), inset 0 0 30px rgba(239, 68, 68, 0.5); }
    }

    /* Card Header (Hidden - No top icon) */
    .card-header {
      display: none !important;
    }

    /* Sensor Box */
    .sensor-box {
      background: rgba(0, 0, 0, 0.40);
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.08);
      padding: 6px 8px;
      display: flex;
      flex-direction: column;
      gap: 3px;
    }
    .sensor-label {
      font-size: 22px;
      font-weight: 800;
      letter-spacing: 0.04em;
      display: flex;
      align-items: center;
      text-transform: uppercase;
      text-shadow: 0 2px 4px rgba(0, 0, 0, 0.95);
    }
    .sensor-value-row {
      display: flex;
      align-items: baseline;
      gap: 5px;
      margin-top: 2px;
    }
    .sensor-value {
      font-size: 34px;
      font-weight: 800;
      color: #ffffff;
      letter-spacing: -0.02em;
      line-height: 1.1;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.8), 0 0 12px rgba(255, 255, 255, 0.25);
    }
    .sensor-unit {
      font-size: 20px;
      font-weight: 800;
    }

    /* Control / Actuator Row */
    .control-row {
      display: flex;
      align-items: center;
      justify-content: center;
      background: rgba(0, 0, 0, 0.18);
      border: 1px solid rgba(255, 255, 255, 0.12);
      border-radius: 10px;
      padding: 6px 8px;
    }
    .control-name {
      display: none !important;
    }
    .btn-group {
      display: flex;
      gap: 8px;
      align-items: center;
      width: 100%;
    }
    .state-btn {
      flex: 1;
      font-size: 17px;
      font-weight: 800;
      padding: 8px 14px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.25);
      color: rgba(255, 255, 255, 0.85);
      background: rgba(0, 0, 0, 0.22);
      transition: all 0.2s ease;
      line-height: 1.2;
      text-align: center;
      cursor: pointer;
    }
    .state-btn.active-on {
      background: #10b981;
      color: #ffffff;
      border-color: #34d399;
      box-shadow: 0 0 14px rgba(16, 185, 129, 0.6);
    }
    .state-btn.active-off {
      background: #dc2626;
      color: #ffffff;
      border-color: #f87171;
      box-shadow: 0 0 14px rgba(220, 38, 38, 0.6);
    }
    .state-btn.active-home {
      background: linear-gradient(135deg, #ff7700, #ea580c);
      color: #ffffff;
      border-color: #fed7aa;
      box-shadow: 0 0 16px rgba(255, 119, 0, 0.6);
    }
    .state-btn.active-move {
      background: linear-gradient(135deg, #ffbe0b, #f59e0b);
      color: #000000;
      font-weight: 900;
      border-color: #fde047;
      box-shadow: 0 0 16px rgba(255, 190, 11, 0.6);
    }
    .state-btn.active-rec {
      background: #dc2626;
      color: #ffffff;
      border-color: #f87171;
      box-shadow: 0 0 14px rgba(220, 38, 38, 0.8);
      animation: alert-pulse 1s infinite alternate;
    }
    .state-btn.active-idle {
      background: #475569;
      color: #ffffff;
      border-color: #94a3b8;
    }

    /* Laser status pill */
    .laser-pill {
      font-size: 13px;
      font-weight: 800;
      padding: 6px 14px;
      border-radius: 8px;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      transition: all 0.25s ease;
    }
    .laser-pill.safe {
      background: #10b981;
      color: #ffffff;
      border: 1px solid #34d399;
      box-shadow: 0 0 12px rgba(16, 185, 129, 0.5);
    }
    .laser-pill.intrusion {
      background: #dc2626;
      color: #ffffff;
      border: 1px solid #f87171;
      box-shadow: 0 0 16px rgba(220, 38, 38, 0.8);
      animation: alert-pulse 0.9s infinite alternate;
    }
    @keyframes alert-pulse {
      0% { opacity: 0.75; transform: scale(0.98); }
      100% { opacity: 1; transform: scale(1.02); }
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card theme-${theme}" id="card">
      ${bodyHtml}
    </div>
  </div>

  <script>
    async function updateDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const state = data.state;
        let value = ${valueExpression};
        if (value === undefined || value === null || Number.isNaN(value)) {
          value = 'N/A';
        }

        const type = '${type}';
        const cardEl = document.getElementById('card');
        const urlParams = new URLSearchParams(window.location.search);
        const customTheme = urlParams.get('theme');

        if (type === 'sensor') {
          const valEl = document.getElementById('display-val');
          if (valEl) valEl.textContent = value;
          if (customTheme) cardEl.className = 'card theme-' + customTheme;
        } else if (type === 'switch') {
          const strVal = String(value).trim().toUpperCase();
          const isOn = strVal === 'ON' || strVal === 'TRUE' || strVal === '1';
          const btnOn = document.getElementById('btn-on');
          const btnOff = document.getElementById('btn-off');
          if (btnOn && btnOff) {
            btnOn.className = 'state-btn btn-on' + (isOn ? ' active-on' : '');
            btnOff.className = 'state-btn btn-off' + (!isOn ? ' active-off' : '');
          }
          if (customTheme) cardEl.className = 'card theme-' + customTheme;
        } else if (type === 'laser') {
          const normalized = String(value).trim().toUpperCase();
          const pill = document.getElementById('laser-pill');
          if (pill) {
            pill.textContent = normalized;
            if (normalized === 'SAFE') {
              pill.className = 'laser-pill safe';
              cardEl.className = 'card ' + (customTheme ? ('theme-' + customTheme) : 'theme-laser-safe');
            } else if (normalized === 'INTRUSION') {
              pill.className = 'laser-pill intrusion';
              cardEl.className = 'card ' + (customTheme ? ('theme-' + customTheme) : 'theme-laser-intrusion');
            } else {
              pill.className = 'laser-pill';
              pill.style.background = '#f59e0b';
              pill.style.color = '#fff';
            }
          }
        } else if (type === 'servo') {
          const strVal = String(value).trim().toUpperCase();
          const isHome = strVal === 'HOME' || strVal === '180' || strVal === '0';
          const btnHome = document.getElementById('btn-home');
          const btnMove = document.getElementById('btn-move');
          if (btnHome && btnMove) {
            btnHome.className = 'state-btn btn-home' + (isHome ? ' active-home' : '');
            btnMove.className = 'state-btn btn-move' + (!isHome ? ' active-move' : '');
          }
          if (customTheme) cardEl.className = 'card theme-' + customTheme;
        } else if (type === 'camera') {
          const strVal = String(value).trim().toUpperCase();
          const isRec = strVal === 'RECORDING' || strVal === 'REC' || strVal === 'TRUE';
          const btnRec = document.getElementById('btn-rec');
          const btnIdle = document.getElementById('btn-idle');
          if (btnRec && btnIdle) {
            btnRec.className = 'state-btn btn-rec' + (isRec ? ' active-rec' : '');
            btnIdle.className = 'state-btn btn-idle' + (!isRec ? ' active-idle' : '');
          }
          if (customTheme) cardEl.className = 'card theme-' + customTheme;
        }
      } catch (err) {
        console.error('Update error:', err);
      }
    }

    async function triggerSwitch(action) {
      const controlBase = ${JSON.stringify(controlBase)};
      if (!controlBase) return;
      const endpoint = controlBase + '/' + action;
      const btnOn = document.getElementById('btn-on');
      const btnOff = document.getElementById('btn-off');
      const isOn = action === 'on';
      if (btnOn && btnOff) {
        btnOn.className = 'state-btn btn-on' + (isOn ? ' active-on' : '');
        btnOff.className = 'state-btn btn-off' + (!isOn ? ' active-off' : '');
      }
      try {
        await fetch(endpoint, { method: 'POST' });
        setTimeout(updateDisplay, 400);
      } catch (err) {
        console.error('Trigger switch error:', err);
      }
    }

    async function triggerServo(personNum, action) {
      const endpoint = '/api/control/person' + personNum + '/' + action;
      const btnHome = document.getElementById('btn-home');
      const btnMove = document.getElementById('btn-move');
      if (btnHome && btnMove) {
        if (action === 'home') {
          btnHome.className = 'state-btn btn-home active-home';
          btnMove.className = 'state-btn btn-move';
        } else {
          btnMove.className = 'state-btn btn-move active-move';
          btnHome.className = 'state-btn btn-home';
        }
      }
      try {
        await fetch(endpoint, { method: 'POST' });
        setTimeout(updateDisplay, 400);
      } catch (err) {
        console.error('Trigger servo error:', err);
      }
    }

    updateDisplay();
    setInterval(updateDisplay, 2000);
  </script>
</body>
</html>`;
}


/* ============================================================
   INDIVIDUAL DISPLAY ROUTES (Glassmorphic Industrial Cards)
   ============================================================ */

/* ---------- 1. Switchyard Temperature ---------- */
app.get("/display/switchyard-temp", (req, res) => {
  res.send(
    iframeDisplayPage({
      title: "Switchyard Temp",
      valueExpression: `Number(state.sensors?.temperatureC).toFixed(1)`,
      unit: " °C",
      theme: req.query.theme || "amber",
      icon: "🌡️",
      type: "sensor",
      metricLabel: "TEMPERATURE"
    })
  );
});

/* ============================================================
   COOLING TOWER UNIFIED CARD (Temp + Humidity + Mist ON/OFF)
   ============================================================ */
function coolingTowerDisplayPage(towerNum, customTheme) {
  const isTower2 = Number(towerNum) === 2;
  const bg = "linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%)";
  // Bright non-blue neon colors: Amber / Warm Gold for Tower 1, Flame Orange for Tower 2
  const border = isTower2 ? "1.5px solid rgba(255, 119, 0, 0.65)" : "1.5px solid rgba(255, 190, 11, 0.65)";
  const shadowGlow = isTower2 ? "rgba(255, 119, 0, 0.35)" : "rgba(255, 190, 11, 0.35)";
  const textShadowGlow = isTower2 ? "rgba(255, 119, 0, 0.5)" : "rgba(255, 190, 11, 0.5)";
  const titleColor = isTower2 ? "#fff7ed" : "#fefce8";
  const labelColor = isTower2 ? "#ff9e00" : "#ffbe0b";
  const unitColor = isTower2 ? "#fed7aa" : "#fde047";
  const badgeColor = isTower2 ? "#fed7aa" : "#fde047";
  const icon = isTower2 ? "❄️" : "💧";

  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Cooling Tower ${towerNum}</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      padding: 6px;
      display: inline-flex;
    }

    .card {
      width: max-content;
      min-width: 340px;
      border-radius: 18px;
      padding: 14px 16px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      background: ${bg};
      border: ${border};
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px ${shadowGlow};
      display: flex;
      flex-direction: column;
      gap: 10px;
      user-select: none;
      transition: transform 0.2s ease, box-shadow 0.2s ease;
    }

    .card-header {
      display: none !important;
    }
    .badge-status {
      display: none !important;
    }

    .sensor-grid {
      display: grid;
      grid-template-columns: auto auto;
      gap: 8px;
    }
    .sensor-box {
      background: rgba(0, 0, 0, 0.40);
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.08);
      padding: 6px 8px;
      display: flex;
      flex-direction: column;
      gap: 3px;
    }
    .sensor-label {
      font-size: 22px;
      font-weight: 800;
      color: ${labelColor};
      letter-spacing: 0.04em;
      text-transform: uppercase;
      text-shadow: 0 2px 4px rgba(0, 0, 0, 0.95);
    }
    .sensor-value-row {
      display: flex;
      align-items: baseline;
      gap: 4px;
      margin-top: 2px;
    }
    .sensor-value {
      font-size: 32px;
      font-weight: 800;
      color: #ffffff;
      letter-spacing: -0.02em;
      line-height: 1.1;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.8), 0 0 10px ${textShadowGlow};
    }
    .sensor-unit {
      font-size: 20px;
      font-weight: 800;
      color: ${unitColor};
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.9);
    }

    .controls-section {
      display: flex;
      flex-direction: column;
      gap: 8px;
      border-top: 1px solid rgba(255, 255, 255, 0.10);
      padding-top: 8px;
    }
    .control-row {
      display: flex;
      align-items: center;
      justify-content: center;
      background: rgba(0, 0, 0, 0.18);
      border: 1px solid rgba(255, 255, 255, 0.12);
      border-radius: 10px;
      padding: 6px 8px;
    }
    .control-name {
      display: none !important;
    }
    .btn-group {
      display: flex;
      gap: 8px;
      align-items: center;
      width: 100%;
    }
    .state-btn {
      flex: 1;
      font-size: 17px;
      font-weight: 800;
      padding: 8px 14px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.25);
      color: rgba(255, 255, 255, 0.85);
      background: rgba(0, 0, 0, 0.22);
      cursor: pointer;
      transition: all 0.2s ease;
      line-height: 1.2;
      user-select: none;
      text-align: center;
    }
    .state-btn:active {
      transform: scale(0.96);
    }
    .state-btn.active-on {
      background: #10b981;
      color: #ffffff;
      border-color: #34d399;
      box-shadow: 0 0 14px rgba(16, 185, 129, 0.6);
    }
    .state-btn.active-off {
      background: #dc2626;
      color: #ffffff;
      border-color: #f87171;
      box-shadow: 0 0 14px rgba(220, 38, 38, 0.6);
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card" id="card">
      <div class="sensor-grid">
        <div class="sensor-box">
          <span class="sensor-label">Temperature</span>
          <div class="sensor-value-row">
            <span class="sensor-value" id="val-temp">--</span>
            <span class="sensor-unit">°C</span>
          </div>
        </div>

        <div class="sensor-box">
          <span class="sensor-label">Humidity</span>
          <div class="sensor-value-row">
            <span class="sensor-value" id="val-hum">--</span>
            <span class="sensor-unit">%</span>
          </div>
        </div>
      </div>

      <div class="controls-section">
        <div class="control-row">
          <div class="btn-group">
            <button class="state-btn" id="btn-on" onclick="setMist(true)">ON</button>
            <button class="state-btn" id="btn-off" onclick="setMist(false)">OFF</button>
          </div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const towerNum = ${towerNum};
    const tempEl = document.getElementById('val-temp');
    const humEl = document.getElementById('val-hum');
    const btnOn = document.getElementById('btn-on');
    const btnOff = document.getElementById('btn-off');

    function updateMistButtons(isOn) {
      if (btnOn && btnOff) {
        btnOn.className = 'state-btn' + (isOn ? ' active-on' : '');
        btnOff.className = 'state-btn' + (!isOn ? ' active-off' : '');
      }
    }

    async function setMist(enable) {
      const endpoint = enable ? \`/api/control/mist\${towerNum}/on\` : \`/api/control/mist\${towerNum}/off\`;
      updateMistButtons(enable);
      try {
        await fetch(endpoint, { method: 'POST' });
      } catch (err) {
        console.error('Failed to trigger mist command:', err);
      }
    }

    async function updateDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const state = data.state;
        const sensors = state.sensors || {};
        const actuators = state.actuators || {};

        const tempVal = sensors[\`coolingTower\${towerNum}TempC\`];
        const humVal = sensors[\`coolingTower\${towerNum}Humidity\`];
        const mistState = actuators[\`mist\${towerNum}\`];

        if (tempEl) {
          tempEl.textContent = (tempVal !== null && tempVal !== undefined && !Number.isNaN(Number(tempVal)))
            ? Number(tempVal).toFixed(1)
            : '--';
        }

        if (humEl) {
          humEl.textContent = (humVal !== null && humVal !== undefined && !Number.isNaN(Number(humVal)))
            ? Number(humVal).toFixed(1)
            : '--';
        }

        const isOn = mistState === true || mistState === 'ON' || mistState === 'true';
        updateMistButtons(isOn);
      } catch (err) {
        console.error('Update error:', err);
      }
    }

    updateDisplay();
    setInterval(updateDisplay, 2000);
  </script>
</body>
</html>`;
}

/* ---------- 2. Cooling Tower 1 (Unified: Temp + Humidity + Mist Control) ---------- */
app.get(["/display/cooling-tower-1", "/display/cooling-tower-1-card"], (req, res) => {
  res.send(coolingTowerDisplayPage(1, req.query.theme || "teal"));
});

app.get(["/display/cooling-tower-1-temp", "/display/cooling-tower-1-humidity"], (req, res) => {
  if (req.query.single === "1") {
    const isHumidity = req.path.includes("humidity");
    res.send(
      iframeDisplayPage({
        title: "Cooling Tower 1",
        valueExpression: isHumidity
          ? `Number(state.sensors?.coolingTower1Humidity).toFixed(1)`
          : `Number(state.sensors?.coolingTower1TempC).toFixed(1)`,
        unit: isHumidity ? " %" : " °C",
        theme: isHumidity ? "emerald" : "teal",
        icon: isHumidity ? "💧" : "🌡️",
        type: "sensor",
        metricLabel: isHumidity ? "HUMIDITY" : "TEMPERATURE"
      })
    );
  } else {
    res.send(coolingTowerDisplayPage(1, req.query.theme || "teal"));
  }
});

/* ---------- 3. Cooling Tower 2 (Unified: Temp + Humidity + Mist Control) ---------- */
app.get(["/display/cooling-tower-2", "/display/cooling-tower-2-card"], (req, res) => {
  res.send(coolingTowerDisplayPage(2, req.query.theme || "cyan"));
});

app.get(["/display/cooling-tower-2-temp", "/display/cooling-tower-2-humidity"], (req, res) => {
  if (req.query.single === "1") {
    const isHumidity = req.path.includes("humidity");
    res.send(
      iframeDisplayPage({
        title: "Cooling Tower 2",
        valueExpression: isHumidity
          ? `Number(state.sensors?.coolingTower2Humidity).toFixed(1)`
          : `Number(state.sensors?.coolingTower2TempC).toFixed(1)`,
        unit: isHumidity ? " %" : " °C",
        theme: isHumidity ? "blue" : "cyan",
        icon: isHumidity ? "💧" : "❄️",
        type: "sensor",
        metricLabel: isHumidity ? "HUMIDITY" : "TEMPERATURE"
      })
    );
  } else {
    res.send(coolingTowerDisplayPage(2, req.query.theme || "cyan"));
  }
});

/* ============================================================
   LIGHTING & POWER UNIFIED CARD (Lighting Power + Total Power + ON/OFF)
   ============================================================ */
function lightingUnifiedDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Lighting & Power Analysis</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow-x: hidden;
      overflow-y: auto;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: flex-start;
      justify-content: flex-start;
      padding: 6px;
      font-size: 22px;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      width: 100%;
      max-width: 405px;
      transition: max-width 0.3s ease;
    }
    .card-wrap.history-open {
      max-width: 1120px;
    }

    .card {
      width: 100%;
      border-radius: 20px;
      padding: 20px 18px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      background: linear-gradient(145deg, rgba(12, 18, 34, 0.56) 0%, rgba(8, 13, 24, 0.48) 100%);
      border: 1.5px solid rgba(253, 224, 71, 0.65);
      box-shadow: 0 12px 34px -5px rgba(0, 0, 0, 0.6), 0 0 22px rgba(234, 179, 8, 0.22);
      display: flex;
      flex-direction: row;
      align-items: stretch;
      gap: 16px;
      user-select: none;
    }

    .history-panel {
      display: none;
      flex: 1;
      min-width: 0;
      flex-direction: column;
      gap: 12px;
      border-left: 1px solid rgba(253, 224, 71, 0.25);
      padding-left: 16px;
    }
    .card-wrap.history-open .history-panel {
      display: flex;
    }

    .controller-panel {
      width: 100%;
      max-width: 375px;
      flex-shrink: 0;
      display: flex;
      flex-direction: column;
      justify-content: flex-start;
      align-self: flex-start;
      gap: 16px;
    }

    @media (max-width: 720px) {
      .card {
        flex-direction: column;
      }
      .history-panel {
        border-left: none;
        padding-left: 0;
        border-top: 1px solid rgba(253, 224, 71, 0.25);
        padding-top: 12px;
      }
      .controller-panel {
        max-width: 100%;
      }
    }

    /* Controller Header */
    .tab-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      border-bottom: 1px solid rgba(253, 224, 71, 0.28);
      padding-bottom: 10px;
      flex-wrap: nowrap;
    }
    .card-title {
      font-size: 22px;
      font-weight: 800;
      color: #fde047;
      text-transform: uppercase;
      letter-spacing: 0.01em;
      white-space: nowrap;
      text-shadow: 0 1px 6px rgba(0, 0, 0, 0.9);
    }
    .history-toggle-btn {
      background: rgba(0, 0, 0, 0.42);
      border: 1px solid rgba(253, 224, 71, 0.45);
      color: #fef08a;
      font-size: 22px;
      font-weight: 800;
      padding: 5px 12px;
      border-radius: 9px;
      cursor: pointer;
      text-transform: uppercase;
      white-space: nowrap;
      flex-shrink: 0;
      transition: all 0.2s ease;
    }
    .history-toggle-btn:hover {
      background: rgba(234, 179, 8, 0.25);
    }
    .history-toggle-btn.active {
      background: #eab308;
      color: #0b1120;
      border-color: #fef08a;
      box-shadow: 0 0 12px rgba(234, 179, 8, 0.6);
    }

    /* Control Tab */
    .control-metric-box {
      background: rgba(0, 0, 0, 0.38);
      border: 1px solid rgba(255, 255, 255, 0.12);
      border-radius: 14px;
      padding: 20px 16px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 14px;
      flex-wrap: wrap;
    }
    .light-metric {
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    .sensor-label {
      font-size: 22px;
      font-weight: 800;
      color: #fef08a;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      display: flex;
      align-items: center;
      gap: 8px;
      text-shadow: 0 2px 4px rgba(0, 0, 0, 0.9);
    }
    .status-dot {
      width: 12px;
      height: 12px;
      border-radius: 50%;
      background: #64748b;
      box-shadow: 0 0 6px rgba(100, 116, 139, 0.5);
      transition: all 0.2s ease;
    }
    .status-dot.on {
      background: #facc15;
      box-shadow: 0 0 12px #facc15;
    }
    .sensor-value-row {
      display: flex;
      align-items: baseline;
      gap: 6px;
    }
    .sensor-value {
      font-size: 38px;
      font-weight: 800;
      color: #ffffff;
      letter-spacing: -0.02em;
      line-height: 1.05;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.8), 0 0 10px rgba(234, 179, 8, 0.35);
    }
    .sensor-unit {
      font-size: 24px;
      font-weight: 800;
      color: #fde047;
    }

    .btn-group {
      display: flex;
      gap: 10px;
      align-items: center;
      width: 100%;
    }
    .state-btn {
      flex: 1;
      font-size: 24px;
      font-weight: 800;
      padding: 11px 18px;
      border-radius: 10px;
      border: 1px solid rgba(255, 255, 255, 0.25);
      color: rgba(255, 255, 255, 0.88);
      background: rgba(0, 0, 0, 0.28);
      cursor: pointer;
      transition: all 0.2s ease;
      line-height: 1.2;
      text-align: center;
    }
    .state-btn:active { transform: scale(0.96); }
    .state-btn.active-on {
      background: #10b981;
      color: #ffffff;
      border-color: #34d399;
      box-shadow: 0 0 16px rgba(16, 185, 129, 0.6);
    }
    .state-btn.active-off {
      background: #dc2626;
      color: #ffffff;
      border-color: #f87171;
      box-shadow: 0 0 16px rgba(220, 38, 38, 0.6);
    }

    /* History Tab */
    .analysis-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }
    .analysis-title {
      font-size: 20px;
      font-weight: 800;
      color: #fde047;
      text-transform: uppercase;
      letter-spacing: 0.03em;
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.9);
    }
    .range-group {
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      gap: 6px;
      width: 100%;
    }
    .range-btn {
      background: rgba(255, 255, 255, 0.08);
      border: 1px solid rgba(255, 255, 255, 0.18);
      color: #e2e8f0;
      font-size: 22px;
      font-weight: 800;
      padding: 6px 4px;
      border-radius: 8px;
      cursor: pointer;
      text-align: center;
      transition: all 0.18s ease;
    }
    .range-btn:hover { background: rgba(250, 204, 21, 0.22); }
    .range-btn.active {
      background: #eab308;
      color: #0b1120;
      border-color: #fef08a;
      box-shadow: 0 0 10px rgba(234, 179, 8, 0.55);
    }

    /* KPI Strip - stacks cleanly on narrow frames, 3-col on wide frames */
    .kpi-strip {
      display: grid;
      grid-template-columns: 1fr;
      gap: 6px;
    }
    .kpi-pill {
      background: rgba(0, 0, 0, 0.36);
      border: 1px solid rgba(255, 255, 255, 0.1);
      border-radius: 10px;
      padding: 6px 12px;
      display: flex;
      flex-direction: row;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    @media (min-width: 520px) {
      .kpi-strip {
        grid-template-columns: repeat(2, 1fr);
        gap: 8px;
      }
      .kpi-pill {
        flex-direction: column;
        align-items: flex-start;
        gap: 2px;
      }
    }
    .kpi-name {
      font-size: 22px;
      font-weight: 800;
      text-transform: uppercase;
      letter-spacing: 0.02em;
      display: flex;
      align-items: center;
      gap: 7px;
      color: #cbd5e1;
      white-space: nowrap;
    }
    .kpi-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      flex-shrink: 0;
    }
    .kpi-val {
      font-size: 26px;
      font-weight: 800;
      color: #ffffff;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }

    .billing-box {
      background: linear-gradient(180deg, rgba(10, 18, 32, 0.52) 0%, rgba(8, 14, 26, 0.44) 100%);
      border: 1px solid rgba(52, 211, 153, 0.45);
      border-radius: 16px;
      padding: 14px 16px;
      display: none;
      flex-direction: column;
      align-items: center;
      gap: 10px;
      text-align: center;
    }
    .card-wrap.history-open .billing-box {
      display: flex;
    }
    .billing-title {
      font-size: 21px;
      font-weight: 800;
      color: #facc15;
      text-transform: uppercase;
      letter-spacing: 0.03em;
      line-height: 1.15;
      white-space: nowrap;
      text-shadow: 0 2px 6px rgba(0, 0, 0, 0.9);
    }
    .billing-icon-badge {
      width: 48px;
      height: 48px;
      border-radius: 12px;
      background: rgba(15, 23, 42, 0.72);
      border: 1.5px solid rgba(34, 211, 238, 0.55);
      box-shadow: 0 0 18px rgba(16, 185, 129, 0.3);
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .billing-value-row {
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 10px;
      flex-wrap: nowrap;
    }
    .billing-main-val {
      font-size: 30px;
      font-weight: 800;
      color: #ffffff;
      font-variant-numeric: tabular-nums;
      line-height: 1.05;
      white-space: nowrap;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.85);
    }
    .billing-range-pill {
      background: rgba(34, 211, 238, 0.16);
      border: 1px solid rgba(34, 211, 238, 0.55);
      color: #38bdf8;
      font-size: 20px;
      font-weight: 800;
      padding: 4px 12px;
      border-radius: 999px;
      text-transform: uppercase;
      letter-spacing: 0.03em;
      white-space: nowrap;
    }
    .billing-footer {
      width: 100%;
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 10px;
      border-top: 1px solid rgba(255, 255, 255, 0.12);
      padding-top: 10px;
      margin-top: 2px;
    }
    .billing-stat {
      display: flex;
      flex-direction: column;
      align-items: center;
      gap: 2px;
    }
    .billing-stat-label {
      font-size: 24px;
      font-weight: 800;
      text-transform: uppercase;
      letter-spacing: 0.02em;
    }
    .billing-stat-val {
      font-size: 26px;
      font-weight: 800;
      color: #ffffff;
      font-variant-numeric: tabular-nums;
    }

    /* Chart Container */
    .chart-box {
      position: relative;
      width: 100%;
      flex: 1;
      min-height: 220px;
      background: linear-gradient(180deg, rgba(6, 11, 22, 0.64) 0%, rgba(10, 17, 32, 0.50) 100%);
      border-radius: 14px;
      border: 1px solid rgba(255, 255, 255, 0.12);
      padding: 6px;
      overflow: hidden;
    }
    canvas {
      position: absolute;
      inset: 6px;
      width: calc(100% - 12px);
      height: calc(100% - 12px);
      display: block;
      cursor: crosshair;
    }
    .chart-tooltip {
      position: absolute;
      pointer-events: none;
      display: none;
      background: rgba(8, 13, 24, 0.95);
      border: 1px solid rgba(250, 204, 21, 0.7);
      border-radius: 10px;
      padding: 10px 14px;
      font-size: 22px;
      font-weight: 700;
      color: #f8fafc;
      box-shadow: 0 8px 22px rgba(0, 0, 0, 0.75);
      z-index: 20;
      white-space: nowrap;
      line-height: 1.4;
    }
  </style>
</head>
<body>
  <div class="card-wrap" id="cardWrap">
    <div class="card" id="card">
      <!-- LEFT FIXED PANEL: LIGHTING CONTROLLER -->
      <div class="controller-panel" id="pane-control">
        <div class="tab-header">
          <span class="card-title">💡 Factory Lighting</span>
          <button class="history-toggle-btn" id="tabBtnHistory" onclick="toggleHistory()">History</button>
        </div>

        <div class="control-metric-box">
          <div class="light-metric">
            <span class="sensor-label"><span class="status-dot" id="light-dot"></span>Light Power</span>
            <div class="sensor-value-row">
              <span class="sensor-value" id="val-light-pwr">--</span>
              <span class="sensor-unit">W</span>
            </div>
          </div>
        </div>

        <div class="btn-group">
          <button class="state-btn" id="btn-on" onclick="setLighting(true)">ON</button>
          <button class="state-btn" id="btn-off" onclick="setLighting(false)">OFF</button>
        </div>

        <div class="billing-box">
          <div class="billing-title">Energy Consumption</div>
          <div class="billing-icon-badge">
            <svg width="32" height="32" viewBox="0 0 48 48" fill="none">
              <circle cx="24" cy="24" r="18" stroke="#10b981" stroke-width="4.5" stroke-dasharray="22 7" stroke-linecap="round"/>
              <path d="M26 11L17 26H24L22 37L31 22H24L26 11Z" fill="#facc15"/>
            </svg>
          </div>
          <div class="billing-value-row">
            <div class="billing-main-val" id="kpi-energy">0.00 Wh</div>
            <div class="billing-range-pill" id="kpi-bill-label">Last 1 Hour</div>
          </div>
          <div class="billing-footer">
            <div class="billing-stat">
              <span class="billing-stat-label" style="color:#6ee7b7;">Est. Bill</span>
              <span class="billing-stat-val" id="kpi-bill" style="color:#6ee7b7;">$0.0000</span>
            </div>
            <div class="billing-stat">
              <span class="billing-stat-label" style="color:#fb923c;">Run Time</span>
              <span class="billing-stat-val" id="kpi-runtime">0.0m</span>
            </div>
          </div>
        </div>
      </div>

      <!-- RIGHT EXPANDABLE PANEL: POWER ANALYSIS / HISTORY -->
      <div class="history-panel" id="pane-history">
        <div class="range-group">
          <button class="range-btn active" onclick="setRange('1h', this)">1H</button>
          <button class="range-btn" onclick="setRange('1d', this)">1D</button>
          <button class="range-btn" onclick="setRange('1w', this)">1W</button>
          <button class="range-btn" onclick="setRange('1m', this)">1M</button>
        </div>

        <div class="kpi-strip">
          <div class="kpi-pill">
            <span class="kpi-name"><span class="kpi-dot" style="background:#22d3ee;box-shadow:0 0 6px #22d3ee;"></span>Conveyor Power</span>
            <span class="kpi-val" id="kpi-conv">-- W</span>
          </div>
          <div class="kpi-pill">
            <span class="kpi-name"><span class="kpi-dot" style="background:#fb7185;box-shadow:0 0 6px #fb7185;"></span>Total Power</span>
            <span class="kpi-val" id="kpi-total">-- W</span>
          </div>
        </div>

        <div class="chart-box">
          <canvas id="powerCanvas"></canvas>
          <div class="chart-tooltip" id="chartTooltip"></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const lightPwrEl = document.getElementById('val-light-pwr');
    const lightDotEl = document.getElementById('light-dot');
    const btnOn = document.getElementById('btn-on');
    const btnOff = document.getElementById('btn-off');
    const kpiConvEl = document.getElementById('kpi-conv');
    const kpiTotalEl = document.getElementById('kpi-total');
    const kpiBillEl = document.getElementById('kpi-bill');
    const kpiBillLabelEl = document.getElementById('kpi-bill-label');
    const kpiEnergyEl = document.getElementById('kpi-energy');
    const kpiRuntimeEl = document.getElementById('kpi-runtime');
    const USD_PER_KWH = 0.15;
    const canvas = document.getElementById('powerCanvas');
    const tooltip = document.getElementById('chartTooltip');

    let historyOpen = false;
    let currentRange = '1h';
    let cachedRows = [];
    let liveBuffer = [];
    let serverSummary = null;
    let chartMeta = null;
    let hoverIdx = -1;
    let viewStart = 0;
    let viewEnd = -1;
    let autoFollow = true;
    let isZoomed = false;
    let isDragging = false;
    let dragStartX = 0;
    let dragStartView = 0;

    function toggleHistory() {
      historyOpen = !historyOpen;
      document.getElementById('cardWrap').classList.toggle('history-open', historyOpen);
      document.getElementById('tabBtnHistory').classList.toggle('active', historyOpen);
      if (historyOpen) {
        loadPowerGraph();
        requestAnimationFrame(drawChart);
        setTimeout(drawChart, 320);
      }
    }

    function updateLightingButtons(isOn) {
      if (btnOn && btnOff) {
        btnOn.className = 'state-btn' + (isOn ? ' active-on' : '');
        btnOff.className = 'state-btn' + (!isOn ? ' active-off' : '');
      }
      if (lightDotEl) {
        lightDotEl.className = 'status-dot' + (isOn ? ' on' : '');
      }
    }

    async function setLighting(enable) {
      const endpoint = enable ? '/api/control/lighting/on' : '/api/control/lighting/off';
      updateLightingButtons(enable);
      try {
        await fetch(endpoint, { method: 'POST' });
        setTimeout(() => { updateDisplay(); loadPowerGraph(); }, 350);
      } catch (err) {
        console.error('Failed to trigger lighting command:', err);
      }
    }

    function setRange(range, el) {
      currentRange = range;
      document.querySelectorAll('.range-btn').forEach(b => b.classList.remove('active'));
      if (el) el.classList.add('active');
      hoverIdx = -1;
      viewStart = 0;
      viewEnd = -1;
      autoFollow = true;
      isZoomed = false;
      tooltip.style.display = 'none';
      loadPowerGraph();
    }

    function resetZoom() {
      viewStart = 0;
      viewEnd = Math.max(0, cachedRows.length - 1);
      autoFollow = true;
      isZoomed = false;
      hoverIdx = -1;
      tooltip.style.display = 'none';
      drawChart();
    }

    function zoomGraph(factor, anchorRatio = 0.75) {
      if (cachedRows.length < 4) return;
      const total = cachedRows.length;
      if (viewEnd < 0 || viewEnd >= total) {
        viewStart = 0;
        viewEnd = total - 1;
      }
      const curSpan = Math.max(4, viewEnd - viewStart + 1);
      const newSpan = Math.max(6, Math.min(total, Math.round(curSpan * factor)));
      if (autoFollow) {
        viewEnd = total - 1;
        viewStart = Math.max(0, viewEnd - newSpan + 1);
      } else {
        const anchor = viewStart + Math.round(curSpan * anchorRatio);
        let ns = Math.round(anchor - newSpan * anchorRatio);
        let ne = ns + newSpan - 1;
        if (ns < 0) { ne -= ns; ns = 0; }
        if (ne >= total) { ns = Math.max(0, ns - (ne - total + 1)); ne = total - 1; }
        viewStart = ns;
        viewEnd = ne;
        autoFollow = viewEnd >= total - 1;
      }
      isZoomed = (viewEnd - viewStart + 1) < total;
      hoverIdx = -1;
      drawChart();
    }

    function updateBillingKPI() {
      if (!kpiBillEl) return;
      if (kpiBillLabelEl) {
        const rangeLabels = { '1h': 'Last 1 Hour', '1d': 'Last 24 Hours', '1w': 'Last 7 Days', '1m': 'Last 30 Days' };
        kpiBillLabelEl.textContent = rangeLabels[currentRange] || currentRange.toUpperCase();
      }
      let totalWh = serverSummary ? Number(serverSummary.energyWh || 0) : 0;
      let activeSec = serverSummary ? Number(serverSummary.runTimeSec || 0) : 0;

      // Add live buffer delta in 1H mode
      if (currentRange === '1h' && liveBuffer.length > 1) {
        for (let i = 1; i < liveBuffer.length; i++) {
          const dtSec = Math.max(0, Math.min(60, Number(liveBuffer[i].timestamp || 0) - Number(liveBuffer[i - 1].timestamp || 0)));
          const wPrev = Math.max(0, Number(liveBuffer[i - 1].totalPowerW || 0));
          const wCurr = Math.max(0, Number(liveBuffer[i].totalPowerW || 0));
          totalWh += ((wPrev + wCurr) / 2) * (dtSec / 3600);
          if (wPrev > 0.5 || wCurr > 0.5) activeSec += dtSec;
        }
      }

      const usd = (totalWh / 1000) * USD_PER_KWH;
      kpiBillEl.textContent = '$' + (usd >= 0.01 ? usd.toFixed(2) : usd.toFixed(4));
      if (kpiEnergyEl) {
        kpiEnergyEl.textContent = totalWh >= 1000 ? (totalWh / 1000).toFixed(3) + ' kWh' : totalWh.toFixed(2) + ' Wh';
      }
      if (kpiRuntimeEl) {
        if (activeSec < 60) {
          kpiRuntimeEl.textContent = Math.round(activeSec) + 's';
        } else if (activeSec < 3600) {
          kpiRuntimeEl.textContent = (activeSec / 60).toFixed(1) + 'm';
        } else {
          kpiRuntimeEl.textContent = (activeSec / 3600).toFixed(1) + 'h';
        }
      }
    }

    function formatWatts(v) {
      if (v === null || v === undefined || v === '') return '--';
      const n = Number(v);
      if (Number.isNaN(n)) return '--';
      return (Math.abs(n) < 0.005 ? 0 : n).toFixed(2);
    }

    function formatLabel(ts, range, withSeconds) {
      if (!ts) return '';
      const d = new Date(Number(ts) * 1000);
      if (range === '1h' || range === '1d') {
        return d.toLocaleTimeString([], {
          hour: '2-digit',
          minute: '2-digit',
          ...(withSeconds ? { second: '2-digit' } : {}),
          hour12: false
        });
      }
      return d.toLocaleDateString([], { month: 'short', day: '2-digit' });
    }

    function hexToRgba(hex, alpha) {
      const h = hex.replace('#', '');
      const r = parseInt(h.substring(0, 2), 16);
      const g = parseInt(h.substring(2, 4), 16);
      const b = parseInt(h.substring(4, 6), 16);
      return 'rgba(' + r + ',' + g + ',' + b + ',' + alpha + ')';
    }

    function drawChart() {
      if (!historyOpen) return;
      const ctx = canvas.getContext('2d');
      const dpr = window.devicePixelRatio || 1;
      const rect = canvas.getBoundingClientRect();
      const width = Math.max(300, Math.floor(rect.width));
      const height = Math.max(180, Math.floor(rect.height));

      if (canvas.width !== width * dpr || canvas.height !== height * dpr) {
        canvas.width = width * dpr;
        canvas.height = height * dpr;
      }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);

      const total = cachedRows.length;
      if (total > 0 && (viewEnd < 0 || viewEnd >= total)) {
        viewStart = 0;
        viewEnd = total - 1;
      }
      const slice = total ? cachedRows.slice(Math.max(0, viewStart), Math.min(total, viewEnd + 1)) : [];
      const showSeconds = currentRange === '1h' && slice.length <= 45;
      if (!slice.length) {
        chartMeta = null;
        ctx.fillStyle = '#cbd5e1';
        ctx.font = 'bold 22px sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText('Waiting for power telemetry...', width / 2, height / 2);
        return;
      }

      const series = [
        { label: 'Total', color: '#fb7185', data: slice.map(r => Number(r.totalPowerW || 0)), fill: false },
        { label: 'Conveyor', color: '#22d3ee', data: slice.map(r => Number(r.conveyorPowerW || 0)), fill: true },
        { label: 'Lighting', color: '#facc15', data: slice.map(r => Number(r.lightingPowerW || 0)), fill: true }
      ];

      const allVals = series.flatMap(s => s.data);
      let min = 0;
      let max = Math.max(1, ...allVals) * 1.15;

      const pad = { left: 78, right: showSeconds ? 56 : 36, top: 20, bottom: 36 };
      const cw = width - pad.left - pad.right;
      const ch = height - pad.top - pad.bottom;

      chartMeta = { width, height, pad, cw, ch, min, max, slice, series };

      // Horizontal dashed grid + Y axis labels with W unit (22px)
      ctx.font = 'bold 22px monospace';
      ctx.textAlign = 'right';
      for (let i = 0; i <= 3; i++) {
        const r = i / 3;
        const y = pad.top + ch - r * ch;
        ctx.save();
        ctx.setLineDash([3, 4]);
        ctx.strokeStyle = 'rgba(255, 255, 255, 0.14)';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(pad.left, y);
        ctx.lineTo(width - pad.right, y);
        ctx.stroke();
        ctx.restore();

        const val = min + r * (max - min);
        ctx.fillStyle = '#e2e8f0';
        ctx.fillText((val >= 10 ? val.toFixed(0) : val.toFixed(1)) + 'W', pad.left - 8, y + 7);
      }

      // X axis time labels (22px) - keep endpoints inside canvas so HH:MM:SS never clips
      ctx.fillStyle = '#e2e8f0';
      ctx.font = 'bold 22px monospace';
      const maxLabels = showSeconds ? (width < 460 ? 2 : 3) : (width < 400 ? 2 : 4);
      const labelCount = Math.min(maxLabels, slice.length);
      for (let i = 0; i < labelCount; i++) {
        const r = labelCount === 1 ? 0 : i / (labelCount - 1);
        const idx = Math.round(r * (slice.length - 1));
        const x = pad.left + r * cw;
        if (i === 0) ctx.textAlign = 'left';
        else if (i === labelCount - 1) ctx.textAlign = 'right';
        else ctx.textAlign = 'center';
        const drawX = i === labelCount - 1 ? width - 8 : (i === 0 ? pad.left : x);
        ctx.fillText(formatLabel(slice[idx].timestamp, currentRange, showSeconds), drawX, height - 8);
      }

      // Draw area gradients & smooth glowing lines
      series.forEach(s => {
        const pts = s.data.map((v, idx) => ({
          x: pad.left + (idx / Math.max(1, s.data.length - 1)) * cw,
          y: pad.top + ch - ((v - min) / (max - min)) * ch
        }));
        if (!pts.length) return;

        if (s.fill) {
          const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + ch);
          grad.addColorStop(0, hexToRgba(s.color, 0.36));
          grad.addColorStop(1, hexToRgba(s.color, 0.02));
          ctx.beginPath();
          ctx.moveTo(pts[0].x, pad.top + ch);
          pts.forEach((p, idx) => {
            if (idx === 0) {
              ctx.lineTo(p.x, p.y);
            } else {
              ctx.lineTo(p.x, pts[idx - 1].y);
              ctx.lineTo(p.x, p.y);
            }
          });
          ctx.lineTo(pts[pts.length - 1].x, pad.top + ch);
          ctx.closePath();
          ctx.fillStyle = grad;
          ctx.fill();
        }

        ctx.beginPath();
        pts.forEach((p, idx) => {
          if (idx === 0) {
            ctx.moveTo(p.x, p.y);
          } else {
            ctx.lineTo(p.x, pts[idx - 1].y);
            ctx.lineTo(p.x, p.y);
          }
        });
        ctx.strokeStyle = s.color;
        ctx.lineWidth = s.label === 'Lighting' ? 3.5 : 2.5;
        ctx.lineJoin = 'miter';
        ctx.lineCap = 'square';
        ctx.shadowColor = s.color;
        ctx.shadowBlur = 10;
        ctx.stroke();
        ctx.shadowBlur = 0;

        // Live end-point dot
        const lastPt = pts[pts.length - 1];
        ctx.beginPath();
        ctx.arc(lastPt.x, lastPt.y, 4.5, 0, Math.PI * 2);
        ctx.fillStyle = s.color;
        ctx.fill();
        ctx.strokeStyle = '#0f172a';
        ctx.lineWidth = 1.5;
        ctx.stroke();
      });

      // Hover crosshair
      if (hoverIdx >= 0 && hoverIdx < slice.length) {
        const hx = pad.left + (hoverIdx / Math.max(1, slice.length - 1)) * cw;
        ctx.save();
        ctx.setLineDash([4, 3]);
        ctx.strokeStyle = 'rgba(255, 255, 255, 0.55)';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(hx, pad.top);
        ctx.lineTo(hx, pad.top + ch);
        ctx.stroke();
        ctx.restore();

        series.forEach(s => {
          const val = s.data[hoverIdx] || 0;
          const hy = pad.top + ch - ((val - min) / (max - min)) * ch;
          ctx.beginPath();
          ctx.arc(hx, hy, 5.5, 0, Math.PI * 2);
          ctx.fillStyle = s.color;
          ctx.fill();
          ctx.strokeStyle = '#ffffff';
          ctx.lineWidth = 1.5;
          ctx.stroke();
        });
      }
    }

    canvas.addEventListener('dblclick', resetZoom);

    canvas.addEventListener('wheel', (e) => {
      if (!historyOpen || cachedRows.length < 4) return;
      e.preventDefault();
      const rect = canvas.getBoundingClientRect();
      const ratio = chartMeta
        ? Math.max(0, Math.min(1, (e.clientX - rect.left - chartMeta.pad.left) / Math.max(1, chartMeta.cw)))
        : 0.5;
      zoomGraph(e.deltaY < 0 ? 0.72 : 1.38, ratio);
    }, { passive: false });

    canvas.addEventListener('mousedown', (e) => {
      if (!chartMeta || cachedRows.length < 4) return;
      isDragging = true;
      dragStartX = e.clientX;
      dragStartView = viewStart;
      canvas.style.cursor = 'grabbing';
    });

    window.addEventListener('mouseup', () => {
      if (isDragging) {
        isDragging = false;
        canvas.style.cursor = 'crosshair';
      }
    });

    canvas.addEventListener('mousemove', (e) => {
      if (isDragging && chartMeta) {
        const span = Math.max(1, viewEnd - viewStart);
        const dx = e.clientX - dragStartX;
        const shift = Math.round((-dx / Math.max(1, chartMeta.cw)) * span);
        const maxStart = Math.max(0, cachedRows.length - 1 - span);
        viewStart = Math.max(0, Math.min(maxStart, dragStartView + shift));
        viewEnd = viewStart + span;
        autoFollow = viewEnd >= cachedRows.length - 1;
        tooltip.style.display = 'none';
        drawChart();
        return;
      }
      if (!chartMeta || !chartMeta.slice.length) return;
      const rect = canvas.getBoundingClientRect();
      const mx = e.clientX - rect.left;
      const { pad, cw, slice } = chartMeta;
      const rel = Math.max(0, Math.min(1, (mx - pad.left) / Math.max(1, cw)));
      hoverIdx = Math.round(rel * (slice.length - 1));
      const row = slice[hoverIdx];
      if (!row) return;

      tooltip.innerHTML =
        '<div style="color:#fde047;margin-bottom:2px;">' + formatLabel(row.timestamp, currentRange, currentRange === '1h') + '</div>' +
        '<div>💡 Light: <span style="color:#facc15">' + formatWatts(row.lightingPowerW || 0) + ' W</span></div>' +
        '<div>📦 Conveyor: <span style="color:#22d3ee">' + formatWatts(row.conveyorPowerW || 0) + ' W</span></div>' +
        '<div>⚡ Total: <span style="color:#fb7185">' + formatWatts(row.totalPowerW || 0) + ' W</span></div>';

      tooltip.style.display = 'block';
      const tipX = Math.min(rect.width - 230, Math.max(8, mx + 12));
      tooltip.style.left = tipX + 'px';
      tooltip.style.top = '10px';
      drawChart();
    });

    canvas.addEventListener('mouseleave', () => {
      hoverIdx = -1;
      tooltip.style.display = 'none';
      drawChart();
    });

    async function loadPowerGraph() {
      try {
        const res = await fetch('/api/history/power?range=' + currentRange, { cache: 'no-store' });
        const json = await res.json();
        const dbRows = (json.success && Array.isArray(json.data)) ? json.data : [];
        if (json.success && json.summary) serverSummary = json.summary;
        const prevSpan = (viewEnd >= viewStart && cachedRows.length) ? (viewEnd - viewStart) : -1;

        if (currentRange === '1h') {
          const lastDbTs = dbRows.length ? Number(dbRows[dbRows.length - 1].timestamp || 0) : 0;
          liveBuffer = liveBuffer.filter(p => Number(p.timestamp) > lastDbTs);
          cachedRows = dbRows.concat(liveBuffer).slice(-4000);
        } else {
          cachedRows = dbRows;
        }

        if (cachedRows.length) {
          if (!isZoomed || prevSpan < 4) {
            viewStart = 0;
            viewEnd = cachedRows.length - 1;
            autoFollow = true;
            isZoomed = false;
          } else if (autoFollow) {
            viewEnd = cachedRows.length - 1;
            viewStart = Math.max(0, viewEnd - prevSpan);
          } else {
            viewEnd = Math.min(cachedRows.length - 1, viewEnd);
            viewStart = Math.max(0, Math.min(viewStart, viewEnd));
          }
        }
        updateBillingKPI();
        drawChart();
      } catch (err) {
        console.error('Power graph error:', err);
      }
    }

    async function updateDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const state = data.state;
        const sensors = state.sensors || {};
        const actuators = state.actuators || {};

        const hasLightPwr = sensors.lightingPowerW !== null && sensors.lightingPowerW !== undefined;
        const hasConvPwr = sensors.conveyorPowerW !== null && sensors.conveyorPowerW !== undefined;
        const lightPwr = hasLightPwr ? Number(sensors.lightingPowerW) : null;
        const convPwr = hasConvPwr ? Number(sensors.conveyorPowerW) : null;
        const totalPwr = (sensors.powerW !== null && sensors.powerW !== undefined)
          ? Number(sensors.powerW)
          : ((hasLightPwr || hasConvPwr) ? ((lightPwr || 0) + (convPwr || 0)) : null);

        if (lightPwrEl) {
          lightPwrEl.textContent = formatWatts(lightPwr);
        }
        if (kpiConvEl) {
          kpiConvEl.textContent = formatWatts(convPwr) + ' W';
        }
        if (kpiTotalEl) {
          kpiTotalEl.textContent = formatWatts(totalPwr) + ' W';
        }

        // Stream live readings directly onto the 1H graph every 2s (only when genuine telemetry is present)
        if (currentRange === '1h' && hasLightPwr && !Number.isNaN(lightPwr)) {
          const last = cachedRows[cachedRows.length - 1];
          const lastTs = last ? Number(last.timestamp || 0) : 0;
          const nowTs = Math.max(Math.floor(Date.now() / 1000), lastTs + 2);
          const prevSpan = (viewEnd >= viewStart && cachedRows.length) ? (viewEnd - viewStart) : -1;
          const pt = {
            timestamp: nowTs,
            lightingPowerW: Math.abs(lightPwr) < 0.005 ? 0 : lightPwr,
            conveyorPowerW: Math.abs(convPwr) < 0.005 ? 0 : convPwr,
            totalPowerW: Math.abs(totalPwr) < 0.005 ? 0 : totalPwr
          };
          liveBuffer.push(pt);
          if (liveBuffer.length > 180) liveBuffer.shift();
          cachedRows.push(pt);
          if (cachedRows.length > 4000) cachedRows.shift();

          if (!isZoomed || prevSpan < 4) {
            viewStart = 0;
            viewEnd = cachedRows.length - 1;
            autoFollow = true;
            isZoomed = false;
          } else if (autoFollow) {
            viewEnd = cachedRows.length - 1;
            viewStart = Math.max(0, viewEnd - prevSpan);
          }
          updateBillingKPI();
          if (historyOpen) drawChart();
        }

        const isOn = actuators.lighting === true || actuators.lighting === 'ON' || actuators.lighting === 'true';
        updateLightingButtons(isOn);
      } catch (err) {
        console.error('Update error:', err);
      }
    }

    updateDisplay();
    loadPowerGraph();
    setInterval(updateDisplay, 2000);
    setInterval(loadPowerGraph, 5000);
    if (window.ResizeObserver) {
      new ResizeObserver(() => { if (historyOpen) drawChart(); }).observe(canvas.parentElement);
    }
    window.addEventListener('resize', drawChart);
  </script>
</body>
</html>`;
}

/* ---------- 6. Factory Lighting & Power (Unified: Lighting Power + Total Power + ON/OFF) ---------- */
app.get(
  [
    "/display/lighting",
    "/display/lighting-power",
    "/display/total-power",
    "/display/lighting-status",
    "/display/lighting-card"
  ],
  (req, res) => {
    if (req.query.single === "1") {
      if (req.path.includes("total-power")) {
        res.send(
          iframeDisplayPage({
            title: "Total Power",
            valueExpression: `Number(state.sensors?.powerW).toFixed(2)`,
            unit: " W",
            theme: req.query.theme || "crimson",
            icon: "⚡",
            type: "sensor",
            metricLabel: "TOTAL POWER"
          })
        );
      } else if (req.path.includes("lighting-power")) {
        res.send(
          iframeDisplayPage({
            title: "Lighting Power",
            valueExpression: `Number(state.sensors?.lightingPowerW).toFixed(2)`,
            unit: " W",
            theme: req.query.theme || "gold",
            icon: "💡",
            type: "sensor",
            metricLabel: "POWER"
          })
        );
      } else {
        res.send(
          iframeDisplayPage({
            title: "Factory Lights",
            valueExpression: `state.actuators?.lighting ? 'ON' : 'OFF'`,
            theme: req.query.theme || "gold",
            icon: "💡",
            type: "switch",
            rowLabel: "Main Lighting",
            controlBase: "/api/control/lighting"
          })
        );
      }
    } else {
      res.send(lightingUnifiedDisplayPage());
    }
  }
);

/* ============================================================
   PRODUCT COUNTS UNIFIED CARD (Batch Count + Lifetime Count)
   ============================================================ */
function productionCountsDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Product Counts</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      padding: 6px;
      display: inline-flex;
    }

    .card {
      width: 330px;
      border-radius: 18px;
      padding: 13px 15px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(52, 211, 153, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(16, 185, 129, 0.25);
      display: flex;
      flex-direction: column;
      gap: 10px;
      user-select: none;
      transition: transform 0.2s ease, box-shadow 0.2s ease;
    }

    .card-header {
      display: none !important;
    }
    .badge-status {
      display: none !important;
    }

    .sensor-grid {
      display: grid;
      grid-template-columns: auto auto;
      gap: 8px;
    }
    .sensor-box {
      background: transparent;
      border: none;
      padding: 4px 6px;
      display: flex;
      flex-direction: column;
      gap: 3px;
    }
    .sensor-label {
      font-size: 18px;
      font-weight: 800;
      color: #a7f3d0;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.95);
    }
    .sensor-value-row {
      display: flex;
      align-items: baseline;
      gap: 4px;
      margin-top: 2px;
    }
    .sensor-value {
      font-size: 32px;
      font-weight: 800;
      color: #ffffff;
      letter-spacing: -0.02em;
      line-height: 1.1;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.8), 0 0 10px rgba(16, 185, 129, 0.4);
    }
    .sensor-unit {
      font-size: 18px;
      font-weight: 700;
      color: #6ee7b7;
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card" id="card">
      <div class="sensor-grid">
        <div class="sensor-box">
          <span class="sensor-label">Batch Count</span>
          <div class="sensor-value-row">
            <span class="sensor-value" id="val-batch-count">--</span>
            <span class="sensor-unit">pcs</span>
          </div>
        </div>

        <div class="sensor-box">
          <span class="sensor-label">total Count</span>
          <div class="sensor-value-row">
            <span class="sensor-value" id="val-life-count">--</span>
            <span class="sensor-unit">pcs</span>
          </div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const batchEl = document.getElementById('val-batch-count');
    const lifeEl = document.getElementById('val-life-count');

    async function updateDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const state = data.state;
        const sensors = state.sensors || {};

        const batchVal = sensors.productCount;
        const lifeVal = sensors.productCountTotal;

        if (batchEl) {
          batchEl.textContent = (batchVal !== null && batchVal !== undefined && !Number.isNaN(Number(batchVal)))
            ? Number(batchVal).toFixed(0)
            : '--';
        }

        if (lifeEl) {
          lifeEl.textContent = (lifeVal !== null && lifeVal !== undefined && !Number.isNaN(Number(lifeVal)))
            ? Number(lifeVal).toFixed(0)
            : '--';
        }
      } catch (err) {
        console.error('Update error:', err);
      }
    }

    updateDisplay();
    setInterval(updateDisplay, 2000);
  </script>
</body>
</html>`;
}

/* ============================================================
   ADVANCED PRODUCTION MES TERMINAL (Batch Management & Analytics)
   ============================================================ */
function productionMesDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>MES Production &amp; Batch Terminal</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow-x: hidden;
      overflow-y: auto;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      justify-content: flex-start;
      align-items: flex-start;
      padding: 10px 14px;
    }
    ::-webkit-scrollbar { width: 5px; height: 5px; }
    ::-webkit-scrollbar-thumb { background: rgba(245, 158, 11, 0.4); border-radius: 4px; }
    ::-webkit-scrollbar-track { background: transparent; }

    .card-wrap {
      padding: 0;
      display: inline-flex;
      width: 100%;
      max-width: 680px;
      justify-content: flex-start;
      box-sizing: border-box;
      transition: max-width 0.35s ease;
    }
    .card-wrap.expanded {
      max-width: 1300px;
    }

    .card {
      width: 100%;
      border-radius: 20px;
      padding: 14px 16px;
      color: #ffffff;
      backdrop-filter: blur(22px) saturate(190%);
      -webkit-backdrop-filter: blur(22px) saturate(190%);
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.50) 0%, rgba(10, 16, 30, 0.45) 100%);
      border: 1.5px solid rgba(251, 191, 36, 0.70);
      box-shadow: 0 14px 40px -5px rgba(0, 0, 0, 0.70), 0 0 25px rgba(245, 158, 11, 0.25);
      display: flex;
      flex-direction: column;
      gap: 10px;
      box-sizing: border-box;
      overflow: hidden;
      transition: all 0.3s ease;
    }

    /* Header (With Main Production & History Tabs) */
    .terminal-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      border-bottom: 1px solid rgba(251, 191, 36, 0.25);
      padding-bottom: 8px;
      box-sizing: border-box;
      width: 100%;
    }
    .terminal-title {
      font-size: 22px !important;
      font-weight: 800;
      letter-spacing: 0.02em;
      text-transform: uppercase;
      color: #fef08a;
      text-shadow: 0 1px 6px rgba(0, 0, 0, 0.9);
      display: flex;
      align-items: center;
      gap: 6px;
      white-space: nowrap;
      min-width: 0;
    }

    .main-tab-group {
      display: flex;
      gap: 4px;
      align-items: center;
      background: rgba(0, 0, 0, 0.45);
      padding: 3px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.12);
      flex-shrink: 0;
    }
    .main-tab-btn {
      background: transparent;
      border: none;
      color: #94a3b8;
      font-size: 18px !important;
      font-weight: 800;
      padding: 7px 14px;
      border-radius: 6px;
      cursor: pointer;
      transition: all 0.2s ease;
      white-space: nowrap;
      text-transform: uppercase;
      letter-spacing: 0.03em;
    }
    .main-tab-btn:hover {
      color: #f1f5f9;
    }
    .main-tab-btn.active {
      background: #fbbf24;
      color: #0f172a;
      box-shadow: 0 0 10px rgba(251, 191, 36, 0.5);
    }

    .main-panel {
      display: flex;
      flex-direction: column;
      gap: 8px;
      width: 100%;
      box-sizing: border-box;
    }

    /* Live 3-Col Metrics (Current Pcs, Total Output, Conveyor Power) */
    .metric-grid {
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 8px;
      width: 100%;
      box-sizing: border-box;
    }
    .metric-box {
      background: rgba(0, 0, 0, 0.35);
      border: 1px solid rgba(255, 255, 255, 0.10);
      border-radius: 12px;
      padding: 8px 10px;
      display: flex;
      flex-direction: column;
      gap: 2px;
      box-sizing: border-box;
      min-width: 0;
    }
    .metric-label {
      font-size: 21px !important;
      font-weight: 800;
      letter-spacing: 0.02em;
      text-transform: uppercase;
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.95);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .metric-box.orange .metric-label { color: #fed7aa; }
    .metric-box.emerald .metric-label { color: #a7f3d0; }
    .metric-box.violet { border-color: rgba(167, 139, 250, 0.35); }
    .metric-box.violet .metric-label { color: #c4b5fd; }

    .metric-value-row {
      display: flex;
      align-items: baseline;
      gap: 4px;
      margin-top: 1px;
    }
    .metric-value {
      font-size: 33px !important;
      font-weight: 900;
      letter-spacing: -0.02em;
      line-height: 1.1;
      color: #ffffff;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.9);
    }
    .metric-box.orange .metric-value {
      color: #ffbe0b;
      text-shadow: 0 2px 8px rgba(0,0,0,0.9), 0 0 14px rgba(255, 190, 11, 0.45);
    }
    .metric-box.emerald .metric-value {
      color: #34d399;
      text-shadow: 0 2px 8px rgba(0,0,0,0.9), 0 0 14px rgba(52, 211, 153, 0.45);
    }
    .metric-box.violet .metric-value {
      color: #ffffff;
      text-shadow: 0 2px 8px rgba(0,0,0,0.9), 0 0 14px rgba(167, 139, 250, 0.45);
    }
    .metric-unit {
      font-size: 21px !important;
      font-weight: 800;
      color: rgba(255, 255, 255, 0.85);
    }
    .metric-box.violet .metric-unit {
      color: #93c5fd;
    }

    /* Active Batch Execution Card (Proportional, no wrap) */
    .batch-panel {
      background: rgba(0, 0, 0, 0.38);
      border: 1px solid rgba(251, 191, 36, 0.35);
      border-radius: 12px;
      padding: 10px 12px;
      display: flex;
      flex-direction: column;
      gap: 8px;
      box-sizing: border-box;
      min-width: 0;
      width: 100%;
    }
    .batch-meta-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 27px;
      font-weight: 800;
      gap: 8px;
    }
    .batch-id-tag {
      font-size: 27px !important;
      color: #ffbe0b;
      font-weight: 800;
      letter-spacing: 0.02em;
      display: flex;
      align-items: center;
      gap: 6px;
      white-space: nowrap;
    }
    .batch-target-tag {
      font-size: 26px !important;
      font-weight: 800;
      color: #f1f5f9;
      background: rgba(255, 255, 255, 0.12);
      padding: 3px 10px;
      border-radius: 6px;
      white-space: nowrap;
    }

    /* Progress Bar */
    .progress-container {
      display: flex;
      flex-direction: column;
      gap: 7px;
      width: 100%;
      box-sizing: border-box;
    }
    .progress-bar-track {
      width: 100%;
      height: 20px;
      background: rgba(0, 0, 0, 0.6);
      border-radius: 10px;
      overflow: hidden;
      border: 1px solid rgba(255, 255, 255, 0.15);
      position: relative;
      box-sizing: border-box;
    }
    .progress-bar-fill {
      height: 100%;
      width: 0%;
      background: linear-gradient(90deg, #ff7700 0%, #ffbe0b 100%);
      border-radius: 10px;
      box-shadow: 0 0 10px rgba(255, 190, 11, 0.6);
      transition: width 0.4s ease;
    }
    .progress-info-row {
      display: flex;
      justify-content: space-between;
      gap: 12px;
      font-size: 25px !important;
      font-weight: 700;
      color: #cbd5e1;
      white-space: nowrap;
    }
    .progress-highlight {
      color: #ffbe0b;
      font-weight: 800;
      font-size: 25px !important;
    }

    /* Batch Action Buttons (20px font, generously spaced, zero squishing/overlap) */
    .batch-controls {
      display: flex;
      gap: 8px;
      margin-top: 5px;
      width: 100%;
      box-sizing: border-box;
    }
    .btn-action {
      flex: 1;
      padding: 8px 12px;
      font-size: 20px !important;
      font-weight: 800;
      border-radius: 8px;
      border: 1px solid transparent;
      cursor: pointer;
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
      transition: all 0.2s ease;
      text-transform: uppercase;
      letter-spacing: 0.02em;
      white-space: nowrap;
      height: 48px;
      box-sizing: border-box;
      min-width: 0;
    }
    .btn-action:active {
      transform: scale(0.96);
    }
    .btn-pause {
      background: rgba(245, 158, 11, 0.22);
      border-color: #fbbf24;
      color: #fef08a;
    }
    .btn-pause:hover {
      background: rgba(245, 158, 11, 0.4);
      box-shadow: 0 0 10px rgba(245, 158, 11, 0.5);
    }
    .btn-extend {
      background: rgba(59, 130, 246, 0.22);
      border-color: #60a5fa;
      color: #bfdbfe;
    }
    .btn-extend:hover {
      background: rgba(59, 130, 246, 0.4);
      box-shadow: 0 0 10px rgba(59, 130, 246, 0.5);
    }
    .btn-next {
      background: linear-gradient(135deg, #ffbe0b, #f59e0b);
      border-color: #fde047;
      color: #111827;
      font-weight: 900;
    }
    .btn-next:hover {
      box-shadow: 0 0 14px rgba(255, 190, 11, 0.7);
    }

    /* Analytics Date Range Filter Bar */
    .date-filter-bar {
      display: flex;
      align-items: center;
      gap: 8px;
      background: rgba(0, 0, 0, 0.42);
      border: 1px solid rgba(251, 191, 36, 0.25);
      border-radius: 8px;
      padding: 6px 10px;
      width: 100%;
      box-sizing: border-box;
      flex-wrap: wrap;
    }
    .date-filter-group {
      display: flex;
      align-items: center;
      gap: 5px;
      flex: 1;
      min-width: 155px;
    }
    .date-filter-label {
      font-size: 19px !important;
      font-weight: 800;
      color: #fef08a;
      text-transform: uppercase;
      white-space: nowrap;
    }
    .date-input {
      flex: 1;
      height: 40px;
      background: #1e293b;
      border: 1px solid rgba(255, 255, 255, 0.2);
      border-radius: 6px;
      color: #ffffff;
      font-size: 19px !important;
      font-weight: 700;
      padding: 0 8px;
      outline: none;
      color-scheme: dark;
      box-sizing: border-box;
      min-width: 0;
    }
    .date-input:focus {
      border-color: #fbbf24;
    }
    .date-filter-btn {
      height: 40px;
      padding: 0 14px;
      border-radius: 6px;
      border: 1px solid #fde047;
      background: linear-gradient(135deg, #ffbe0b, #f59e0b);
      color: #111827;
      font-size: 18px !important;
      font-weight: 900;
      cursor: pointer;
      text-transform: uppercase;
      white-space: nowrap;
    }
    .date-filter-clear {
      height: 40px;
      padding: 0 12px;
      border-radius: 6px;
      border: 1px solid rgba(148, 163, 184, 0.45);
      background: rgba(148, 163, 184, 0.18);
      color: #e2e8f0;
      font-size: 18px !important;
      font-weight: 800;
      cursor: pointer;
      text-transform: uppercase;
      white-space: nowrap;
      display: none;
    }

    /* Analytics Navigation Tabs (Contained, no overflow) */
    .tabs-header {
      display: flex;
      gap: 5px;
      background: rgba(0, 0, 0, 0.4);
      padding: 4px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.08);
      width: 100%;
      box-sizing: border-box;
    }
    .tab-btn {
      flex: 1;
      font-size: 18px !important;
      font-weight: 800;
      padding: 9px 6px;
      border-radius: 6px;
      border: none;
      background: transparent;
      color: #94a3b8;
      cursor: pointer;
      transition: all 0.2s ease;
      text-transform: uppercase;
      letter-spacing: 0.01em;
      white-space: nowrap;
      text-align: center;
      min-width: 0;
    }
    .tab-btn.active {
      background: rgba(251, 191, 36, 0.25);
      border: 1px solid rgba(251, 191, 36, 0.55);
      color: #fef08a;
      box-shadow: 0 0 8px rgba(245, 158, 11, 0.3);
    }

    /* Tab Content Area (Fits perfectly in card) */
    .tab-content {
      background: rgba(0, 0, 0, 0.35);
      border: 1px solid rgba(255, 255, 255, 0.08);
      border-radius: 12px;
      padding: 12px 14px;
      flex: 1;
      min-height: 310px;
      max-height: 360px;
      overflow-y: auto;
      overflow-x: hidden;
      display: flex;
      flex-direction: column;
      gap: 8px;
      width: 100%;
      box-sizing: border-box;
    }
    .tab-title {
      font-size: 27px !important;
      font-weight: 800;
      color: #fef08a;
      margin-bottom: 8px;
      white-space: nowrap;
    }
    .tab-view {
      display: none;
      flex-direction: column;
      gap: 7px;
      width: 100%;
      box-sizing: border-box;
    }
    .tab-view.active {
      display: flex;
    }

    /* Bar Chart / Item Rows (Contained & aligned, 0 overlap) */
    .bar-row {
      display: flex;
      align-items: center;
      gap: 14px;
      font-size: 27px !important;
      font-weight: 800;
      width: 100%;
      box-sizing: border-box;
    }
    .bar-label {
      font-size: 27px !important;
      width: 110px;
      min-width: 110px;
      color: #cbd5e1;
      font-weight: 800;
      white-space: nowrap;
      text-align: right;
      flex-shrink: 0;
    }
    .bar-track {
      flex: 1;
      min-width: 70px;
      height: 28px;
      background: rgba(255, 255, 255, 0.08);
      border-radius: 8px;
      overflow: hidden;
      display: flex;
      box-sizing: border-box;
    }
    .bar-fill {
      height: 100%;
      background: linear-gradient(90deg, #f59e0b, #ffbe0b);
      border-radius: 8px;
      transition: width 0.3s ease;
    }
    .bar-val {
      font-size: 27px !important;
      width: 115px;
      min-width: 115px;
      text-align: right;
      color: #fef08a;
      font-weight: 800;
      white-space: nowrap;
      flex-shrink: 0;
    }

    /* Grid for Weekly (Ample space, 0 overlap) */
    .report-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(125px, 1fr));
      gap: 12px;
      width: 100%;
      box-sizing: border-box;
    }
    .report-card {
      background: rgba(255, 255, 255, 0.05);
      border: 1px solid rgba(255, 255, 255, 0.10);
      border-radius: 8px;
      padding: 10px 8px;
      display: flex;
      flex-direction: column;
      align-items: center;
      gap: 4px;
      box-sizing: border-box;
    }
    .report-card.today {
      border-color: rgba(251, 191, 36, 0.6);
      background: rgba(251, 191, 36, 0.14);
    }
    .report-key {
      font-size: 24px !important;
      font-weight: 800;
      color: #cbd5e1;
      text-transform: uppercase;
      white-space: nowrap;
    }
    .report-num {
      font-size: 33px !important;
      font-weight: 900;
      color: #ffbe0b;
    }
    .report-unit {
      font-size: 23px !important;
      font-weight: 700;
      color: #94a3b8;
    }

    /* Inline Action Drawer (Inside Card, no modal popup) */
    .inline-action-panel {
      display: none;
      background: rgba(15, 23, 42, 0.75);
      border: 1px solid #fbbf24;
      border-radius: 9px;
      padding: 8px 10px;
      margin-top: 4px;
      flex-direction: column;
      gap: 6px;
      box-sizing: border-box;
      width: 100%;
    }
    .inline-action-title-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .inline-action-title {
      font-size: 20px !important;
      font-weight: 800;
      color: #fef08a;
    }
    .inline-close-btn {
      cursor: pointer;
      color: #94a3b8;
      font-size: 20px;
      font-weight: 800;
      padding: 0 4px;
      transition: color 0.2s ease;
    }
    .inline-close-btn:hover {
      color: #f87171;
    }
    .inline-action-controls {
      display: flex;
      gap: 8px;
      align-items: center;
      width: 100%;
      box-sizing: border-box;
    }
    .inline-number-input {
      flex: 1;
      height: 44px;
      background: #1e293b;
      border: 1px solid #475569;
      border-radius: 8px;
      color: #ffffff;
      font-size: 20px !important;
      font-weight: 800;
      padding: 0 10px;
      outline: none;
      box-sizing: border-box;
    }
    .inline-number-input:focus {
      border-color: #fbbf24;
    }
  </style>
</head>
<body>
  <div class="card-wrap" id="card-wrap-box">
    <div class="card" id="mes-card">
      <!-- 1. TERMINAL HEADER (With Main Production & History Tabs) -->
      <div class="terminal-header">
        <div class="terminal-title">⚙️ BATCH PRODUCTION</div>
        <div class="main-tab-group">
          <button id="nav-btn-prod" class="main-tab-btn active" onclick="switchMainTab('production')">
            ⚡ PRODUCTION
          </button>
          <button id="nav-btn-hist" class="main-tab-btn" onclick="switchMainTab('history')">
            📊 HISTORY
          </button>
        </div>
      </div>

      <!-- VIEW 1: PRODUCTION CONTROLS & LIVE METRICS -->
      <div id="panel-production" class="main-panel">
        <!-- 3-COL LIVE METRICS -->
        <div class="metric-grid">
          <div class="metric-box orange">
            <span class="metric-label">Current Pcs</span>
            <div class="metric-value-row">
              <span class="metric-value" id="live-cycle-val">--</span>
              <span class="metric-unit">pcs</span>
            </div>
          </div>
          <div class="metric-box emerald">
            <span class="metric-label">Total Output</span>
            <div class="metric-value-row">
              <span class="metric-value" id="live-life-val">--</span>
              <span class="metric-unit">pcs</span>
            </div>
          </div>
          <div class="metric-box violet">
            <span class="metric-label">Power</span>
            <div class="metric-value-row">
              <span class="metric-value" id="live-conv-pwr-val">0.00</span>
              <span class="metric-unit">W</span>
            </div>
          </div>
        </div>

        <!-- ACTIVE BATCH EXECUTION & MES CONTROLS -->
        <div class="batch-panel">
          <div class="batch-meta-row">
            <div class="batch-id-tag">📦 Batch: <span id="batch-id-val">BATCH-1001</span></div>
            <div class="batch-target-tag" id="batch-target-tag">Target: <strong id="batch-target-val">100 pcs</strong></div>
          </div>

          <div class="progress-container">
            <div class="progress-bar-track">
              <div class="progress-bar-fill" id="batch-progress-fill" style="width: 0%;"></div>
            </div>
            <div class="progress-info-row">
              <span>Produced: <strong class="progress-highlight" id="batch-produced-val">0</strong> pcs (<strong id="batch-pct-val">0%</strong>)</span>
              <span>Remaining: <strong id="batch-remaining-val">100</strong> pcs</span>
            </div>
          </div>

          <div class="batch-controls">
            <button class="btn-action btn-pause" id="btn-pause-resume" onclick="handlePauseResume()">⏹ STOP</button>
            <button class="btn-action btn-extend" id="btn-extend" onclick="openInlineAction('EXTEND')">➕ ADD PCS</button>
            <button class="btn-action btn-next" id="btn-next" onclick="openInlineAction('NEW_BATCH')">🚀 NEXT BATCH</button>
          </div>

          <!-- Inline Action Drawer (Inside Card, no modal popup) -->
          <div id="inline-action-panel" class="inline-action-panel">
            <div class="inline-action-title-row">
              <span id="inline-action-title" class="inline-action-title">Configure Target Pieces:</span>
              <span class="inline-close-btn" onclick="closeInlineAction()">✕</span>
            </div>
            <div class="inline-action-controls">
              <input type="number" id="inline-action-input" class="inline-number-input" value="100" min="1" max="10000" />
              <button id="inline-action-btn" class="btn-action btn-next" style="flex: 1; height: 44px; font-size: 18px !important; font-weight: 800;" onclick="submitInlineAction()">Start &amp; Run</button>
            </div>
          </div>
        </div>
      </div>

      <!-- VIEW 2: PRODUCTION HISTORY & ANALYTICS TABS -->
      <div id="panel-history" class="main-panel" style="display: none;">
        <div class="date-filter-bar">
          <div class="date-filter-group">
            <span class="date-filter-label">From:</span>
            <input type="date" id="hist-from-date" class="date-input" />
          </div>
          <div class="date-filter-group">
            <span class="date-filter-label">To:</span>
            <input type="date" id="hist-to-date" class="date-input" />
          </div>
          <button class="date-filter-btn" onclick="applyDateFilter()">Filter</button>
          <button id="btn-clear-date-filter" class="date-filter-clear" onclick="clearDateFilter()">Clear</button>
        </div>

        <div class="tabs-header">
          <button id="tab-btn-hourly" class="tab-btn active" onclick="switchTab('hourly')">Hourly</button>
          <button id="tab-btn-daily" class="tab-btn" onclick="switchTab('daily')">Daily</button>
          <button id="tab-btn-weekly" class="tab-btn" onclick="switchTab('weekly')">Weekly</button>
          <button id="tab-btn-monthly" class="tab-btn" onclick="switchTab('monthly')">Monthly</button>
          <button id="tab-btn-batches" class="tab-btn" onclick="switchTab('batches')">Batches</button>
        </div>

        <div class="tab-content">
          <!-- View: Hourly -->
          <div class="tab-view active" id="view-hourly">
            <div id="title-hourly" class="tab-title">Hourly Output (Last 12 Hours):</div>
            <div id="hourly-list" style="display:flex; flex-direction:column; gap:6px;">
              <div style="color:#94a3b8; font-size:25px;">Loading hourly data...</div>
            </div>
          </div>

          <!-- View: Daily -->
          <div class="tab-view" id="view-daily">
            <div id="title-daily" class="tab-title">Date-wise Production (Last 7 Days):</div>
            <div id="daily-list" style="display:flex; flex-direction:column; gap:6px;">
              <div style="color:#94a3b8; font-size:25px;">Loading daily history...</div>
            </div>
          </div>

          <!-- View: Weekly (Date-wise breakdown) -->
          <div class="tab-view" id="view-weekly">
            <div id="title-weekly" class="tab-title">Weekly Output (Date-wise Breakdown):</div>
            <div class="report-grid" id="weekly-grid">
              <div style="color:#94a3b8; font-size:25px;">Loading weekly breakdown...</div>
            </div>
          </div>

          <!-- View: Monthly -->
          <div class="tab-view" id="view-monthly">
            <div id="title-monthly" class="tab-title">Month-wise Production Reports:</div>
            <div id="monthly-list" style="display:flex; flex-direction:column; gap:6px;">
              <div style="color:#94a3b8; font-size:25px;">Loading monthly reports...</div>
            </div>
          </div>

          <!-- View: Recent Batches -->
          <div class="tab-view" id="view-batches">
            <div id="title-batches" class="tab-title">Recent Batches Execution Log:</div>
            <div id="batches-list" style="display:flex; flex-direction:column; gap:6px;">
              <div style="color:#94a3b8; font-size:25px;">Loading batches log...</div>
            </div>
          </div>
        </div>
      </div>
    </div>
  </div>

  <script>
    let activeBatchStatus = 'RUNNING';
    let currentTab = 'hourly';

    function switchTab(tabName) {
      currentTab = tabName;
      document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
      document.querySelectorAll('.tab-view').forEach(v => v.classList.remove('active'));

      const btn = Array.from(document.querySelectorAll('.tab-btn')).find(b => b.textContent.toLowerCase().includes(tabName.slice(0, 4)));
      if (btn) btn.classList.add('active');

      const view = document.getElementById('view-' + tabName);
      if (view) view.classList.add('active');
    }

    async function fetchActiveBatch() {
      try {
        const res = await fetch('/api/batch/active', { cache: 'no-store' });
        const data = await res.json();
        if (!data.success) return;

        const batch = data.batch || {};
        const sensors = data.sensors || {};
        const conveyorOn = Boolean(data.conveyorOn);
        activeBatchStatus = batch.status || 'RUNNING';

        // Update live counters: Current Pcs is the active batch's produced count so it starts at 0 for new batch
        const cycleEl = document.getElementById('live-cycle-val');
        const lifeEl = document.getElementById('live-life-val');
        const convPwrEl = document.getElementById('live-conv-pwr-val');
        if (cycleEl) cycleEl.textContent = (batch.current_output !== undefined ? batch.current_output : 0);
        if (lifeEl) lifeEl.textContent = Number(sensors.productCountTotal || 0).toFixed(0);
        if (convPwrEl) convPwrEl.textContent = (sensors.conveyorPowerW !== undefined && sensors.conveyorPowerW !== null) ? sensors.conveyorPowerW : '0.00';

        // Update pause/resume (Start / Stop) button label
        // Button shows STOP only when batch is RUNNING AND conveyor is actually ON!
        const prBtn = document.getElementById('btn-pause-resume');
        const isRunning = (activeBatchStatus === 'RUNNING' && conveyorOn);
        if (prBtn) {
          if (!isRunning) {
            prBtn.textContent = '▶ START';
            prBtn.className = 'btn-action btn-next';
          } else {
            prBtn.textContent = '⏹ STOP';
            prBtn.className = 'btn-action btn-pause';
          }
        }

        // Update batch meta & progress
        const isReached = (batch.target_units > 0 && (batch.current_output || 0) >= batch.target_units);
        const isCompleted = activeBatchStatus === 'COMPLETED' || isReached;

        document.getElementById('batch-id-val').textContent = batch.batch_id || 'BATCH-1001';

        const targetTag = document.getElementById('batch-target-val');
        if (targetTag) {
          targetTag.textContent = (batch.target_units || 100) + ' pcs';
        }

        document.getElementById('batch-produced-val').textContent = batch.current_output || 0;
        document.getElementById('batch-pct-val').textContent = (batch.progressPct !== undefined ? batch.progressPct : 0) + '%';
        document.getElementById('batch-remaining-val').textContent = batch.remainingUnits !== undefined ? batch.remainingUnits : 0;

        const fill = document.getElementById('batch-progress-fill');
        if (fill) fill.style.width = Math.min(100, Math.max(0, batch.progressPct || 0)) + '%';

      } catch (err) {
        console.error('Fetch batch error:', err);
      }
    }

    let filterFromDate = '';
    let filterToDate = '';

    function getTodayLocalDate() {
      const now = new Date();
      return new Date(now.getTime() - now.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
    }

    function syncDatePickerBounds() {
      const today = getTodayLocalDate();
      const fromEl = document.getElementById('hist-from-date');
      const toEl = document.getElementById('hist-to-date');
      if (fromEl) {
        if (fromEl.value && fromEl.value > today) fromEl.value = today;
        fromEl.max = (toEl && toEl.value && toEl.value < today) ? toEl.value : today;
      }
      if (toEl) {
        if (toEl.value && toEl.value > today) toEl.value = today;
        toEl.max = today;
        toEl.min = (fromEl && fromEl.value) ? fromEl.value : '';
        if (fromEl && fromEl.value && toEl.value && toEl.value < fromEl.value) {
          toEl.value = fromEl.value;
        }
      }
    }

    function applyDateFilter() {
      syncDatePickerBounds();
      const fromEl = document.getElementById('hist-from-date');
      const toEl = document.getElementById('hist-to-date');
      filterFromDate = fromEl ? fromEl.value : '';
      filterToDate = toEl ? toEl.value : '';
      const clearBtn = document.getElementById('btn-clear-date-filter');
      if (clearBtn) {
        clearBtn.style.display = (filterFromDate || filterToDate) ? 'inline-block' : 'none';
      }
      fetchAnalytics();
    }

    function clearDateFilter() {
      const fromEl = document.getElementById('hist-from-date');
      const toEl = document.getElementById('hist-to-date');
      if (fromEl) fromEl.value = '';
      if (toEl) toEl.value = '';
      filterFromDate = '';
      filterToDate = '';
      syncDatePickerBounds();
      const clearBtn = document.getElementById('btn-clear-date-filter');
      if (clearBtn) clearBtn.style.display = 'none';
      fetchAnalytics();
    }

    (function initDatePickers() {
      syncDatePickerBounds();
      const fromEl = document.getElementById('hist-from-date');
      const toEl = document.getElementById('hist-to-date');
      if (fromEl) fromEl.addEventListener('change', syncDatePickerBounds);
      if (toEl) toEl.addEventListener('change', syncDatePickerBounds);
    })();

    async function fetchAnalytics() {
      try {
        const params = new URLSearchParams();
        if (filterFromDate) params.set('from', filterFromDate);
        if (filterToDate) params.set('to', filterToDate);
        const qs = params.toString();
        const url = '/api/batch/analytics' + (qs ? '?' + qs : '');
        const res = await fetch(url, { cache: 'no-store' });
        const data = await res.json();
        if (!data.success || !data.analytics) return;

        const a = data.analytics;
        const isFiltered = Boolean(a.filter);
        const isMultiDay = Boolean(a.filter && !a.filter.isSingleDay);

        // Hide Hourly tab when multi-day range is selected (Hourly is only useful for single day)
        const hourlyTabBtn = document.getElementById('tab-btn-hourly');
        if (hourlyTabBtn) {
          hourlyTabBtn.style.display = isMultiDay ? 'none' : '';
        }
        if (isMultiDay && currentTab === 'hourly') {
          switchTab('daily');
        }

        function formatDisplayDate(isoDate) {
          if (!isoDate) return '';
          const parts = isoDate.split('-');
          if (parts.length !== 3) return isoDate;
          const months = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
          return parts[2] + ' ' + (months[parseInt(parts[1], 10) - 1] || parts[1]) + ' ' + parts[0];
        }

        // Dynamic Titles
        const tHourly = document.getElementById('title-hourly');
        const tDaily = document.getElementById('title-daily');
        const tWeekly = document.getElementById('title-weekly');
        const tBatches = document.getElementById('title-batches');
        if (tHourly) tHourly.textContent = isFiltered ? ('Hourly Output (' + formatDisplayDate(a.filter.from) + '):') : 'Hourly Output (Last 12 Hours):';
        if (tDaily) tDaily.textContent = isFiltered ? ('Daily Shift Breakdown (' + formatDisplayDate(a.filter.from) + '):') : "Today's Production & Shift Breakdown:";
        if (tWeekly) tWeekly.textContent = isMultiDay ? 'Week-wise Production Summary:' : 'Weekly Output (Date-wise Breakdown):';
        if (tBatches) tBatches.textContent = isFiltered ? ('Batches in Selected Dates (' + (a.batches ? a.batches.length : 0) + '):') : 'Recent Batches Execution Log:';

        const emptyMsg = '<div style="color:#94a3b8; font-size:22px; padding:10px 0;">No data found for selected date range.</div>';

        // 1. Hourly render
        const hourlyEl = document.getElementById('hourly-list');
        if (hourlyEl) {
          if (Array.isArray(a.hourly) && a.hourly.length) {
            const maxOut = Math.max(1, ...a.hourly.map(h => h.output));
            hourlyEl.innerHTML = a.hourly.slice(-12).map(h => {
              const pct = Math.round((h.output / maxOut) * 100);
              const lbl = h.timestamp
                ? new Date(Number(h.timestamp) * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
                : h.label;
              return '<div class="bar-row">' +
                '<span class="bar-label">' + lbl + '</span>' +
                '<div class="bar-track"><div class="bar-fill" style="width:' + pct + '%;"></div></div>' +
                '<span class="bar-val">' + h.output + ' pcs</span>' +
              '</div>';
            }).join('');
          } else {
            hourlyEl.innerHTML = emptyMsg;
          }
        }

        // 2. Daily render (Today's summary + Shift-wise breakdown so it's distinct from Weekly)
        const dailyEl = document.getElementById('daily-list');
        if (dailyEl) {
          if (Array.isArray(a.daily) && a.daily.length) {
            const todayRow = a.daily[a.daily.length - 1];
            const yestRow = a.daily.length > 1 ? a.daily[a.daily.length - 2] : null;
            const shifts = [
              { label: 'Night (00-06)', min: 0, max: 5, output: 0 },
              { label: 'Morning (06-12)', min: 6, max: 11, output: 0 },
              { label: 'Afternoon (12-18)', min: 12, max: 17, output: 0 },
              { label: 'Evening (18-24)', min: 18, max: 23, output: 0 }
            ];
            if (Array.isArray(a.hourly)) {
              const targetDate = todayRow.date;
              a.hourly.forEach(h => {
                if (h.timestamp && targetDate) {
                  const hUtcDate = new Date(Number(h.timestamp) * 1000).toISOString().slice(0, 10);
                  if (hUtcDate !== targetDate) return;
                }
                const hr = h.timestamp
                  ? new Date(Number(h.timestamp) * 1000).getHours()
                  : parseInt(String(h.label || '').split(':')[0], 10);
                if (!Number.isNaN(hr)) {
                  const s = shifts.find(sh => hr >= sh.min && hr <= sh.max);
                  if (s) s.output += Number(h.output || 0);
                }
              });
            }
            const maxShift = Math.max(1, ...shifts.map(s => s.output));
            const summaryHtml =
              '<div style="display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:6px;">' +
                '<div style="background:rgba(16,185,129,0.14); border:1px solid rgba(52,211,153,0.4); border-radius:10px; padding:8px 12px; display:flex; justify-content:space-between; align-items:center;">' +
                  '<span style="color:#6ee7b7; font-size:22px; font-weight:800;">TODAY (' + (todayRow.label || todayRow.date) + ')</span>' +
                  '<strong style="color:#ffffff; font-size:26px; font-weight:800;">' + todayRow.output + ' pcs</strong>' +
                '</div>' +
                '<div style="background:rgba(255,255,255,0.06); border:1px solid rgba(255,255,255,0.14); border-radius:10px; padding:8px 12px; display:flex; justify-content:space-between; align-items:center;">' +
                  '<span style="color:#cbd5e1; font-size:22px; font-weight:800;">' + (yestRow ? 'PREV (' + (yestRow.label || yestRow.date) + ')' : 'DAILY AVG') + '</span>' +
                  '<strong style="color:#fde047; font-size:26px; font-weight:800;">' + (yestRow ? yestRow.output : todayRow.output) + ' pcs</strong>' +
                '</div>' +
              '</div>';
            const shiftsHtml = shifts.map(s => {
              const pct = Math.round((s.output / maxShift) * 100);
              return '<div class="bar-row">' +
                '<span class="bar-label" style="width:235px; min-width:235px; text-align:left;">' + s.label + '</span>' +
                '<div class="bar-track"><div class="bar-fill" style="width:' + pct + '%; background: linear-gradient(90deg, #ff9e00, #34d399);"></div></div>' +
                '<span class="bar-val">' + s.output + ' pcs</span>' +
              '</div>';
            }).join('');
            dailyEl.innerHTML = summaryHtml + shiftsHtml;
          } else {
            dailyEl.innerHTML = emptyMsg;
          }
        }

        // 3. Weekly render (Week-wise summary for multi-day range, Date-wise cards for default)
        const weeklyEl = document.getElementById('weekly-grid');
        if (weeklyEl) {
          if (Array.isArray(a.weekly) && a.weekly.length) {
            if (a.weekly[0].isWeekSummary) {
              weeklyEl.className = '';
              weeklyEl.style.display = 'flex';
              weeklyEl.style.flexDirection = 'column';
              weeklyEl.style.gap = '8px';
              weeklyEl.innerHTML = a.weekly.map(w => {
                return '<div style="display:flex; justify-content:space-between; align-items:center; background:rgba(255,255,255,0.05); border:1px solid rgba(255,255,255,0.10); padding:10px 14px; border-radius:8px;">' +
                  '<div style="display:flex; flex-direction:column;">' +
                    '<strong style="color:#fef08a; font-size:27px;">' + w.day + ' (' + w.rangeLabel + ')</strong>' +
                    '<span style="font-size:22px; color:#cbd5e1;">' + w.daysCount + ' days</span>' +
                  '</div>' +
                  '<strong style="color:#ffbe0b; font-size:30px;">' + w.output + ' pcs</strong>' +
                '</div>';
              }).join('');
            } else {
              weeklyEl.className = 'report-grid';
              weeklyEl.style.display = '';
              weeklyEl.style.flexDirection = '';
              weeklyEl.style.gap = '';
              const todayStr = new Date().toISOString().slice(0, 10);
              weeklyEl.innerHTML = a.weekly.map(w => {
                const isToday = w.date === todayStr;
                return '<div class="report-card ' + (isToday ? 'today' : '') + '">' +
                  '<span class="report-key">' + (w.day || w.date) + '</span>' +
                  '<span class="report-num">' + w.output + '</span>' +
                  '<span class="report-unit">pcs</span>' +
                '</div>';
              }).join('');
            }
          } else {
            weeklyEl.innerHTML = emptyMsg;
          }
        }

        // 4. Monthly render
        const monthlyEl = document.getElementById('monthly-list');
        if (monthlyEl) {
          if (Array.isArray(a.monthly) && a.monthly.length) {
            monthlyEl.innerHTML = a.monthly.map(m => {
              return '<div style="display:flex; justify-content:space-between; align-items:center; background:rgba(255,255,255,0.05); padding:10px 14px; border-radius:8px;">' +
                '<div style="display:flex; flex-direction:column;">' +
                  '<strong style="color:#fef08a; font-size:29px;">' + m.month + '</strong>' +
                  '<span style="font-size:25px; color:#cbd5e1;">' + m.activeDays + ' production days</span>' +
                '</div>' +
                '<div style="text-align:right;">' +
                  '<strong style="color:#ffbe0b; font-size:31px;">' + m.output + ' pcs</strong>' +
                  '<div style="font-size:25px; color:#cbd5e1;">Cumulative: ' + m.endTotal + '</div>' +
                '</div>' +
              '</div>';
            }).join('');
          } else {
            monthlyEl.innerHTML = emptyMsg;
          }
        }

        // 5. Batches log render
        const batchesEl = document.getElementById('batches-list');
        if (batchesEl) {
          if (Array.isArray(a.batches) && a.batches.length) {
            batchesEl.innerHTML = a.batches.map(b => {
              const isRun = b.status === 'RUNNING';
              const isPau = b.status === 'PAUSED';
              const target = Number(b.target_units) || 0;
              const output = Number(b.current_output) || 0;
              const isShort = (!isRun && !isPau) && target > 0 && output < target;

              let statusLabel = b.status;
              let statusColor = '#34d399';
              let outputColor = '#ffffff';

              if (isRun) {
                statusColor = '#34d399';
                statusLabel = 'RUNNING';
              } else if (isPau) {
                statusColor = '#fbbf24';
                statusLabel = 'PAUSED';
              } else if (isShort) {
                statusColor = '#f87171';
                statusLabel = 'INCOMPLETE';
                outputColor = '#f87171';
              } else {
                statusColor = '#34d399';
                statusLabel = 'COMPLETED';
              }

              let batchDateStr = '';
              if (b.start_time) {
                const dt = new Date(b.start_time);
                if (!isNaN(dt.getTime())) {
                  batchDateStr = dt.toLocaleDateString('en-GB', { day: '2-digit', month: 'short' }) + ', ' +
                                 dt.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit', hour12: false });
                }
              }

              return '<div style="display:flex; justify-content:space-between; align-items:center; background:rgba(255,255,255,0.05); padding:10px 14px; border-radius:8px;">' +
                '<div>' +
                  '<strong style="color:#ffbe0b; font-size:29px;">' + b.batch_id + '</strong>' +
                  '<div style="color:#cbd5e1; font-size:25px; font-weight:700;">Target: ' + b.target_units + ' pcs</div>' +
                  (batchDateStr ? '<div style="color:#94a3b8; font-size:20px; font-weight:600;">📅 ' + batchDateStr + '</div>' : '') +
                '</div>' +
                '<div style="text-align:right;">' +
                  '<strong style="color:' + outputColor + '; font-size:29px;">' + b.current_output + ' pcs</strong>' +
                  '<div style="color:' + statusColor + '; font-weight:900; font-size:25px;">' + statusLabel + '</div>' +
                '</div>' +
              '</div>';
            }).join('');
          } else {
            batchesEl.innerHTML = emptyMsg;
          }
        }

      } catch (err) {
        console.error('Fetch analytics error:', err);
      }
    }

    async function handlePauseResume() {
      const prBtn = document.getElementById('btn-pause-resume');
      const isStart = prBtn && prBtn.textContent.includes('START');
      const endpoint = isStart ? '/api/batch/resume' : '/api/batch/pause';
      try {
        await fetch(endpoint, { method: 'POST' });
        setTimeout(() => { fetchActiveBatch(); fetchAnalytics(); }, 300);
      } catch (e) {
        console.error(e);
      }
    }

    async function handleComplete() {
      if (!confirm('Mark current batch as completed and save final output?')) return;
      try {
        await fetch('/api/batch/complete', { method: 'POST' });
        setTimeout(() => { fetchActiveBatch(); fetchAnalytics(); }, 300);
      } catch (e) {
        console.error(e);
      }
    }

    let currentMainTab = 'production';

    function switchMainTab(tab) {
      currentMainTab = tab;
      const prodPanel = document.getElementById('panel-production');
      const histPanel = document.getElementById('panel-history');
      const prodBtn = document.getElementById('nav-btn-prod');
      const histBtn = document.getElementById('nav-btn-hist');

      if (tab === 'production') {
        if (prodPanel) prodPanel.style.display = 'flex';
        if (histPanel) histPanel.style.display = 'none';
        if (prodBtn) prodBtn.classList.add('active');
        if (histBtn) histBtn.classList.remove('active');
      } else {
        if (prodPanel) prodPanel.style.display = 'none';
        if (histPanel) histPanel.style.display = 'flex';
        if (histBtn) histBtn.classList.add('active');
        if (prodBtn) prodBtn.classList.remove('active');
        fetchAnalytics();
      }
    }

    let currentInlineMode = null;

    function openInlineAction(mode) {
      if (currentInlineMode === mode) {
        closeInlineAction();
        return;
      }

      currentInlineMode = mode;
      const panel = document.getElementById('inline-action-panel');
      const title = document.getElementById('inline-action-title');
      const input = document.getElementById('inline-action-input');
      const btn = document.getElementById('inline-action-btn');

      if (!panel || !title || !input || !btn) return;

      if (mode === 'EXTEND') {
        panel.style.borderColor = '#60a5fa';
        title.style.color = '#bfdbfe';
        title.textContent = '➕ Add Units to Current Batch (+pcs):';
        input.value = '50';
        btn.textContent = 'Extend & Run';
        btn.className = 'btn-action btn-extend';
      } else {
        panel.style.borderColor = '#fbbf24';
        title.style.color = '#fef08a';
        title.textContent = '🚀 Next Batch Target (pcs):';
        input.value = '100';
        btn.textContent = 'Start & Run';
        btn.className = 'btn-action btn-next';
      }

      panel.style.display = 'flex';
      setTimeout(() => {
        input.focus();
        input.select();
      }, 50);
    }

    function closeInlineAction() {
      const panel = document.getElementById('inline-action-panel');
      if (panel) panel.style.display = 'none';
      currentInlineMode = null;
    }

    async function submitInlineAction() {
      const input = document.getElementById('inline-action-input');
      const val = input ? Number(input.value) : 0;
      if (!val || val <= 0) {
        alert('Please enter a quantity greater than 0');
        return;
      }

      const mode = currentInlineMode;
      closeInlineAction();

      try {
        if (mode === 'EXTEND') {
          await fetch('/api/batch/extend', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ addUnits: val })
          });
        } else {
          await fetch('/api/batch/new', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ targetUnits: val })
          });
        }
        setTimeout(() => { fetchActiveBatch(); fetchAnalytics(); }, 350);
      } catch (e) {
        console.error(e);
      }
    }

    function initWebSocket() {
      try {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = protocol + '//' + window.location.host + '/ws';
        const ws = new WebSocket(wsUrl);
        ws.onmessage = (event) => {
          try {
            const data = JSON.parse(event.data);
            if (data && data.state && data.state.sensors) {
              const pwr = data.state.sensors.conveyorPowerW;
              const convPwrEl = document.getElementById('live-conv-pwr-val');
              if (convPwrEl && pwr !== null && pwr !== undefined && !isNaN(Number(pwr))) {
                convPwrEl.textContent = Number(pwr).toFixed(2);
              }
            }
          } catch (e) {}
        };
        ws.onclose = () => { setTimeout(initWebSocket, 3000); };
        ws.onerror = () => { ws.close(); };
      } catch (err) {}
    }

    initWebSocket();
    fetchActiveBatch();
    fetchAnalytics();
    setInterval(fetchActiveBatch, 2000);
    setInterval(fetchAnalytics, 5000);
  </script>
</body>
</html>`;
}

/* ============================================================
   CONVEYOR SYSTEM UNIFIED CARD (Power + ON/OFF Status)
   ============================================================ */
function conveyorUnifiedDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Conveyor System</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      padding: 6px;
      display: inline-flex;
    }

    .card {
      width: 330px;
      border-radius: 18px;
      padding: 13px 15px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(192, 132, 252, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(147, 51, 234, 0.25);
      display: flex;
      flex-direction: column;
      gap: 10px;
      user-select: none;
      transition: transform 0.2s ease, box-shadow 0.2s ease;
    }

    .card-header {
      display: none !important;
    }
    .badge-status {
      display: none !important;
    }

    .sensor-grid {
      display: grid;
      grid-template-columns: auto auto;
      gap: 8px;
    }
    .sensor-box {
      background: transparent;
      border: none;
      padding: 4px 6px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .sensor-label {
      font-size: 18px;
      font-weight: 800;
      color: #c7d2fe;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.95);
    }
    .sensor-value-row {
      display: flex;
      align-items: baseline;
      gap: 4px;
    }
    .sensor-value {
      font-size: 32px;
      font-weight: 800;
      color: #ffffff;
      letter-spacing: -0.02em;
      line-height: 1.1;
      text-shadow: 0 2px 8px rgba(0, 0, 0, 0.8), 0 0 10px rgba(99, 102, 241, 0.4);
    }
    .sensor-unit {
      font-size: 18px;
      font-weight: 700;
      color: #a5b4fc;
    }

    .controls-section {
      display: flex;
      flex-direction: column;
      gap: 8px;
      border-top: 1px solid rgba(255, 255, 255, 0.10);
      padding-top: 8px;
    }
    .control-row {
      display: flex;
      align-items: center;
      justify-content: center;
      background: rgba(0, 0, 0, 0.18);
      border: 1px solid rgba(255, 255, 255, 0.12);
      border-radius: 10px;
      padding: 6px 8px;
    }
    .control-name {
      display: none !important;
    }
    .btn-group {
      display: flex;
      gap: 8px;
      align-items: center;
      width: 100%;
    }
    .state-btn {
      flex: 1;
      font-size: 17px;
      font-weight: 800;
      padding: 8px 14px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.25);
      color: rgba(255, 255, 255, 0.85);
      background: rgba(0, 0, 0, 0.22);
      cursor: pointer;
      transition: all 0.2s ease;
      line-height: 1.2;
      user-select: none;
      text-align: center;
    }
    .state-btn:active {
      transform: scale(0.96);
    }
    .state-btn.active-on {
      background: #10b981;
      color: #ffffff;
      border-color: #34d399;
      box-shadow: 0 0 14px rgba(16, 185, 129, 0.6);
    }
    .state-btn.active-off {
      background: #dc2626;
      color: #ffffff;
      border-color: #f87171;
      box-shadow: 0 0 14px rgba(220, 38, 38, 0.6);
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card" id="card">
      <div class="sensor-grid">
        <div class="sensor-box">
          <span class="sensor-label">Conveyor Power</span>
          <div class="sensor-value-row">
            <span class="sensor-value" id="val-conv-pwr">--</span>
            <span class="sensor-unit">W</span>
          </div>
        </div>
      </div>

      <div class="controls-section">
        <div class="control-row">
          <div class="btn-group">
            <button class="state-btn" id="btn-on" onclick="setConveyor(true)">ON</button>
            <button class="state-btn" id="btn-off" onclick="setConveyor(false)">OFF</button>
          </div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const convPwrEl = document.getElementById('val-conv-pwr');
    const btnOn = document.getElementById('btn-on');
    const btnOff = document.getElementById('btn-off');

    function updateConveyorButtons(isOn) {
      if (btnOn && btnOff) {
        btnOn.className = 'state-btn' + (isOn ? ' active-on' : '');
        btnOff.className = 'state-btn' + (!isOn ? ' active-off' : '');
      }
    }

    async function setConveyor(enable) {
      const endpoint = enable ? '/api/control/conveyor/on' : '/api/control/conveyor/off';
      updateConveyorButtons(enable);
      try {
        await fetch(endpoint, { method: 'POST' });
      } catch (err) {
        console.error('Failed to trigger conveyor command:', err);
      }
    }

    async function updateDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const state = data.state;
        const sensors = state.sensors || {};
        const actuators = state.actuators || {};

        const convPwr = sensors.conveyorPowerW;
        const convState = actuators.conveyor;

        if (convPwrEl) {
          convPwrEl.textContent = (convPwr !== null && convPwr !== undefined && !Number.isNaN(Number(convPwr)))
            ? Number(convPwr).toFixed(2)
            : '--';
        }

        const isOn = convState === true || convState === 'ON' || convState === 'true';
        updateConveyorButtons(isOn);
      } catch (err) {
        console.error('Update error:', err);
      }
    }

    updateDisplay();
    setInterval(updateDisplay, 2000);
  </script>
</body>
</html>`;
}

/* ---------- 7 & 11. Conveyor System (Unified: Power + Motor ON/OFF) ---------- */
app.get(
  [
    "/display/conveyor",
    "/display/conveyor-power",
    "/display/conveyor-status",
    "/display/conveyor-card"
  ],
  (req, res) => {
    if (req.query.single === "1") {
      const isStatus = req.path.includes("status");
      if (isStatus) {
        res.send(
          iframeDisplayPage({
            title: "Conveyor",
            valueExpression: `state.actuators?.conveyor ? 'ON' : 'OFF'`,
            theme: req.query.theme || "indigo",
            icon: "🔄",
            type: "switch",
            rowLabel: "Conveyor Motor",
            controlBase: "/api/control/conveyor"
          })
        );
      } else {
        res.send(
          iframeDisplayPage({
            title: "Conveyor Power",
            valueExpression: `Number(state.sensors?.conveyorPowerW).toFixed(2)`,
            unit: " W",
            theme: req.query.theme || "violet",
            icon: "⚡",
            type: "sensor",
            metricLabel: "POWER"
          })
        );
      }
    } else {
      res.send(conveyorUnifiedDisplayPage());
    }
  }
);

/* ---------- 9 & 10. Production Counts (Unified: Batch Count + Lifetime Count) ---------- */
app.get(
  [
    "/display/products",
    "/display/product-count",
    "/display/lifetime-product-count",
    "/display/products-card"
  ],
  (req, res) => {
    if (req.query.single === "1") {
      const isLifetime = req.path.includes("lifetime");
      res.send(
        iframeDisplayPage({
          title: isLifetime ? "total Count" : "Batch Count",
          valueExpression: isLifetime
            ? `Number(state.sensors?.productCountTotal).toFixed(0)`
            : `Number(state.sensors?.productCount).toFixed(0)`,
          unit: " pcs",
          theme: isLifetime ? "emerald" : "lime",
          icon: isLifetime ? "🏭" : "📦",
          type: "sensor",
          metricLabel: isLifetime ? "TOTAL PRODUCTS" : "PRODUCT COUNT"
        })
      );
    } else {
      res.send(productionCountsDisplayPage());
    }
  }
);

/* ---------- 11. MES Production & Batch Management Card ---------- */
app.get(
  [
    "/display/production-mes",
    "/display/batch-mes",
    "/display/production-advanced",
    "/display/batch-management"
  ],
  (req, res) => {
    res.send(productionMesDisplayPage());
  }
);

/* ---------- 12. Lighting Status (Alias to Unified Card) ---------- */
app.get("/display/lighting-status", (req, res) => {
  if (req.query.single === "1") {
    res.send(
      iframeDisplayPage({
        title: "Factory Lights",
        valueExpression: `state.actuators?.lighting ? 'ON' : 'OFF'`,
        theme: req.query.theme || "gold",
        icon: "💡",
        type: "switch",
        rowLabel: "Main Lighting",
        controlBase: "/api/control/lighting"
      })
    );
  } else {
    res.send(lightingUnifiedDisplayPage());
  }
});

/* ---------- 13. Mist 1 Status ---------- */
app.get("/display/mist1-status", (req, res) => {
  if (req.query.single === "1") {
    res.send(
      iframeDisplayPage({
        title: "Cooling Mist 1",
        valueExpression: `state.actuators?.mist1 ? 'ON' : 'OFF'`,
        theme: req.query.theme || "teal",
        icon: "🌫️",
        type: "switch",
        rowLabel: "Mist Machine 1",
        controlBase: "/api/control/mist1"
      })
    );
  } else {
    res.send(coolingTowerDisplayPage(1, req.query.theme || "teal"));
  }
});

/* ---------- 14. Mist 2 Status ---------- */
app.get("/display/mist2-status", (req, res) => {
  if (req.query.single === "1") {
    res.send(
      iframeDisplayPage({
        title: "Cooling Mist 2",
        valueExpression: `state.actuators?.mist2 ? 'ON' : 'OFF'`,
        theme: req.query.theme || "cyan",
        icon: "🌫️",
        type: "switch",
        rowLabel: "Mist Machine 2",
        controlBase: "/api/control/mist2"
      })
    );
  } else {
    res.send(coolingTowerDisplayPage(2, req.query.theme || "cyan"));
  }
});

/* ---------- 15. Heater Status ---------- */
app.get("/display/heater-status", (req, res) => {
  res.send(
    iframeDisplayPage({
      title: "Industrial Heater",
      valueExpression: `state.actuators?.heater ? 'ON' : 'OFF'`,
      theme: req.query.theme || "coral",
      icon: "🔥",
      type: "switch",
      rowLabel: "Heater Element",
      controlBase: "/api/control/heater"
    })
  );
});

/* ---------- 16. Laser Safety Fence (Combined 4 Zones in Single Card) ---------- */
function laserCombinedDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Laser Safety Fence</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    ::-webkit-scrollbar { display: none; }

    .card-wrap {
      padding: 6px;
      display: inline-flex;
    }

    .card {
      width: 330px;
      border-radius: 18px;
      padding: 13px 15px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(190%);
      -webkit-backdrop-filter: blur(20px) saturate(190%);
      display: flex;
      flex-direction: column;
      gap: 10px;
      user-select: none;
      transition: all 0.3s ease;
    }

    .theme-laser-safe {
      background: linear-gradient(145deg, rgba(15, 23, 42, 0.35) 0%, rgba(10, 16, 30, 0.30) 100%);
      border: 1.5px solid rgba(239, 68, 68, 0.55);
      box-shadow: 0 10px 30px -5px rgba(0, 0, 0, 0.55), 0 0 18px rgba(239, 68, 68, 0.22);
    }
    .theme-laser-intrusion {
      background: rgba(185, 28, 28, 0.28);
      border: 1.5px solid #fca5a5;
      box-shadow: 0 0 30px rgba(239, 68, 68, 0.70), inset 0 0 20px rgba(239, 68, 68, 0.35);
      animation: alert-border-pulse 0.8s infinite alternate;
    }
    @keyframes alert-border-pulse {
      0% { box-shadow: 0 0 15px rgba(239, 68, 68, 0.4), inset 0 0 15px rgba(239, 68, 68, 0.2); }
      100% { box-shadow: 0 0 30px rgba(239, 68, 68, 0.8), inset 0 0 30px rgba(239, 68, 68, 0.5); }
    }

    .card-header {
      display: flex;
      align-items: center;
      justify-content: center;
      border-bottom: 1px solid rgba(255, 255, 255, 0.10);
      padding-bottom: 6px;
    }
    .card-title-wrap {
      display: none !important;
    }
    .status-summary-badge {
      font-size: 15px;
      font-weight: 800;
      padding: 4px 12px;
      border-radius: 6px;
      letter-spacing: 0.05em;
      text-transform: uppercase;
      transition: all 0.2s ease;
    }
    .status-summary-badge.safe {
      background: #10b981;
      color: #ffffff;
      box-shadow: 0 0 8px rgba(16, 185, 129, 0.5);
    }
    .status-summary-badge.intrusion {
      background: #dc2626;
      color: #ffffff;
      box-shadow: 0 0 12px rgba(220, 38, 38, 0.7);
      animation: alert-pulse 0.9s infinite alternate;
    }

    /* 2x2 Zones Grid */
    .zones-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 8px;
    }
    .zone-box {
      background: transparent;
      border: 1px solid rgba(255, 255, 255, 0.15);
      border-radius: 12px;
      padding: 8px 10px;
      display: flex;
      flex-direction: column;
      gap: 5px;
    }
    .zone-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    .zone-name {
      font-size: 18px;
      font-weight: 800;
      color: #fed7aa;
      letter-spacing: 0.04em;
      text-transform: uppercase;
    }
    .zone-pill {
      font-size: 15px;
      font-weight: 800;
      padding: 5px 10px;
      border-radius: 6px;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      text-align: center;
      transition: all 0.25s ease;
      line-height: 1.2;
    }
    .zone-pill.safe {
      background: #10b981;
      color: #ffffff;
      border: 1px solid #34d399;
      box-shadow: 0 0 8px rgba(16, 185, 129, 0.4);
    }
    .zone-pill.intrusion {
      background: #dc2626;
      color: #ffffff;
      border: 1px solid #f87171;
      box-shadow: 0 0 14px rgba(220, 38, 38, 0.8);
      animation: alert-pulse 0.9s infinite alternate;
    }
    @keyframes alert-pulse {
      0% { opacity: 0.75; transform: scale(0.98); }
      100% { opacity: 1; transform: scale(1.02); }
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card theme-laser-safe" id="card">
      <div class="card-header">
        <span class="status-summary-badge safe" id="overall-status">SAFE</span>
      </div>

      <div class="zones-grid">
        <div class="zone-box">
          <div class="zone-header">
            <span class="zone-name">Zone 1</span>
          </div>
          <span class="zone-pill safe" id="zone1-pill">SAFE</span>
        </div>

        <div class="zone-box">
          <div class="zone-header">
            <span class="zone-name">Zone 2</span>
          </div>
          <span class="zone-pill safe" id="zone2-pill">SAFE</span>
        </div>

        <div class="zone-box">
          <div class="zone-header">
            <span class="zone-name">Zone 3</span>
          </div>
          <span class="zone-pill safe" id="zone3-pill">SAFE</span>
        </div>

        <div class="zone-box">
          <div class="zone-header">
            <span class="zone-name">Zone 4</span>
          </div>
          <span class="zone-pill safe" id="zone4-pill">SAFE</span>
        </div>
      </div>
    </div>
  </div>

  <script>
    async function updateLaserDisplay() {
      try {
        const response = await fetch('/api/state', { cache: 'no-store' });
        const data = await response.json();
        if (!data.success || !data.state) return;
        const zones = data.state.laserZones || {};

        const z1 = String(zones.zone1 || 'SAFE').trim().toUpperCase();
        const z2 = String(zones.zone2 || 'SAFE').trim().toUpperCase();
        const z3 = String(zones.zone3 || 'SAFE').trim().toUpperCase();
        const z4 = String(zones.zone4 || 'SAFE').trim().toUpperCase();

        const z1Pill = document.getElementById('zone1-pill');
        const z2Pill = document.getElementById('zone2-pill');
        const z3Pill = document.getElementById('zone3-pill');
        const z4Pill = document.getElementById('zone4-pill');
        const overall = document.getElementById('overall-status');
        const cardEl = document.getElementById('card');

        function setPill(pill, val) {
          if (!pill) return;
          pill.textContent = val;
          if (val === 'SAFE') {
            pill.className = 'zone-pill safe';
          } else if (val === 'INTRUSION') {
            pill.className = 'zone-pill intrusion';
          } else {
            pill.className = 'zone-pill';
            pill.style.background = '#f59e0b';
            pill.style.color = '#fff';
          }
        }

        setPill(z1Pill, z1);
        setPill(z2Pill, z2);
        setPill(z3Pill, z3);
        setPill(z4Pill, z4);

        const hasIntrusion = z1 === 'INTRUSION' || z2 === 'INTRUSION' || z3 === 'INTRUSION' || z4 === 'INTRUSION';
        if (hasIntrusion) {
          cardEl.className = 'card theme-laser-intrusion';
          if (overall) {
            overall.textContent = 'ALERT';
            overall.className = 'status-summary-badge intrusion';
          }
        } else {
          cardEl.className = 'card theme-laser-safe';
          if (overall) {
            overall.textContent = 'ALL SAFE';
            overall.className = 'status-summary-badge safe';
          }
        }
      } catch (err) {
        console.error('Update laser error:', err);
      }
    }

    updateLaserDisplay();
    setInterval(updateLaserDisplay, 2000);
  </script>
</body>
</html>`;
}

/* Single combined endpoint for all 4 laser zones */
app.get(["/display/laser", "/display/laser-zones", "/display/lasers"], (req, res) => {
  res.send(laserCombinedDisplayPage());
});

/* Individual aliases serve the unified 4-zone card (or single zone if ?single=1) */
app.get(["/display/laser-1", "/display/laser-2", "/display/laser-3", "/display/laser-4"], (req, res) => {
  if (req.query.single === "1") {
    const zoneNum = req.path.split("-")[1] || "1";
    res.send(
      iframeDisplayPage({
        title: `Laser Zone ${zoneNum}`,
        valueExpression: `state.laserZones?.zone${zoneNum} || 'SAFE'`,
        theme: req.query.theme || "laser",
        icon: "🚨",
        type: "laser",
        rowLabel: `Zone ${zoneNum} Fence`
      })
    );
  } else {
    res.send(laserCombinedDisplayPage());
  }
});

/* ---------- 20. Person 1 ---------- */
app.get("/display/person1", (req, res) => {
  res.send(
    iframeDisplayPage({
      title: "Person 1 Servo",
      valueExpression: `Number(state.servos?.person1Angle) === 180 ? 'HOME' : 'MOVED'`,
      theme: req.query.theme || "amber",
      icon: "🤖",
      type: "servo",
      rowLabel: "Person 1 Arm"
    })
  );
});

/* ---------- 21. Person 2 ---------- */
app.get("/display/person2", (req, res) => {
  res.send(
    iframeDisplayPage({
      title: "Person 2 Servo",
      valueExpression: `Number(state.servos?.person2Angle) === 0 ? 'HOME' : 'MOVED'`,
      theme: req.query.theme || "emerald",
      icon: "👷",
      type: "servo",
      rowLabel: "Person 2 Arm"
    })
  );
});

/* ---------- 22. Camera ---------- */
app.get("/display/camera", (req, res) => {
  res.send(
    iframeDisplayPage({
      title: "Camera",
      valueExpression: `state.camera?.recording ? 'RECORDING' : 'NOT RECORDING'`,
      theme: req.query.theme || "slate",
      icon: "📹",
      type: "camera",
      rowLabel: "Security Camera"
    })
  );
});

/* ---------- 22B. Historical Analytics Graph Card (Power + Output) ---------- */
function analyticsDisplayPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate" />
  <meta http-equiv="Pragma" content="no-cache" />
  <meta http-equiv="Expires" content="0" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Factory Historical Analytics</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      background: transparent !important;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      user-select: none;
      width: 100%;
      height: 100%;
      display: flex;
      align-items: flex-start;
      justify-content: flex-start;
      padding: 8px;
    }
    .card-wrap {
      width: 100%;
      max-width: 360px;
      transition: max-width 0.25s ease;
    }
    .card-wrap.is-history {
      max-width: 720px;
    }
    .card {
      width: 100%;
      border-radius: 20px;
      padding: 14px 16px;
      color: #ffffff;
      backdrop-filter: blur(20px) saturate(180%);
      -webkit-backdrop-filter: blur(20px) saturate(180%);
      background: linear-gradient(145deg, rgba(10, 20, 32, 0.36) 0%, rgba(8, 14, 24, 0.30) 100%);
      border: 1.5px solid rgba(16, 185, 129, 0.75);
      box-shadow: 0 14px 40px -5px rgba(0, 0, 0, 0.65), 0 0 24px rgba(16, 185, 129, 0.22);
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .header-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      border-bottom: 1px solid rgba(16, 185, 129, 0.25);
      padding-bottom: 8px;
    }
    .title {
      font-size: 22px;
      font-weight: 800;
      color: #6ee7b7;
      text-transform: uppercase;
      letter-spacing: 0.02em;
      white-space: nowrap;
      text-shadow: 0 1px 6px rgba(0, 0, 0, 0.9);
    }
    .main-tabs {
      display: flex;
      gap: 4px;
      background: rgba(0, 0, 0, 0.35);
      padding: 3px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.12);
    }
    .main-tab-btn {
      background: transparent;
      border: none;
      color: #cbd5e1;
      font-size: 18px;
      font-weight: 800;
      padding: 7px 14px;
      border-radius: 6px;
      cursor: pointer;
      text-transform: uppercase;
      white-space: nowrap;
      transition: all 0.2s ease;
    }
    .main-tab-btn.active {
      background: #10b981;
      color: #062118;
      box-shadow: 0 0 10px rgba(16, 185, 129, 0.55);
    }
    .sub-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .range-group {
      display: flex;
      gap: 6px;
      align-items: center;
    }
    .range-btn {
      background: rgba(255, 255, 255, 0.08);
      border: 1px solid rgba(255, 255, 255, 0.16);
      color: #e2e8f0;
      font-size: 18px;
      font-weight: 800;
      padding: 6px 12px;
      border-radius: 7px;
      cursor: pointer;
      transition: all 0.2s ease;
    }
    .range-btn.active {
      background: #10b981;
      border-color: #34d399;
      color: #052e16;
      box-shadow: 0 0 10px rgba(16, 185, 129, 0.5);
    }
    .live-stat {
      font-size: 21px;
      font-weight: 800;
      color: #e2e8f0;
      white-space: nowrap;
      text-shadow: 0 1px 4px rgba(0, 0, 0, 0.9);
    }
    .live-stat strong {
      font-size: 27px;
      color: #34d399;
      margin: 0 2px;
    }
    .chart-box {
      position: relative;
      width: 100%;
      height: 280px;
      border-radius: 12px;
      overflow: hidden;
      border: 1px solid rgba(255, 255, 255, 0.14);
      background: rgba(4, 8, 16, 0.12);
      cursor: crosshair;
      touch-action: none;
    }
    .zoom-controls {
      display: flex;
      gap: 4px;
      align-items: center;
    }
    .zoom-btn {
      background: rgba(255, 255, 255, 0.10);
      border: 1px solid rgba(255, 255, 255, 0.22);
      color: #f1f5f9;
      font-size: 16px;
      font-weight: 900;
      padding: 4px 10px;
      border-radius: 6px;
      cursor: pointer;
      transition: all 0.15s ease;
    }
    .zoom-btn:hover {
      background: rgba(16, 185, 129, 0.28);
      border-color: #34d399;
    }
    .chart-tooltip {
      position: absolute;
      display: none;
      pointer-events: none;
      background: rgba(8, 15, 28, 0.88);
      border: 1px solid rgba(52, 211, 153, 0.65);
      border-radius: 8px;
      padding: 7px 10px;
      color: #ffffff;
      font-size: 14px;
      font-weight: 700;
      line-height: 1.35;
      box-shadow: 0 6px 18px rgba(0, 0, 0, 0.6);
      z-index: 10;
      white-space: nowrap;
    }
    canvas {
      width: 100%;
      height: 100%;
      display: block;
    }
  </style>
</head>
<body>
  <div class="card-wrap">
    <div class="card">
      <div class="header-row">
        <div class="title">📈 HISTORICAL ANALYTICS</div>
        <div class="main-tabs">
          <button id="tab-power" class="main-tab-btn active" onclick="switchChartTab('power')">⚡ POWER</button>
          <button id="tab-output" class="main-tab-btn" onclick="switchChartTab('production')">📦 OUTPUT</button>
        </div>
      </div>

      <div class="sub-header">
        <div class="range-group">
          <button class="range-btn active" data-range="1h" onclick="selectRange('1h')">1H</button>
          <button class="range-btn" data-range="1d" onclick="selectRange('1d')">1D</button>
          <button class="range-btn" data-range="1w" onclick="selectRange('1w')">1W</button>
          <button class="range-btn" data-range="1m" onclick="selectRange('1m')">1M</button>
          <button class="range-btn" data-range="1y" onclick="selectRange('1y')">1Y</button>
          <div class="zoom-controls">
            <button class="zoom-btn" onclick="zoomStep(0.65)" title="Zoom In">+</button>
            <button class="zoom-btn" onclick="zoomStep(1.45)" title="Zoom Out">-</button>
            <button class="zoom-btn" id="btn-zoom-reset" onclick="resetZoom()" title="Reset Zoom" style="display:none;">↺</button>
          </div>
        </div>
        <div class="live-stat" id="live-stat-label">
          Current Total: <strong id="live-stat-val">--</strong> <span id="live-stat-unit">W</span>
        </div>
      </div>

      <div class="chart-box" id="chart-box">
        <canvas id="analyticsChart"></canvas>
        <div id="chart-tooltip" class="chart-tooltip"></div>
      </div>
    </div>
  </div>

  <script>
    const urlParams = new URLSearchParams(window.location.search);
    let activeTab = urlParams.get('tab') === 'production' ? 'production' : 'power';
    let activeRange = urlParams.get('range') || '1h';

    let allPoints = [];
    let viewStart = 0;
    let viewEnd = 0;
    let hoverIdx = -1;
    let isDragging = false;
    let dragStartX = 0;
    let dragStartViewStart = 0;
    let dragStartViewEnd = 0;
    let lastPinchDist = null;
    let lastChartMeta = null;

    function switchChartTab(tab) {
      activeTab = tab;
      document.getElementById('tab-power').classList.toggle('active', tab === 'power');
      document.getElementById('tab-output').classList.toggle('active', tab === 'production');
      resetZoom(false);
      loadChartData();
    }

    function selectRange(range) {
      activeRange = range;
      document.querySelectorAll('.range-btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.range === range);
      });
      resetZoom(false);
      loadChartData();
    }

    function updateZoomButton() {
      const btn = document.getElementById('btn-zoom-reset');
      if (!btn) return;
      const isZoomed = allPoints.length > 5 && (viewStart > 0 || viewEnd < allPoints.length - 1);
      btn.style.display = isZoomed ? 'inline-block' : 'none';
    }

    function resetZoom(redraw = true) {
      viewStart = 0;
      viewEnd = Math.max(0, allPoints.length - 1);
      updateZoomButton();
      if (redraw) renderCurrentView();
    }

    function zoomStep(factor, centerRatio = 0.5) {
      if (allPoints.length <= 5) return;
      const total = allPoints.length - 1;
      const currentSpan = Math.max(4, viewEnd - viewStart);
      let newSpan = Math.round(currentSpan * factor);
      newSpan = Math.max(4, Math.min(total, newSpan));

      const centerIdx = viewStart + currentSpan * centerRatio;
      let nextStart = Math.round(centerIdx - newSpan * centerRatio);
      let nextEnd = nextStart + newSpan;

      if (nextStart < 0) {
        nextStart = 0;
        nextEnd = Math.min(total, newSpan);
      }
      if (nextEnd > total) {
        nextEnd = total;
        nextStart = Math.max(0, total - newSpan);
      }
      viewStart = nextStart;
      viewEnd = nextEnd;
      updateZoomButton();
      renderCurrentView();
    }

    function formatTimeLabel(ts, range, isZoomed) {
      const d = new Date(Number(ts) * 1000);
      if (isNaN(d.getTime())) return '--';
      if (range === '1h' || range === '1d') {
        return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: isZoomed ? '2-digit' : undefined, hour12: false });
      }
      if (range === '1w') {
        return d.toLocaleDateString([], { day: '2-digit', month: 'short' }) + ' ' + d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
      }
      return d.toLocaleDateString([], { day: '2-digit', month: 'short' });
    }

    function formatFullTimestamp(ts) {
      const d = new Date(Number(ts) * 1000);
      if (isNaN(d.getTime())) return '--';
      return d.toLocaleDateString([], { day: '2-digit', month: 'short', year: 'numeric' }) + ' ' +
             d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
    }

    function renderCurrentView() {
      const slice = allPoints.slice(viewStart, viewEnd + 1);
      const isZoomed = allPoints.length > 5 && (viewEnd - viewStart) < Math.min(120, allPoints.length * 0.4);
      const labels = slice.map(p => formatTimeLabel(p.timestamp ?? p.recorded_at, activeRange, isZoomed));

      if (activeTab === 'power') {
        const conv = slice.map(p => Number(p.conveyorPowerW ?? p.conveyor_watts ?? 0));
        const light = slice.map(p => Number(p.lightingPowerW ?? p.lighting_watts ?? 0));
        const total = slice.map(p => Number(p.totalPowerW ?? p.total_watts ?? 0));
        drawChart(slice, labels, [
          { label: 'Conveyor', color: '#00f0ff', data: conv, unit: 'W' },
          { label: 'Lighting', color: '#ffe600', data: light, unit: 'W' },
          { label: 'Total Power', color: '#ff007f', data: total, unit: 'W' }
        ]);
      } else {
        const counts = slice.map(p => Number(p.productionCount ?? p.product_count ?? 0));
        drawChart(slice, labels, [
          { label: 'Production Output', color: '#00f5a0', data: counts, unit: 'pcs' }
        ]);
      }
    }

    function drawChart(slice, labels, datasets) {
      const canvas = document.getElementById('analyticsChart');
      if (!canvas) return;
      const rect = canvas.parentElement.getBoundingClientRect();
      const dpr = window.devicePixelRatio || 1;
      const width = Math.max(300, Math.floor(rect.width));
      const height = Math.max(200, Math.floor(rect.height));
      canvas.width = width * dpr;
      canvas.height = height * dpr;

      const ctx = canvas.getContext('2d');
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);

      const allValues = [];
      datasets.forEach(ds => ds.data.forEach(v => {
        const n = Number(v);
        if (Number.isFinite(n)) allValues.push(n);
      }));

      if (!labels.length || !allValues.length) {
        lastChartMeta = null;
        ctx.fillStyle = '#cbd5e1';
        ctx.font = 'bold 20px sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText('No historical data available yet', width / 2, height / 2);
        return;
      }

      const padding = { left: 66, right: 24, top: 38, bottom: 40 };
      const cw = width - padding.left - padding.right;
      const ch = height - padding.top - padding.bottom;

      let min = Math.min(...allValues);
      let max = Math.max(...allValues);
      if (min > 0) min = 0;
      if (max <= min) max = min + 1;
      const span = max - min;
      min -= span * 0.08;
      max += span * 0.08;

      lastChartMeta = { width, height, padding, cw, ch, min, max, slice, datasets };

      ctx.font = 'bold 15px monospace';
      ctx.textAlign = 'right';
      ctx.strokeStyle = 'rgba(255, 255, 255, 0.14)';
      ctx.lineWidth = 1;

      for (let i = 0; i <= 4; i++) {
        const r = i / 4;
        const y = padding.top + ch - r * ch;
        ctx.beginPath();
        ctx.moveTo(padding.left, y);
        ctx.lineTo(width - padding.right, y);
        ctx.stroke();
        const val = min + r * (max - min);
        ctx.fillStyle = '#e2e8f0';
        ctx.fillText(val >= 100 ? val.toFixed(0) : val.toFixed(1), padding.left - 8, y + 5);
      }

      ctx.fillStyle = '#ffffff';
      ctx.font = 'bold 14px monospace';
      ctx.textAlign = 'center';
      const labelCount = Math.min(5, labels.length);
      for (let i = 0; i < labelCount; i++) {
        const idx = Math.floor(i * (labels.length - 1) / Math.max(1, labelCount - 1));
        const x = padding.left + (idx / Math.max(1, labels.length - 1)) * cw;
        ctx.fillText(labels[idx], x, height - 12);
      }

      datasets.forEach(ds => {
        if (!ds.data.length) return;
        ctx.beginPath();
        let prevY = 0;
        ds.data.forEach((v, idx) => {
          const n = Number(v) || 0;
          const x = padding.left + (idx / Math.max(1, ds.data.length - 1)) * cw;
          const y = padding.top + ch - ((n - min) / (max - min)) * ch;
          if (idx === 0) {
            ctx.moveTo(x, y);
          } else {
            if (currentMetric === 'power') ctx.lineTo(x, prevY);
            ctx.lineTo(x, y);
          }
          prevY = y;
        });
        ctx.strokeStyle = ds.color;
        ctx.lineWidth = 3.5;
        ctx.lineJoin = currentMetric === 'power' ? 'miter' : 'round';
        ctx.shadowColor = ds.color;
        ctx.shadowBlur = 12;
        ctx.stroke();
        ctx.shadowBlur = 0;
      });

      let lx = padding.left;
      datasets.forEach(ds => {
        ctx.fillStyle = ds.color;
        ctx.fillRect(lx, 12, 18, 7);
        ctx.fillStyle = '#ffffff';
        ctx.font = 'bold 16px sans-serif';
        ctx.textAlign = 'left';
        ctx.fillText(ds.label, lx + 24, 21);
        lx += 160;
      });

      // Hover Crosshair & Highlight Dots
      if (hoverIdx >= 0 && hoverIdx < slice.length) {
        const hx = padding.left + (hoverIdx / Math.max(1, slice.length - 1)) * cw;
        ctx.save();
        ctx.setLineDash([4, 4]);
        ctx.strokeStyle = 'rgba(255, 255, 255, 0.55)';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(hx, padding.top);
        ctx.lineTo(hx, padding.top + ch);
        ctx.stroke();
        ctx.restore();

        datasets.forEach(ds => {
          const val = Number(ds.data[hoverIdx]) || 0;
          const hy = padding.top + ch - ((val - min) / (max - min)) * ch;
          ctx.beginPath();
          ctx.arc(hx, hy, 6, 0, Math.PI * 2);
          ctx.fillStyle = ds.color;
          ctx.shadowColor = ds.color;
          ctx.shadowBlur = 10;
          ctx.fill();
          ctx.shadowBlur = 0;
          ctx.lineWidth = 2;
          ctx.strokeStyle = '#ffffff';
          ctx.stroke();
        });
      }
    }

    function updateTooltipAt(clientX, clientY) {
      const tooltip = document.getElementById('chart-tooltip');
      const box = document.getElementById('chart-box');
      if (!tooltip || !box || !lastChartMeta || !lastChartMeta.slice.length) {
        if (tooltip) tooltip.style.display = 'none';
        return;
      }
      const rect = box.getBoundingClientRect();
      const relX = clientX - rect.left;
      const { padding, cw, slice, datasets } = lastChartMeta;
      if (relX < padding.left || relX > padding.left + cw) {
        hoverIdx = -1;
        tooltip.style.display = 'none';
        renderCurrentView();
        return;
      }
      const ratio = (relX - padding.left) / Math.max(1, cw);
      hoverIdx = Math.max(0, Math.min(slice.length - 1, Math.round(ratio * (slice.length - 1))));
      renderCurrentView();

      const pt = slice[hoverIdx];
      const timeStr = formatFullTimestamp(pt.timestamp ?? pt.recorded_at);
      let html = '<div style="color:#6ee7b7; margin-bottom:3px; font-size:13px;">🕒 ' + timeStr + '</div>';
      datasets.forEach(ds => {
        const v = Number(ds.data[hoverIdx] ?? 0);
        const formatted = ds.unit === 'pcs' ? v.toFixed(0) : v.toFixed(2);
        html += '<div><span style="color:' + ds.color + ';">●</span> ' + ds.label + ': <strong>' + formatted + ' ' + ds.unit + '</strong></div>';
      });
      tooltip.innerHTML = html;
      tooltip.style.display = 'block';

      const tw = tooltip.offsetWidth || 180;
      const th = tooltip.offsetHeight || 70;
      let left = relX + 14;
      if (left + tw > rect.width - 8) left = Math.max(8, relX - tw - 14);
      let top = Math.max(8, Math.min(rect.height - th - 8, (clientY - rect.top) - th / 2));
      tooltip.style.left = left + 'px';
      tooltip.style.top = top + 'px';
    }

    (function bindChartInteractions() {
      const box = document.getElementById('chart-box');
      const tooltip = document.getElementById('chart-tooltip');
      if (!box) return;

      box.addEventListener('wheel', (e) => {
        e.preventDefault();
        if (!lastChartMeta || allPoints.length <= 5) return;
        const rect = box.getBoundingClientRect();
        const ratio = Math.max(0, Math.min(1, (e.clientX - rect.left - lastChartMeta.padding.left) / Math.max(1, lastChartMeta.cw)));
        zoomStep(e.deltaY < 0 ? 0.75 : 1.35, ratio);
        updateTooltipAt(e.clientX, e.clientY);
      }, { passive: false });

      box.addEventListener('mousedown', (e) => {
        if (allPoints.length <= 5) return;
        isDragging = true;
        dragStartX = e.clientX;
        dragStartViewStart = viewStart;
        dragStartViewEnd = viewEnd;
        box.style.cursor = 'grabbing';
      });

      window.addEventListener('mousemove', (e) => {
        if (isDragging && lastChartMeta) {
          const dx = e.clientX - dragStartX;
          const span = dragStartViewEnd - dragStartViewStart;
          const shift = Math.round((-dx / Math.max(1, lastChartMeta.cw)) * span);
          const total = allPoints.length - 1;
          let ns = dragStartViewStart + shift;
          let ne = dragStartViewEnd + shift;
          if (ns < 0) { ns = 0; ne = span; }
          if (ne > total) { ne = total; ns = Math.max(0, total - span); }
          viewStart = ns;
          viewEnd = ne;
          updateZoomButton();
          renderCurrentView();
        }
      });

      window.addEventListener('mouseup', () => {
        if (isDragging) {
          isDragging = false;
          box.style.cursor = 'crosshair';
        }
      });

      box.addEventListener('mousemove', (e) => {
        if (!isDragging) updateTooltipAt(e.clientX, e.clientY);
      });

      box.addEventListener('mouseleave', () => {
        hoverIdx = -1;
        if (tooltip) tooltip.style.display = 'none';
        renderCurrentView();
      });

      box.addEventListener('touchstart', (e) => {
        if (e.touches.length === 2) {
          lastPinchDist = Math.hypot(
            e.touches[0].clientX - e.touches[1].clientX,
            e.touches[0].clientY - e.touches[1].clientY
          );
        } else if (e.touches.length === 1) {
          isDragging = true;
          dragStartX = e.touches[0].clientX;
          dragStartViewStart = viewStart;
          dragStartViewEnd = viewEnd;
          updateTooltipAt(e.touches[0].clientX, e.touches[0].clientY);
        }
      }, { passive: true });

      box.addEventListener('touchmove', (e) => {
        if (e.touches.length === 2 && lastPinchDist !== null) {
          e.preventDefault();
          const dist = Math.hypot(
            e.touches[0].clientX - e.touches[1].clientX,
            e.touches[0].clientY - e.touches[1].clientY
          );
          if (dist > 0) {
            zoomStep(lastPinchDist / dist, 0.5);
            lastPinchDist = dist;
          }
        } else if (e.touches.length === 1 && isDragging && lastChartMeta) {
          const dx = e.touches[0].clientX - dragStartX;
          const span = dragStartViewEnd - dragStartViewStart;
          const shift = Math.round((-dx / Math.max(1, lastChartMeta.cw)) * span);
          const total = allPoints.length - 1;
          let ns = dragStartViewStart + shift;
          let ne = dragStartViewEnd + shift;
          if (ns < 0) { ns = 0; ne = span; }
          if (ne > total) { ne = total; ns = Math.max(0, total - span); }
          viewStart = ns;
          viewEnd = ne;
          updateZoomButton();
          renderCurrentView();
        }
      }, { passive: false });

      box.addEventListener('touchend', () => {
        isDragging = false;
        lastPinchDist = null;
      });
    })();

    function updateLiveHeaderFromPoints() {
      const statLabel = document.getElementById('live-stat-label');
      if (!statLabel || !allPoints.length) return;
      const last = allPoints[allPoints.length - 1];
      if (activeTab === 'power') {
        const val = Number(last.totalPowerW ?? last.total_watts ?? 0).toFixed(1);
        statLabel.innerHTML = 'Current Total: <strong>' + val + '</strong> W';
      } else {
        const val = Number(last.productionCount ?? last.product_count ?? 0).toFixed(0);
        statLabel.innerHTML = 'Current Count: <strong>' + val + '</strong> pcs';
      }
    }

    async function loadChartData() {
      try {
        const endpoint = activeTab === 'power'
          ? ('/api/history/power?range=' + encodeURIComponent(activeRange))
          : ('/api/history/production?range=' + encodeURIComponent(activeRange));

        const res = await fetch(endpoint, { cache: 'no-store' });
        const result = await res.json();
        if (!result.success) return;

        const prevLen = allPoints.length;
        const wasAtEnd = prevLen === 0 || viewEnd >= prevLen - 2;
        const prevSpan = Math.max(4, viewEnd - viewStart);

        allPoints = result.data || [];
        if (allPoints.length === 0) {
          viewStart = 0;
          viewEnd = 0;
        } else if (prevLen === 0 || (viewStart === 0 && viewEnd >= prevLen - 1)) {
          viewStart = 0;
          viewEnd = allPoints.length - 1;
        } else if (wasAtEnd) {
          viewEnd = allPoints.length - 1;
          viewStart = Math.max(0, viewEnd - prevSpan);
        } else {
          viewStart = Math.min(viewStart, allPoints.length - 1);
          viewEnd = Math.min(viewEnd, allPoints.length - 1);
        }

        updateZoomButton();
        updateLiveHeaderFromPoints();
        renderCurrentView();
      } catch (err) {
        console.error('Analytics card error:', err);
      }
    }

    function initWebSocket() {
      try {
        const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const ws = new WebSocket(proto + '//' + window.location.host + '/ws');
        ws.onmessage = (event) => {
          try {
            const msg = JSON.parse(event.data);
            const s = msg && msg.state && msg.state.sensors;
            if (!s) return;

            const statLabel = document.getElementById('live-stat-label');
            if (activeTab === 'power' && s.powerW !== null && s.powerW !== undefined) {
              if (statLabel) statLabel.innerHTML = 'Current Total: <strong>' + Number(s.powerW).toFixed(1) + '</strong> W';
            } else if (activeTab === 'production' && s.productCountTotal !== null && s.productCountTotal !== undefined) {
              if (statLabel) statLabel.innerHTML = 'Current Count: <strong>' + Number(s.productCountTotal).toFixed(0) + '</strong> pcs';
            }

            if ((activeRange === '1h' || activeRange === '1d') && msg.state.online) {
              const nowSec = Math.floor(Date.now() / 1000);
              const newPt = {
                timestamp: nowSec,
                conveyorPowerW: Number(s.conveyorPowerW) || 0,
                lightingPowerW: Number(s.lightingPowerW) || 0,
                totalPowerW: Number(s.powerW) || 0,
                productionCount: Number(s.productCountTotal) || 0
              };
              const wasAtEnd = allPoints.length === 0 || viewEnd >= allPoints.length - 2;
              allPoints.push(newPt);
              if (allPoints.length > 2000) allPoints.shift();
              if (wasAtEnd) {
                const span = Math.max(4, viewEnd - viewStart);
                viewEnd = allPoints.length - 1;
                viewStart = (viewStart === 0 && allPoints.length - 2 <= span) ? 0 : Math.max(0, viewEnd - span);
              }
              renderCurrentView();
            }
          } catch (e) {}
        };
        ws.onclose = () => { setTimeout(initWebSocket, 3000); };
        ws.onerror = () => { ws.close(); };
      } catch (e) {}
    }

    initWebSocket();
    switchChartTab(activeTab);
    setInterval(loadChartData, 10000);
    window.addEventListener('resize', renderCurrentView);
  </script>
</body>
</html>`;
}

app.get(["/display/analytics", "/display/history", "/display/power-history"], (req, res) => {
  res.send(analyticsDisplayPage());
});

/* ---------- 23. Display Cards Gallery Overview ---------- */
app.get("/display", (req, res) => {
  const routes = [
    { path: "/display/production-mes", title: "MES Production & Batch Terminal", theme: "Amber Gold" },
    { path: "/display/analytics", title: "Historical Analytics (Power & Output Graphs)", theme: "Neon Emerald" },
    { path: "/display/products", title: "Product Counts (Batch + Lifetime)", theme: "Mint Green" },
    { path: "/display/conveyor", title: "Conveyor System (Power + Motor Switch)", theme: "Electric Purple" },
    { path: "/display/lighting", title: "Lighting & Power (Light W + Total W + Switch)", theme: "Golden Yellow" },
    { path: "/display/cooling-tower-1", title: "Cooling Tower 1 (Temp + Hum + Mist)", theme: "Electric Cyan" },
    { path: "/display/cooling-tower-2", title: "Cooling Tower 2 (Temp + Hum + Mist)", theme: "Royal Blue" },
    { path: "/display/laser", title: "Laser Safety Fence (All 4 Zones)", theme: "Hazard Red" },
    { path: "/display/switchyard-temp", title: "Switchyard Temp", theme: "Flame Orange" },
    { path: "/display/heater-status", title: "Industrial Heater", theme: "Ruby Crimson" },
    { path: "/display/person1", title: "Person 1 Servo", theme: "Indigo Navy" },
    { path: "/display/person2", title: "Person 2 Servo", theme: "Hot Pink" },
    { path: "/display/camera", title: "Security Camera", theme: "Gunmetal Slate" },
  ];

  res.send(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Factory Model - Display Cards Gallery</title>
  <style>
    body {
      background: #0b1120;
      color: #e2e8f0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      margin: 0;
      padding: 24px;
    }
    h1 {
      font-size: 26px;
      margin-bottom: 6px;
      color: #ffffff;
    }
    p {
      color: #94a3b8;
      margin-top: 0;
      margin-bottom: 24px;
    }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(330px, 1fr));
      gap: 20px;
    }
    .preview-card {
      background: #1e293b;
      border: 1px solid #334155;
      border-radius: 16px;
      padding: 16px;
      display: flex;
      flex-direction: column;
      gap: 12px;
      box-shadow: 0 4px 12px rgba(0,0,0,0.3);
    }
    .preview-card-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .preview-title {
      font-weight: 700;
      font-size: 15px;
      color: #f1f5f9;
    }
    .preview-theme {
      font-size: 11px;
      padding: 3px 8px;
      border-radius: 6px;
      background: #334155;
      color: #cbd5e1;
      font-weight: 600;
    }
    iframe {
      width: 100%;
      height: 180px;
      border: 0;
      border-radius: 12px;
      background: rgba(0,0,0,0.25);
    }
    .link-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 12px;
    }
    .link-row a {
      color: #38bdf8;
      text-decoration: none;
      word-break: break-all;
    }
    .link-row a:hover {
      text-decoration: underline;
    }
  </style>
</head>
<body>
  <h1>🏭 Factory Model — Glassmorphic Display Cards</h1>
  <p>Live Digital Twin & Cupola360 hotspot card routes with distinct color themes. Click any link to open full size.</p>
  <div class="grid">
    ${routes.map(r => `
      <div class="preview-card">
        <div class="preview-card-header">
          <span class="preview-title">${r.title}</span>
          <span class="preview-theme">${r.theme}</span>
        </div>
        <iframe src="${r.path}" loading="lazy"></iframe>
        <div class="link-row">
          <a href="${r.path}" target="_blank">${r.path} ↗</a>
        </div>
      </div>
    `).join("")}
  </div>
</body>
</html>`);
});


/* ============================================================
   WEBSOCKET
   ============================================================ */

wss.on("connection", (ws) => {

  ws.send(
    JSON.stringify({
      type: "state",
      state: deviceState
    })
  );

});


/* ============================================================
   STATIC DASHBOARD
   ============================================================ */

app.use(
  express.static(
    path.join(__dirname, "public")
  )
);


app.get("/", (req, res) => {

  res.sendFile(
    path.join(
      __dirname,
      "public",
      "index.html"
    )
  );

});


/* ============================================================
   SERVER
   ============================================================ */

server.listen(
  PORT,
  "0.0.0.0",
  () => {

    console.log(
      `Factory Model HTTP Backend running on port ${PORT}`
    );

    console.log(
      `ESP32: ${ESP32_URL}`
    );

    console.log(
      `Device: ${DEVICE_ID}`
    );

  }
);
