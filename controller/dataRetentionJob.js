const mongoose = require("mongoose");
const eventV2 = require("../model/event_ventilator_collection_v2");
const alertV2 = require("../model/alert_ventilator_collection_v2");
const trendsV2 = require("../model/trends_ventilator_collection_v2");
const crashV2 = require("../model/logModelV2");

const DATASETS = {
  events: {
    label: "Events",
    live: "event_ventilator_collection_v2",
    archive: "event_ventilator_collection_v2_archive",
    model: eventV2,
    idField: "did",
  },
  alarms: {
    label: "Alarms",
    live: "alert_ventilator_collection_v2",
    archive: "alert_ventilator_collection_v2_archive",
    model: alertV2,
    idField: "did",
  },
  trends: {
    label: "Trends",
    live: "trends_ventilator_collection_v2",
    archive: "trends_ventilator_collection_v2_archive",
    model: trendsV2,
    idField: "did",
  },
  crashLogs: {
    label: "Crash logs",
    live: "crash_logs_ventilator_collections_v2",
    archive: "crash_logs_ventilator_collections_v2_archive",
    model: crashV2,
    idField: "deviceId",
  },
};

function archiveModel(sourceModel, collectionName) {
  const name = `${collectionName}_model`;
  if (mongoose.models[name]) return mongoose.models[name];
  return mongoose.model(name, sourceModel.schema, collectionName);
}

function parseDate(value) {
  if (!value) return null;
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? null : d;
}

function buildFilter({ before, from, deviceId, idField }) {
  const beforeDate = parseDate(before);
  if (!beforeDate) {
    throw new Error("Provide a valid cutoff date (before).");
  }
  const filter = { createdAt: { $lt: beforeDate } };
  const fromDate = parseDate(from);
  if (fromDate) filter.createdAt.$gte = fromDate;
  if (deviceId) filter[idField] = String(deviceId).trim();
  return { filter, beforeDate, fromDate };
}

async function summarizeOne({ key, before, from, deviceId }) {
  const spec = DATASETS[key];
  if (!spec) return null;
  const { filter } = buildFilter({ before, from, deviceId, idField: spec.idField });
  const archive = archiveModel(spec.model, spec.archive);
  const liveTotal = await spec.model.estimatedDocumentCount();
  const matchCount = await spec.model.countDocuments(filter);
  const archiveCount = await archive.estimatedDocumentCount();
  const oldest = await spec.model
    .findOne(filter)
    .sort({ createdAt: 1 })
    .select({ createdAt: 1 })
    .lean();
  return {
    key,
    label: spec.label,
    liveCollection: spec.live,
    archiveCollection: spec.archive,
    liveTotal,
    matchCount,
    archiveCount,
    oldest: oldest?.createdAt || null,
  };
}

function isTransientMongoError(err) {
  const text = `${err?.name || ""} ${err?.message || err}`;
  return /MongoNetwork|MongoServerSelection|MongoTimeout|ETIMEDOUT|ECONNRESET|ENOTFOUND|EAI_AGAIN|interrupted at shutdown|pool is draining|topology was destroyed|socket hang up|timed out/i.test(
    text
  );
}

async function withMongoRetry(work, onRetry) {
  let lastErr;
  for (let attempt = 1; attempt <= 8; attempt += 1) {
    try {
      return await work();
    } catch (err) {
      lastErr = err;
      if (!isTransientMongoError(err) || attempt === 8) throw err;
      if (onRetry) {
        await onRetry({
          attempt,
          message: err.message,
          waitMs: 2000 * attempt,
        });
      }
      await new Promise((resolve) => setTimeout(resolve, 2000 * attempt));
    }
  }
  throw lastErr;
}

async function runBatches({ spec, filter, mode, total, onProgress, onRetry }) {
  const archive = archiveModel(spec.model, spec.archive);
  const batchSize = spec.key === "trends" ? 200 : 400;
  let moved = 0;
  let deleted = 0;
  let batches = 0;

  while (true) {
    const batch = await withMongoRetry(
      () => spec.model.find(filter).sort({ _id: 1 }).limit(batchSize).lean(),
      onRetry
    );
    if (!batch.length) break;
    batches += 1;
    const ids = batch.map((doc) => doc._id);

    if (mode === "archive") {
      try {
        await withMongoRetry(
          () => archive.collection.insertMany(batch, { ordered: false }),
          onRetry
        );
      } catch (err) {
        const isDup =
          err.code === 11000 ||
          (err.writeErrors && err.writeErrors.every((e) => e.code === 11000));
        if (!isDup) throw err;
      }
      moved += batch.length;
    }

    const removed = await withMongoRetry(
      () => spec.model.deleteMany({ _id: { $in: ids } }),
      onRetry
    );
    deleted += removed.deletedCount || 0;

    if (onProgress) {
      await onProgress({
        key: spec.key,
        label: spec.label,
        mode,
        moved,
        deleted,
        total,
        remaining: Math.max(0, (total || 0) - deleted),
        batch: batches,
        lastBatchSize: batch.length,
      });
    }
  }

  return { moved, deleted, batches, hasMore: false };
}

async function executeRetention({ mode, datasets, before, from, deviceId, onEvent }) {
  const emit = onEvent || (async () => {});
  await emit("start", { mode, datasets, before });
  const results = [];

  for (const key of datasets) {
    const spec = DATASETS[key];
    if (!spec) continue;
    spec.key = key;
    const { filter } = buildFilter({
      before,
      from,
      deviceId,
      idField: spec.idField,
    });
    await emit("dataset", { key, label: spec.label, total: 0, status: "counting" });
    const total = await withMongoRetry(
      () => spec.model.countDocuments(filter),
      async (info) => emit("retry", { key, ...info })
    );
    await emit("dataset", { key, label: spec.label, total, status: "starting" });
    const stats = await runBatches({
      spec,
      filter,
      mode,
      total,
      onProgress: async (progress) => emit("progress", progress),
      onRetry: async (info) => emit("retry", { key, ...info }),
    });
    const row = {
      key,
      label: spec.label,
      liveCollection: spec.live,
      archiveCollection: spec.archive,
      total,
      ...stats,
    };
    results.push(row);
    await emit("dataset", { ...row, status: "done" });
  }

  const message =
    mode === "archive"
      ? "Transfer finished. Matching rows are in the archive collections."
      : "Delete finished. Matching rows were removed from live collections.";
  await emit("done", { mode, results, message });
  return { results, message };
}

function atIst(year, month, day, hour) {
  const mm = String(month).padStart(2, "0");
  const dd = String(day).padStart(2, "0");
  const hh = String(hour).padStart(2, "0");
  return new Date(`${year}-${mm}-${dd}T${hh}:00:00+05:30`);
}

function istParts(date = new Date()) {
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat("en-US", {
      timeZone: "Asia/Kolkata",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      weekday: "short",
      hourCycle: "h23",
    })
      .formatToParts(date)
      .map((p) => [p.type, p.value])
  );
  const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
  return {
    year: Number(parts.year),
    month: Number(parts.month),
    day: Number(parts.day),
    hour: Number(parts.hour),
    weekday: weekdayMap[parts.weekday],
  };
}

function addIstDays(year, month, day, days) {
  const utc = Date.UTC(year, month - 1, day + days);
  const shifted = new Date(utc + 5.5 * 60 * 60 * 1000);
  return {
    year: shifted.getUTCFullYear(),
    month: shifted.getUTCMonth() + 1,
    day: shifted.getUTCDate(),
  };
}

function computeNextRunAt(schedule, fromDate = new Date()) {
  const hour = Number(schedule.hour ?? 2);
  const now = fromDate;
  let cursor = istParts(now);
  let candidate = atIst(cursor.year, cursor.month, cursor.day, hour);
  if (candidate <= now) {
    const next = addIstDays(cursor.year, cursor.month, cursor.day, 1);
    candidate = atIst(next.year, next.month, next.day, hour);
    cursor = { ...cursor, ...next, weekday: (cursor.weekday + 1) % 7 };
  }

  if (schedule.frequency === "daily") return candidate;

  if (schedule.frequency === "weekly") {
    const want = Number(schedule.weekday ?? 0);
    for (let i = 0; i < 8; i += 1) {
      const parts = istParts(candidate);
      if (parts.weekday === want && parts.hour === hour) return candidate;
      const next = addIstDays(parts.year, parts.month, parts.day, 1);
      candidate = atIst(next.year, next.month, next.day, hour);
    }
  }

  if (schedule.frequency === "monthly") {
    const wantDay = Math.min(28, Number(schedule.monthDay || 1));
    for (let i = 0; i < 62; i += 1) {
      const parts = istParts(candidate);
      if (parts.day === wantDay && parts.hour === hour) return candidate;
      const next = addIstDays(parts.year, parts.month, parts.day, 1);
      candidate = atIst(next.year, next.month, next.day, hour);
    }
  }

  return candidate;
}

module.exports = {
  DATASETS,
  buildFilter,
  summarizeOne,
  executeRetention,
  computeNextRunAt,
};
