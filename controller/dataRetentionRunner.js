const Run = require("../model/dataRetentionRunModel");
const { executeRetention } = require("./dataRetentionJob");

const listeners = new Map();
const inFlight = new Set();

function serializeRun(doc) {
  return doc.toObject({ flattenMaps: true });
}

function emitToListeners(id, event, payload) {
  const set = listeners.get(String(id));
  if (!set) return;
  set.forEach((write) => {
    try {
      write(event, payload);
    } catch (err) {
      /* client gone */
    }
  });
}

function pushLine(run, line) {
  run.lines.push(line);
  if (run.lines.length > 60) run.lines = run.lines.slice(-60);
}

function setProgress(run, key, patch) {
  if (!run.progress || typeof run.progress.get !== "function") {
    run.progress = new Map();
  }
  const current = run.progress.get(key) || {};
  run.progress.set(key, {
    label: patch.label || current.label || key,
    total: patch.total ?? current.total ?? 0,
    done: patch.done ?? current.done ?? 0,
    moved: patch.moved ?? current.moved ?? 0,
  });
}

async function persistEvent(run, event, payload) {
  if (event === "dataset" && payload.status === "counting") {
    setProgress(run, payload.key, { label: payload.label, total: 0, done: 0 });
    pushLine(run, `${payload.label}: counting matching rows…`);
  }
  if (event === "dataset" && payload.status === "starting") {
    setProgress(run, payload.key, { label: payload.label, total: payload.total || 0, done: 0 });
    pushLine(run, `${payload.label}: ${payload.total || 0} rows to process`);
  }
  if (event === "progress") {
    setProgress(run, payload.key, {
      label: payload.label,
      total: payload.total || 0,
      done: payload.deleted || 0,
      moved: payload.moved || 0,
    });
    pushLine(
      run,
      `${payload.label}: batch ${payload.batch} — ${payload.deleted}/${payload.total}`
    );
  }
  if (event === "dataset" && payload.status === "done") {
    setProgress(run, payload.key, {
      label: payload.label,
      total: payload.total || payload.deleted || 0,
      done: payload.deleted || 0,
      moved: payload.moved || 0,
    });
    pushLine(run, `${payload.label}: finished`);
  }
  if (event === "retry") {
    pushLine(
      run,
      `Network hiccup on ${payload.key || "Mongo"} (try ${payload.attempt}). Waiting ${Math.round(
        (payload.waitMs || 0) / 1000
      )}s then retrying…`
    );
  }
  if (event === "done") {
    run.status = "success";
    run.message = payload.message || "Finished";
    run.results = payload.results || [];
    run.finishedAt = new Date();
    pushLine(run, run.message);
  }
  if (event === "error") {
    run.status = "error";
    run.message = payload.message || "Job failed";
    run.finishedAt = new Date();
    pushLine(run, run.message);
  }
  run.lastHeartbeatAt = new Date();
  await run.save();
  emitToListeners(run._id, event, payload);
  emitToListeners(run._id, "snapshot", serializeRun(run));
}

async function executeSavedRun(run) {
  const id = String(run._id);
  if (inFlight.has(id)) return run;
  inFlight.add(id);
  run.status = "running";
  run.startedAt = run.startedAt || new Date();
  run.lastHeartbeatAt = new Date();
  await run.save();
  emitToListeners(id, "snapshot", serializeRun(run));

  try {
    await executeRetention({
      mode: run.mode,
      datasets: run.datasets,
      before: run.before,
      from: run.from,
      deviceId: run.deviceId,
      onEvent: async (event, payload) => persistEvent(run, event, payload),
    });
  } catch (err) {
    await persistEvent(run, "error", { message: err.message });
  } finally {
    inFlight.delete(id);
  }
  return run;
}

async function startRun(params) {
  const progress = {};
  (params.datasets || []).forEach((key) => {
    progress[key] = { label: key, total: 0, done: 0, moved: 0 };
  });
  const run = await Run.create({
    source: params.source || "manual",
    scheduleId: params.scheduleId || null,
    retriedFrom: params.retriedFrom || null,
    mode: params.mode,
    datasets: params.datasets,
    before: params.before,
    from: params.from || "",
    deviceId: params.deviceId || "",
    status: "running",
    message: "Started",
    progress,
    lines: ["Job started on the server. It keeps running even if this browser disconnects."],
    startedAt: new Date(),
    lastHeartbeatAt: new Date(),
    createdBy: params.createdBy || "",
  });
  setImmediate(() => {
    executeSavedRun(run).catch((err) => console.error("retention run failed", err.message));
  });
  return run;
}

async function retryRun(id) {
  const previous = await Run.findById(id);
  if (!previous) return null;
  if (previous.status === "running" && inFlight.has(String(previous._id))) {
    return previous;
  }
  if (previous.status === "success") return previous;
  if (previous.status === "running") {
    previous.status = "interrupted";
    previous.message = "Worker was no longer running this job. Retrying remaining rows.";
    previous.finishedAt = new Date();
    await previous.save();
  }
  return startRun({
    source: previous.source,
    scheduleId: previous.scheduleId,
    retriedFrom: previous._id,
    mode: previous.mode,
    datasets: previous.datasets,
    before: previous.before,
    from: previous.from,
    deviceId: previous.deviceId,
    createdBy: previous.createdBy,
  });
}

async function listRuns(limit = 40) {
  const rows = await Run.find({}).sort({ createdAt: -1 }).limit(limit).lean();
  return rows.map((row) => ({
    ...row,
    progress:
      row.progress && typeof row.progress === "object" && !(row.progress instanceof Map)
        ? row.progress
        : Object.fromEntries(row.progress || []),
  }));
}

async function getRun(id) {
  const row = await Run.findById(id).lean();
  if (!row) return null;
  return {
    ...row,
    progress:
      row.progress && typeof row.progress === "object" && !(row.progress instanceof Map)
        ? row.progress
        : Object.fromEntries(row.progress || []),
  };
}

function subscribe(id, write) {
  const key = String(id);
  if (!listeners.has(key)) listeners.set(key, new Set());
  listeners.get(key).add(write);
  return () => {
    const set = listeners.get(key);
    if (!set) return;
    set.delete(write);
    if (!set.size) listeners.delete(key);
  };
}

async function recoverStaleRuns() {
  const cutoff = new Date(Date.now() - 3 * 60 * 1000);
  await Run.updateMany(
    {
      status: "running",
      lastHeartbeatAt: { $lt: cutoff },
    },
    {
      $set: {
        status: "interrupted",
        message: "Server lost this job. Use Retry to continue from remaining rows.",
        finishedAt: new Date(),
      },
    }
  );
}

module.exports = {
  startRun,
  retryRun,
  listRuns,
  getRun,
  subscribe,
  serializeRun,
  recoverStaleRuns,
  executeSavedRun,
};
