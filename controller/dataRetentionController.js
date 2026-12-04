const Joi = require("joi");
const Schedule = require("../model/dataRetentionScheduleModel");
const {
  DATASETS,
  summarizeOne,
  computeNextRunAt,
} = require("./dataRetentionJob");
const {
  startRun,
  retryRun,
  listRuns,
  getRun,
  subscribe,
} = require("./dataRetentionRunner");

function fail(res, statusCode, message) {
  return res.status(statusCode).json({
    statusCode,
    statusValue: "FAIL",
    message,
    data: {},
  });
}

function writeEvent(res, event, payload) {
  res.write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);
  if (typeof res.flush === "function") res.flush();
}

function openStream(res) {
  res.status(200);
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");
  if (typeof res.flushHeaders === "function") res.flushHeaders();
  res.write(`:${" ".repeat(2048)}\n\n`);
}

const listDatasets = async (req, res) => {
  try {
    const data = Object.entries(DATASETS).map(([key, item]) => ({
      key,
      label: item.label,
      liveCollection: item.live,
      archiveCollection: item.archive,
    }));
    return res.status(200).json({ statusCode: 200, statusValue: "SUCCESS", data });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const summary = async (req, res) => {
  try {
    const before = req.query.before;
    const from = req.query.from;
    const deviceId = req.query.deviceId;
    const keys = String(req.query.datasets || "events,alarms,trends,crashLogs")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);

    const stream = String(req.query.stream || "") === "1" ||
      String(req.headers.accept || "").includes("text/event-stream");

    if (stream) {
      openStream(res);
      writeEvent(res, "start", {
        before,
        from: from || null,
        deviceId: deviceId || null,
        datasets: keys,
      });
      const rows = [];
      for (const key of keys) {
        if (!DATASETS[key]) continue;
        writeEvent(res, "counting", {
          key,
          label: DATASETS[key].label,
          message: `Calculating ${DATASETS[key].label}…`,
        });
        const row = await summarizeOne({ key, before, from, deviceId });
        rows.push(row);
        writeEvent(res, "row", row);
      }
      writeEvent(res, "done", {
        before,
        from: from || null,
        deviceId: deviceId || null,
        rows,
      });
      return res.end();
    }

    const rows = [];
    for (const key of keys) {
      const row = await summarizeOne({ key, before, from, deviceId });
      if (row) rows.push(row);
    }
    return res.status(200).json({
      statusCode: 200,
      statusValue: "SUCCESS",
      data: { before, from: from || null, deviceId: deviceId || null, rows },
    });
  } catch (err) {
    if (res.headersSent) {
      writeEvent(res, "error", { message: err.message });
      return res.end();
    }
    return fail(res, 400, err.message);
  }
};

const runRetention = async (req, res) => {
  try {
    const schema = Joi.object({
      mode: Joi.string().valid("archive", "delete").required(),
      datasets: Joi.array().items(Joi.string()).min(1).required(),
      before: Joi.string().required(),
      from: Joi.string().allow("", null),
      deviceId: Joi.string().allow("", null),
      confirm: Joi.string().allow("", null),
    });
    const { error, value } = schema.validate(req.body);
    if (error) return fail(res, 400, error.details[0].message);
    if (value.mode === "delete" && value.confirm !== "DELETE") {
      return fail(res, 400, "Type DELETE in confirm to permanently remove rows.");
    }

    const run = await startRun({
      source: "manual",
      mode: value.mode,
      datasets: value.datasets,
      before: value.before,
      from: value.from || "",
      deviceId: value.deviceId || "",
      createdBy: req.user?._id || req.user?.id || "",
    });
    return res.status(202).json({
      statusCode: 202,
      statusValue: "SUCCESS",
      message: "Job started on the server",
      data: { jobId: String(run._id) },
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const listRetentionRuns = async (req, res) => {
  try {
    const data = await listRuns(50);
    return res.status(200).json({ statusCode: 200, statusValue: "SUCCESS", data });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const getRetentionRun = async (req, res) => {
  try {
    const data = await getRun(req.params.id);
    if (!data) return fail(res, 404, "Run not found");
    return res.status(200).json({ statusCode: 200, statusValue: "SUCCESS", data });
  } catch (err) {
    return fail(res, 400, err.message);
  }
};

const streamRetentionRun = async (req, res) => {
  try {
    const data = await getRun(req.params.id);
    if (!data) return fail(res, 404, "Run not found");
    openStream(res);
    writeEvent(res, "snapshot", data);
    if (["success", "error", "interrupted"].includes(data.status)) {
      writeEvent(res, data.status === "success" ? "done" : "error", {
        message: data.message,
        results: data.results || [],
      });
      return res.end();
    }
    const unsubscribe = subscribe(req.params.id, (event, payload) => {
      writeEvent(res, event, payload);
      if (event === "done" || event === "error") {
        unsubscribe();
        res.end();
      }
    });
    const heartbeat = setInterval(() => {
      try {
        res.write(`: ping\n\n`);
        if (typeof res.flush === "function") res.flush();
      } catch (err) {
        clearInterval(heartbeat);
      }
    }, 15000);
    req.on("close", () => {
      clearInterval(heartbeat);
      unsubscribe();
    });
  } catch (err) {
    if (res.headersSent) {
      writeEvent(res, "error", { message: err.message });
      return res.end();
    }
    return fail(res, 500, err.message);
  }
};

const retryRetentionRun = async (req, res) => {
  try {
    const run = await retryRun(req.params.id);
    if (!run) return fail(res, 404, "Run not found");
    return res.status(202).json({
      statusCode: 202,
      statusValue: "SUCCESS",
      message: "Retry started",
      data: { jobId: String(run._id) },
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const listSchedules = async (req, res) => {
  try {
    const rows = await Schedule.find({}).sort({ createdAt: -1 }).lean();
    return res.status(200).json({ statusCode: 200, statusValue: "SUCCESS", data: rows });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const createSchedule = async (req, res) => {
  try {
    const schema = Joi.object({
      name: Joi.string().trim().min(2).max(80).required(),
      datasets: Joi.array().items(Joi.string()).min(1).required(),
      olderThanDays: Joi.number().integer().min(7).max(3650).required(),
      deviceId: Joi.string().allow("", null),
      frequency: Joi.string().valid("daily", "weekly", "monthly").required(),
      hour: Joi.number().integer().min(0).max(23).default(2),
      weekday: Joi.number().integer().min(0).max(6).default(0),
      monthDay: Joi.number().integer().min(1).max(28).default(1),
      enabled: Joi.boolean().default(true),
    });
    const { error, value } = schema.validate(req.body);
    if (error) return fail(res, 400, error.details[0].message);
    const doc = await Schedule.create({
      ...value,
      mode: "archive",
      deviceId: value.deviceId || "",
      createdBy: req.user?._id || req.user?.id || "",
      nextRunAt: computeNextRunAt(value),
    });
    return res.status(201).json({ statusCode: 201, statusValue: "SUCCESS", data: doc });
  } catch (err) {
    return fail(res, 400, err.message);
  }
};

const updateSchedule = async (req, res) => {
  try {
    const schema = Joi.object({
      name: Joi.string().trim().min(2).max(80),
      datasets: Joi.array().items(Joi.string()).min(1),
      olderThanDays: Joi.number().integer().min(7).max(3650),
      deviceId: Joi.string().allow("", null),
      frequency: Joi.string().valid("daily", "weekly", "monthly"),
      hour: Joi.number().integer().min(0).max(23),
      weekday: Joi.number().integer().min(0).max(6),
      monthDay: Joi.number().integer().min(1).max(28),
      enabled: Joi.boolean(),
    });
    const { error, value } = schema.validate(req.body);
    if (error) return fail(res, 400, error.details[0].message);
    const current = await Schedule.findById(req.params.id);
    if (!current) return fail(res, 404, "Schedule not found");
    Object.assign(current, value);
    if (value.deviceId !== undefined) current.deviceId = value.deviceId || "";
    current.nextRunAt = current.enabled ? computeNextRunAt(current) : current.nextRunAt;
    if (value.enabled === false) current.running = false;
    await current.save();
    return res.status(200).json({ statusCode: 200, statusValue: "SUCCESS", data: current });
  } catch (err) {
    return fail(res, 400, err.message);
  }
};

const deleteSchedule = async (req, res) => {
  try {
    const removed = await Schedule.findByIdAndDelete(req.params.id);
    if (!removed) return fail(res, 404, "Schedule not found");
    return res.status(200).json({
      statusCode: 200,
      statusValue: "SUCCESS",
      message: "Schedule removed",
      data: {},
    });
  } catch (err) {
    return fail(res, 400, err.message);
  }
};

module.exports = {
  listDatasets,
  summary,
  runRetention,
  listRetentionRuns,
  getRetentionRun,
  streamRetentionRun,
  retryRetentionRun,
  listSchedules,
  createSchedule,
  updateSchedule,
  deleteSchedule,
};
