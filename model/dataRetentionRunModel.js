const mongoose = require("mongoose");

const datasetProgressSchema = new mongoose.Schema(
  {
    label: String,
    total: { type: Number, default: 0 },
    done: { type: Number, default: 0 },
    moved: { type: Number, default: 0 },
  },
  { _id: false }
);

const dataRetentionRunSchema = new mongoose.Schema(
  {
    source: { type: String, enum: ["manual", "schedule"], default: "manual" },
    scheduleId: { type: mongoose.Schema.Types.ObjectId, default: null },
    retriedFrom: { type: mongoose.Schema.Types.ObjectId, default: null },
    mode: { type: String, enum: ["archive", "delete"], required: true },
    datasets: { type: [String], default: [] },
    before: { type: String, default: "" },
    from: { type: String, default: "" },
    deviceId: { type: String, default: "" },
    status: {
      type: String,
      enum: ["queued", "running", "success", "error", "interrupted"],
      default: "queued",
    },
    message: { type: String, default: "" },
    progress: { type: Map, of: datasetProgressSchema, default: {} },
    lines: { type: [String], default: [] },
    results: { type: Array, default: [] },
    startedAt: { type: Date, default: null },
    finishedAt: { type: Date, default: null },
    lastHeartbeatAt: { type: Date, default: Date.now },
    createdBy: { type: String, default: "" },
  },
  { timestamps: true }
);

dataRetentionRunSchema.index({ createdAt: -1 });
dataRetentionRunSchema.index({ status: 1, lastHeartbeatAt: 1 });

module.exports = mongoose.model("data_retention_run", dataRetentionRunSchema);
