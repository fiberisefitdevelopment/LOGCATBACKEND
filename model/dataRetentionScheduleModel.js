const mongoose = require("mongoose");

const dataRetentionScheduleSchema = new mongoose.Schema(
  {
    name: { type: String, required: true, trim: true },
    enabled: { type: Boolean, default: true },
    running: { type: Boolean, default: false },
    mode: { type: String, enum: ["archive"], default: "archive" },
    datasets: { type: [String], default: ["events", "alarms", "trends"] },
    olderThanDays: { type: Number, required: true, min: 7, max: 3650 },
    deviceId: { type: String, default: "" },
    frequency: { type: String, enum: ["daily", "weekly", "monthly"], required: true },
    hour: { type: Number, default: 2, min: 0, max: 23 },
    weekday: { type: Number, default: 0, min: 0, max: 6 },
    monthDay: { type: Number, default: 1, min: 1, max: 28 },
    timezone: { type: String, default: "Asia/Kolkata" },
    nextRunAt: { type: Date, default: null },
    lastRunAt: { type: Date, default: null },
    lastRunStatus: { type: String, default: "" },
    lastRunMessage: { type: String, default: "" },
    lastRunResults: { type: Array, default: [] },
    createdBy: { type: String, default: "" },
  },
  { timestamps: true }
);

dataRetentionScheduleSchema.index({ enabled: 1, nextRunAt: 1, running: 1 });

module.exports = mongoose.model(
  "data_retention_schedule",
  dataRetentionScheduleSchema
);
