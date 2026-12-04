const Schedule = require("../model/dataRetentionScheduleModel");
const Run = require("../model/dataRetentionRunModel");
const { computeNextRunAt } = require("./dataRetentionJob");
const { startRun } = require("./dataRetentionRunner");

let ticking = false;

async function tickRetentionSchedules() {
  if (ticking) return;
  ticking = true;
  try {
    const already = await Run.exists({ status: "running" });
    if (already) return;
    const due = await Schedule.findOneAndUpdate(
      {
        enabled: true,
        running: { $ne: true },
        nextRunAt: { $lte: new Date() },
      },
      { $set: { running: true } },
      { new: true, sort: { nextRunAt: 1 } }
    );
    if (!due) return;

    const before = new Date();
    before.setDate(before.getDate() - Number(due.olderThanDays || 30));

    try {
      const run = await startRun({
        source: "schedule",
        scheduleId: due._id,
        mode: "archive",
        datasets: due.datasets,
        before: before.toISOString(),
        from: "",
        deviceId: due.deviceId || "",
        createdBy: "schedule",
      });
      due.lastRunAt = new Date();
      due.lastRunStatus = "running";
      due.lastRunMessage = `Started run ${run._id}`;
      due.lastRunResults = [];
    } catch (err) {
      due.lastRunAt = new Date();
      due.lastRunStatus = "error";
      due.lastRunMessage = err.message;
    }

    due.running = false;
    due.nextRunAt = computeNextRunAt(due, new Date(Date.now() + 60 * 1000));
    await due.save();
  } catch (err) {
    console.error("data retention schedule tick failed:", err.message);
  } finally {
    ticking = false;
  }
}

module.exports = { tickRetentionSchedules };
