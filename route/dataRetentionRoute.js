const express = require("express");
const router = express.Router();
const { isAuth, isSuperAdmin } = require("../middleware/authMiddleware.js");
const dataRetentionController = require("../controller/dataRetentionController.js");

router.get("/datasets", isAuth, isSuperAdmin, dataRetentionController.listDatasets);
router.get("/summary", isAuth, isSuperAdmin, dataRetentionController.summary);
router.post("/run", isAuth, isSuperAdmin, dataRetentionController.runRetention);
router.get("/runs", isAuth, isSuperAdmin, dataRetentionController.listRetentionRuns);
router.get("/runs/:id/events", isAuth, isSuperAdmin, dataRetentionController.streamRetentionRun);
router.post("/runs/:id/retry", isAuth, isSuperAdmin, dataRetentionController.retryRetentionRun);
router.get("/runs/:id", isAuth, isSuperAdmin, dataRetentionController.getRetentionRun);
router.get("/schedules", isAuth, isSuperAdmin, dataRetentionController.listSchedules);
router.post("/schedules", isAuth, isSuperAdmin, dataRetentionController.createSchedule);
router.put("/schedules/:id", isAuth, isSuperAdmin, dataRetentionController.updateSchedule);
router.delete("/schedules/:id", isAuth, isSuperAdmin, dataRetentionController.deleteSchedule);

module.exports = router;
