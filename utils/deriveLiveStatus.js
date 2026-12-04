const moment = require("moment-timezone");

const IST = "Asia/Kolkata";
const ONLINE_WINDOW_MS = 15 * 60 * 1000;

function parseLastActive(value) {
  if (value instanceof Date && !Number.isNaN(value.getTime())) return value;
  if (value == null || value === "" || value === "--") return null;

  const raw = String(value).trim();
  const ymd = raw.match(
    /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?/
  );
  if (ymd) {
    return moment
      .tz(
        `${ymd[1]}-${ymd[2]}-${ymd[3]} ${ymd[4]}:${ymd[5]}:${ymd[6] || "00"}`,
        "YYYY-MM-DD HH:mm:ss",
        IST
      )
      .toDate();
  }

  const dmy = raw.match(
    /^(\d{2})-(\d{2})-(\d{4})[ T](\d{2}):(\d{2})(?::(\d{2}))?/
  );
  if (dmy) {
    return moment
      .tz(
        `${dmy[1]}-${dmy[2]}-${dmy[3]} ${dmy[4]}:${dmy[5]}:${dmy[6] || "00"}`,
        "DD-MM-YYYY HH:mm:ss",
        IST
      )
      .toDate();
  }

  const iso = new Date(raw);
  return Number.isNaN(iso.getTime()) ? null : iso;
}

function latestSeenAt(...values) {
  let latest = null;
  for (const value of values) {
    const parsed = parseLastActive(value);
    if (parsed && (!latest || parsed > latest)) latest = parsed;
  }
  return latest;
}

function formatLastActiveStamp(date) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) return "";
  return moment(date).tz(IST).format("YYYY-MM-DD HH:mm:ss");
}

function deriveLiveStatus(lastActive, storedMessage, extraSeen) {
  const extras = Array.isArray(extraSeen)
    ? extraSeen
    : extraSeen != null
    ? [extraSeen]
    : [];
  const seenAt = latestSeenAt(lastActive, ...extras);
  const online = !!(seenAt && Date.now() - seenAt.getTime() <= ONLINE_WINDOW_MS);
  const stored = String(storedMessage || "").toUpperCase();
  const displayLastActive = seenAt
    ? formatLastActiveStamp(seenAt)
    : lastActive || "";

  if (!online) {
    return {
      message: "INACTIVE",
      liveStatus: "OFFLINE",
      liveLabel: "Offline",
      lastActive: displayLastActive,
      lastSeenAt: seenAt ? seenAt.toISOString() : null,
    };
  }

  if (stored === "INACTIVE") {
    return {
      message: "INACTIVE",
      liveStatus: "STANDBY",
      liveLabel: "Standby",
      lastActive: displayLastActive,
      lastSeenAt: seenAt.toISOString(),
    };
  }

  return {
    message: "ACTIVE",
    liveStatus: "ACTIVE",
    liveLabel: "Active",
    lastActive: displayLastActive,
    lastSeenAt: seenAt.toISOString(),
  };
}

function applyLiveStatus(doc = {}) {
  const trendAt =
    doc.latestTrendAt ||
    (Array.isArray(doc.latestTrend) ? doc.latestTrend[0]?.createdAt : null);
  const eventAt =
    doc.latestEventAt ||
    (Array.isArray(doc.latestEvent) ? doc.latestEvent[0]?.createdAt : null);
  const live = deriveLiveStatus(doc.lastActive, doc.message, [
    trendAt,
    eventAt,
  ]);
  return { ...doc, ...live };
}

function isTruthyLocked(isLocked) {
  return (
    isLocked === true ||
    isLocked === 1 ||
    isLocked === "1" ||
    String(isLocked).toLowerCase() === "true"
  );
}

function resolveDeviceLock(doc = {}) {
  const info = Array.isArray(doc.deviceInfo) ? doc.deviceInfo[0] : doc.deviceInfo || {};
  const isLocked = info?.isLocked ?? doc.isLocked;
  const lockedStatus = String(info?.lockedStatus || doc.lockedStatus || "").trim();
  const key = lockedStatus.toLowerCase();
  if (key.includes("unlock pending")) {
    return { locked: false, label: "Unlock Pending" };
  }
  if (key.includes("lock pending")) {
    return { locked: true, label: "Lock Pending" };
  }
  if (key === "locked") return { locked: true, label: "Locked" };
  if (key === "unlocked") return { locked: false, label: "Unlocked" };
  const locked = isTruthyLocked(isLocked);
  return { locked, label: locked ? "Locked" : "Unlocked" };
}

function nowLastActiveStamp() {
  return moment().tz(IST).format("YYYY-MM-DD HH:mm:ss");
}

module.exports = {
  ONLINE_WINDOW_MS,
  parseLastActive,
  latestSeenAt,
  deriveLiveStatus,
  applyLiveStatus,
  resolveDeviceLock,
  isTruthyLocked,
  nowLastActiveStamp,
};
