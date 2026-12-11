"use strict";

const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");

function makeTempDir(prefix = "wd-test-") {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

async function settle(ms = 30) {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = { makeTempDir, settle };
