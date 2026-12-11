"use strict";

class DiagnosticHandler {
  constructor({ diagnosticStore, diskQueue, saveDurationMs = 250 }) {
    this.diagnosticStore = diagnosticStore;
    this.diskQueue = diskQueue;
    this.saveDurationMs = saveDurationMs;
    this.saves = [];
  }

  async save(supervisorToken, recordId, chunks) {
    const startedAt = Date.now();
    const savedChunks = [];
    try {
      for (const [index, chunk] of chunks.entries()) {
        const name = chunk.name ?? `chunk-${index}.log`;
        const data = typeof chunk.data === "string" ? chunk.data : JSON.stringify(chunk.data);
        savedChunks.push(await this.diagnosticStore.appendChunk(supervisorToken, recordId, name, data));
        if (chunk.delayMs) await delay(chunk.delayMs);
      }
      const record = this.diagnosticStore.finalize(supervisorToken, recordId, { complete: true });
      this.saves.push({ recordId, complete: true, startedAt, finishedAt: Date.now() });
      if (this.diskQueue) await this.diskQueue.drain();
      return record;
    } catch (err) {
      const record = this.diagnosticStore.finalize(supervisorToken, recordId, {
        complete: false,
        incompleteReason: err.message,
      });
      this.saves.push({ recordId, complete: false, error: err.message, startedAt, finishedAt: Date.now() });
      return record;
    }
  }

  stats() {
    return { saves: this.saves.length, incomplete: this.saves.filter((s) => !s.complete).length };
  }
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = { DiagnosticHandler };
