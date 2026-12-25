export class ServerMetrics {
  private readonly startTimeMs = Date.now();
  private totalRequests = 0;
  private totalErrors = 0;
  private syncFailures = 0;
  private conflictCount = 0;
  private cacheHits = 0;
  private cacheMisses = 0;
  private dbQueries = 0;
  private dbErrors = 0;
  private dbTotalMs = 0;
  private snapshotRequests = 0;
  private snapshot304Count = 0;
  private readonly recentLatenciesMs: number[] = [];
  private readonly recentRequestTimestamps: number[] = [];
  private prevCpu = process.cpuUsage();
  private prevCpuTime = Date.now();

  recordRequest(durationMs: number, statusCode: number): void {
    const now = Date.now();
    this.totalRequests += 1;
    if (statusCode >= 500) {
      this.totalErrors += 1;
    }
    this.recentLatenciesMs.push(durationMs);
    if (this.recentLatenciesMs.length > 2000) {
      this.recentLatenciesMs.shift();
    }
    this.recentRequestTimestamps.push(now);
    const cutoff = now - 10_000;
    while (
      this.recentRequestTimestamps.length > 0 &&
      this.recentRequestTimestamps[0] < cutoff
    ) {
      this.recentRequestTimestamps.shift();
    }
  }

  recordDbQuery(durationMs: number): void {
    this.dbQueries += 1;
    this.dbTotalMs += durationMs;
  }

  recordDbError(): void {
    this.dbErrors += 1;
  }

  recordSnapshotRequest(is304 = false): void {
    this.snapshotRequests += 1;
    if (is304) this.snapshot304Count += 1;
  }

  recordCacheHit(): void {
    this.cacheHits += 1;
  }

  recordCacheMiss(): void {
    this.cacheMisses += 1;
  }

  recordSyncFailure(): void {
    this.syncFailures += 1;
  }

  recordConflict(): void {
    this.conflictCount += 1;
  }

  snapshot(
    activeWebSockets: number,
    businessesConnected: number,
    connectedDevices = activeWebSockets,
  ) {
    const sorted = [...this.recentLatenciesMs].sort((a, b) => a - b);
    const pct = (p: number) => {
      if (sorted.length === 0) return 0;
      const idx = Math.min(
        sorted.length - 1,
        Math.floor((p / 100) * sorted.length),
      );
      return Number(sorted[idx].toFixed(2));
    };
    const avg =
      sorted.length === 0
        ? 0
        : Number(
            (sorted.reduce((s, v) => s + v, 0) / sorted.length).toFixed(2),
          );

    const now = Date.now();
    const cutoff = now - 10_000;
    const recentCount = this.recentRequestTimestamps.filter(
      (t) => t >= cutoff,
    ).length;
    const rps = Number((recentCount / 10).toFixed(2));

    const mem = process.memoryUsage();
    const cpuDelta = process.cpuUsage(this.prevCpu);
    const wallMs = Math.max(1, now - this.prevCpuTime);
    const cpuPct = Number(
      (((cpuDelta.user + cpuDelta.system) / 1000 / wallMs) * 100).toFixed(1),
    );
    this.prevCpu = process.cpuUsage();
    this.prevCpuTime = now;

    const totalCache = this.cacheHits + this.cacheMisses;
    return {
      uptimeSeconds: Math.floor((now - this.startTimeMs) / 1000),
      activeWebSockets,
      connectedDevices,
      businessesConnected,
      totalRequests: this.totalRequests,
      requestsPerSecond: rps,
      avgLatencyMs: avg,
      p95LatencyMs: pct(95),
      p99LatencyMs: pct(99),
      errorRatePct:
        this.totalRequests === 0
          ? 0
          : Number(((this.totalErrors / this.totalRequests) * 100).toFixed(2)),
      dbQueryCount: this.dbQueries,
      dbErrors: this.dbErrors,
      avgDbLatencyMs:
        this.dbQueries === 0
          ? 0
          : Number((this.dbTotalMs / this.dbQueries).toFixed(2)),
      cacheHitRatePct:
        totalCache === 0
          ? 100
          : Number(((this.cacheHits / totalCache) * 100).toFixed(1)),
      snapshotRequests: this.snapshotRequests,
      snapshot304Count: this.snapshot304Count,
      syncFailures: this.syncFailures,
      failedMutations: this.syncFailures,
      conflictCount: this.conflictCount,
      memoryRssMb: Number((mem.rss / (1024 * 1024)).toFixed(1)),
      heapUsedMb: Number((mem.heapUsed / (1024 * 1024)).toFixed(1)),
      cpuPercent: cpuPct,
    };
  }
}
