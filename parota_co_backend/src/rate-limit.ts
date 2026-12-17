import type { NextFunction, Request, Response } from 'express';

interface Bucket {
  count: number;
  resetAt: number;
}

export class SlidingRateLimiter {
  private readonly buckets = new Map<string, Bucket>();

  constructor(
    private readonly windowMs: number,
    private readonly maxRequests: number,
  ) {}

  allow(key: string): { allowed: boolean; retryAfterSec: number } {
    const now = Date.now();
    const cur = this.buckets.get(key);
    if (!cur || cur.resetAt <= now) {
      this.buckets.set(key, { count: 1, resetAt: now + this.windowMs });
      return { allowed: true, retryAfterSec: 0 };
    }
    if (cur.count >= this.maxRequests) {
      const retryAfterSec = Math.max(1, Math.ceil((cur.resetAt - now) / 1000));
      return { allowed: false, retryAfterSec };
    }
    cur.count += 1;
    return { allowed: true, retryAfterSec: 0 };
  }

  middleware(keyExtractor: (req: Request) => string) {
    return (req: Request, res: Response, next: NextFunction): void => {
      const key = keyExtractor(req);
      const resLimit = this.allow(key);
      if (!resLimit.allowed) {
        res.setHeader('Retry-After', String(resLimit.retryAfterSec));
        res.status(429).json({
          error: 'Too many requests. Please slow down and retry shortly.',
          retryAfterSec: resLimit.retryAfterSec,
        });
        return;
      }
      next();
    };
  }
}
