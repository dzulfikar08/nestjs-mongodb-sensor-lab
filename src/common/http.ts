import { Logger } from '@nestjs/common';
import type { NestExpressApplication } from '@nestjs/platform-express';
import type { NextFunction, Request, Response } from 'express';
import helmet from 'helmet';
import { randomUUID } from 'node:crypto';
import { STATUS_CODES } from 'node:http';
import type { AppConfig } from '@/config/app.config.js';

// HTTP hardening shared by main.ts and the e2e test, so the test runs the same stack.
export function configureHttp(app: NestExpressApplication, config: AppConfig) {
  app.disable('x-powered-by');
  if (config.trustProxyHops > 0) app.set('trust proxy', config.trustProxyHops);
  // Needs NestFactory.create(..., { bodyParser: false }), or Nest's own parser (100kb) runs first.
  app.useBodyParser('json', { limit: config.bodyLimit });
  // The body parser's own errors (413 too large, 400 malformed JSON, 415 charset) never
  // reach Nest's exception filter and came out without `error`. Send the documented shape.
  app.use(
    (
      err: { status?: number; type?: string; message: string },
      _req: Request,
      res: Response,
      next: NextFunction,
    ) => {
      const status = err.status;
      if (!err.type || !status || status < 400 || status >= 500)
        return next(err);
      res.status(status).json({
        statusCode: status,
        message: err.message,
        error: STATUS_CODES[status],
      });
    },
  );

  // A JSON API: no content may load, no page may frame it, nothing is cached.
  const api = helmet({
    contentSecurityPolicy: {
      useDefaults: false,
      directives: { defaultSrc: ["'none'"], frameAncestors: ["'none'"] },
    },
  });
  // Swagger UI is a page: its own scripts and styles (some inline), nothing else.
  const docs = helmet({
    contentSecurityPolicy: {
      directives: {
        defaultSrc: ["'self'"],
        styleSrc: ["'self'", "'unsafe-inline'"],
        imgSrc: ["'self'", 'data:'],
        // Off: without TLS in front (a port-forward) it would break every script load.
        upgradeInsecureRequests: null,
      },
    },
  });
  app.use((req: Request, res: Response, next: NextFunction) => {
    if (req.path === '/docs' || req.path.startsWith('/docs/'))
      return docs(req, res, next);
    res.setHeader('Cache-Control', 'no-store');
    return api(req, res, next);
  });

  app.use(requestId(config.accessLog));
}

// Every response carries x-request-id: the caller's, if it sent a sane one, else a new
// UUID. With ACCESS_LOG=1 each request is logged with it, so a client's report can be
// matched to a log line.
const SAFE_ID = /^[\w.-]{1,64}$/;

function requestId(accessLog: boolean) {
  const log = new Logger('HTTP');
  return (req: Request, res: Response, next: NextFunction) => {
    const given = req.headers['x-request-id'];
    const id =
      typeof given === 'string' && SAFE_ID.test(given) ? given : randomUUID();
    res.setHeader('x-request-id', id);
    if (accessLog) {
      const t0 = performance.now();
      res.on('finish', () =>
        log.log({
          requestId: id,
          method: req.method,
          // The path only: query strings stay out of the logs.
          path: req.originalUrl.split('?')[0],
          status: res.statusCode,
          ms: Number((performance.now() - t0).toFixed(1)),
          ip: req.ip,
        }),
      );
    }
    next();
  };
}
