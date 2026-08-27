const LEVELS: Record<string, number> = { trace: 10, debug: 20, info: 30, warn: 40, error: 50, silent: 100 };

let threshold = LEVELS.info!;

export function setLogLevel(level: string): void {
  threshold = LEVELS[level] ?? LEVELS.info!;
}

function ts(): string {
  return new Date().toISOString().slice(11, 23);
}

function fmt(extra: unknown[]): string {
  return extra
    .map((e) => {
      if (e instanceof Error) return e.stack ?? e.message;
      if (typeof e === 'string') return e;
      try {
        return JSON.stringify(e);
      } catch {
        return String(e);
      }
    })
    .join(' ');
}

function emit(level: string, tag: string, args: unknown[]): void {
  if ((LEVELS[level] ?? 30) < threshold) return;
  const line = `${ts()} ${level.toUpperCase().padEnd(5)} ${tag ? `[${tag}] ` : ''}${fmt(args)}`;
  if (level === 'error' || level === 'warn') process.stderr.write(line + '\n');
  else process.stdout.write(line + '\n');
}

export interface Logger {
  trace(...args: unknown[]): void;
  debug(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}

export function logger(tag: string): Logger {
  return {
    trace: (...a) => emit('trace', tag, a),
    debug: (...a) => emit('debug', tag, a),
    info: (...a) => emit('info', tag, a),
    warn: (...a) => emit('warn', tag, a),
    error: (...a) => emit('error', tag, a),
  };
}

export function humanBytes(n: number): string {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${i === 0 ? v : v.toFixed(2)} ${units[i]}`;
}
