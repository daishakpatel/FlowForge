import type { ReactNode } from "react";

/*
 * Small SVG and HTML charts for the operational pages (07.02), no chart library. Colours come from
 * the --series-* tokens, the dataviz reference palette's slots 1 and 2, validated for CVD and
 * contrast in both themes; status uses --ok/--warn/--bad with an icon and a word.
 */

export type Status = "ok" | "warn" | "bad";
const STATUS_ICON: Record<Status, string> = { ok: "✓", warn: "!", bad: "✕" };
const STATUS_WORD: Record<Status, string> = { ok: "OK", warn: "Warning", bad: "Critical" };

/** Stat is a stat tile: one headline number, with its status as icon, word and colour when given. */
export function Stat({
  label,
  value,
  status,
  hint,
}: {
  label: string;
  value: ReactNode;
  status?: Status;
  hint?: string;
}) {
  return (
    <div className={`stat card${status ? ` stat-${status}` : ""}`}>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      {status && (
        <div className={`badge badge-${status}`}>
          <span aria-hidden="true">{STATUS_ICON[status]}</span> {STATUS_WORD[status]}
        </div>
      )}
      {hint && <div className="hint">{hint}</div>}
    </div>
  );
}

export interface Bar {
  key: string;
  label: ReactNode;
  value: number;
  text: string; // the value as shown, beside the bar
  status?: Status;
}

/**
 * Bars is a horizontal bar chart of one measure (magnitude: one hue), each bar labelled with its
 * name and value, so it needs no legend; hovering a bar shows its title.
 */
export function Bars({ bars, label, max }: { bars: Bar[]; label: string; max?: number }) {
  const top = Math.max(max ?? 0, ...bars.map((b) => b.value), 1);
  return (
    <ul className="bars" aria-label={label}>
      {bars.map((b) => (
        <li key={b.key} title={`${b.key}: ${b.text}`}>
          <span className="bar-label">{b.label}</span>
          <span className="bar-track">
            <span
              className={`bar-fill${b.status ? ` bar-${b.status}` : ""}`}
              style={{ width: `${Math.max(0.5, (b.value / top) * 100)}%` }}
            />
          </span>
          <span className="bar-value">
            {b.status && b.status !== "ok" && <span aria-hidden="true">{STATUS_ICON[b.status]} </span>}
            {b.text}
          </span>
        </li>
      ))}
    </ul>
  );
}

export interface Candle {
  at: string; // RFC 3339 window start
  open: number;
  high: number;
  low: number;
  close: number;
  volume: string;
}

const W = 640;
const H = 220;
const PAD = { top: 10, right: 56, bottom: 22, left: 8 };

/**
 * Candles is an OHLC chart: up windows are hollow (series 1), down windows filled (series 2), so
 * fill tells them apart without colour. Each candle's title gives its numbers; a table view follows.
 */
export function Candles({ candles, label }: { candles: Candle[]; label: string }) {
  const lo = Math.min(...candles.map((c) => c.low));
  const hi = Math.max(...candles.map((c) => c.high));
  const span = hi - lo || 1;
  const y = (v: number) => PAD.top + ((hi - v) / span) * (H - PAD.top - PAD.bottom);
  const step = (W - PAD.left - PAD.right) / Math.max(1, candles.length);
  const body = Math.max(1, Math.min(10, step - 2));
  const time = (s: string) => s.slice(11, 16);
  return (
    <figure className="candles">
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={label}>
        {[hi, (hi + lo) / 2, lo].map((v) => (
          <g key={v} className="axis">
            <line x1={PAD.left} x2={W - PAD.right} y1={y(v)} y2={y(v)} />
            <text x={W - PAD.right + 4} y={y(v) + 4}>
              {v.toFixed(2)}
            </text>
          </g>
        ))}
        {candles.map((c, i) => {
          const x = PAD.left + i * step + step / 2;
          const up = c.close >= c.open;
          const top = y(Math.max(c.open, c.close));
          return (
            <g key={c.at} className={up ? "candle up" : "candle down"}>
              <title>{`${c.at}  O ${c.open}  H ${c.high}  L ${c.low}  C ${c.close}  V ${c.volume}`}</title>
              <rect
                className="hit"
                x={x - step / 2}
                y={PAD.top}
                width={step}
                height={H - PAD.top - PAD.bottom}
              />
              <line x1={x} x2={x} y1={y(c.high)} y2={y(c.low)} />
              <rect
                x={x - body / 2}
                y={top}
                width={body}
                height={Math.max(1, y(Math.min(c.open, c.close)) - top)}
                rx={1}
              />
            </g>
          );
        })}
        {candles.length > 0 && (
          <g className="axis">
            <text x={PAD.left} y={H - 6}>
              {time(candles[0]?.at ?? "")}
            </text>
            <text x={W - PAD.right} y={H - 6} textAnchor="end">
              {time(candles[candles.length - 1]?.at ?? "")} UTC
            </text>
          </g>
        )}
      </svg>
      <figcaption className="hint">Hollow: closed up. Filled: closed down.</figcaption>
    </figure>
  );
}
