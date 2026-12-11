import { useEffect, useRef, useState, type ReactNode } from "react";

const OVERSCAN = 10;

/**
 * VirtualList renders only the rows in view (fixed row height), so a 50,000-line log stays
 * responsive. With follow, it keeps the newest row in view as rows arrive.
 */
export function VirtualList({
  count,
  rowHeight,
  height,
  label,
  follow = false,
  scrollTo,
  renderRow,
}: {
  count: number;
  rowHeight: number;
  height: number;
  label: string;
  follow?: boolean;
  scrollTo?: number; // a row to bring into view once (07.03: a log range an AI report cites)
  renderRow: (index: number) => ReactNode;
}) {
  const [top, setTop] = useState(0);
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (follow && box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [follow, count]);
  useEffect(() => {
    if (scrollTo !== undefined && box.current) box.current.scrollTop = Math.max(0, scrollTo - 2) * rowHeight;
  }, [scrollTo, rowHeight]);
  const first = Math.max(0, Math.floor(top / rowHeight) - OVERSCAN);
  const last = Math.min(count, Math.ceil((top + height) / rowHeight) + OVERSCAN);
  const rows: ReactNode[] = [];
  for (let i = first; i < last; i++) {
    rows.push(
      <div key={i} className="vrow" style={{ top: i * rowHeight, height: rowHeight }}>
        {renderRow(i)}
      </div>,
    );
  }
  return (
    <div
      ref={box}
      role="log"
      aria-label={label}
      tabIndex={0}
      className="vlist"
      style={{ height }}
      onScroll={(e) => setTop(e.currentTarget.scrollTop)}
    >
      <div style={{ height: count * rowHeight, position: "relative" }}>{rows}</div>
    </div>
  );
}
