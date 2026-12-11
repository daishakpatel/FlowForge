// toYAML renders a JSON value (a stored workflow definition) as block YAML for reading. Every
// string is written as a JSON string, which is a valid YAML double-quoted scalar, so no value can
// change type or meaning on the way (no "yes", "1e3" or ": " surprises) and no YAML library is needed.
const PLAIN_KEY = /^[A-Za-z_][A-Za-z0-9_.-]*$/;

type Obj = Record<string, unknown>;

const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const nested = (v: unknown) => (Array.isArray(v) && v.length > 0) || (isObj(v) && Object.keys(v).length > 0);

function inline(v: unknown): string {
  if (Array.isArray(v)) return "[]";
  if (isObj(v)) return "{}";
  return v === undefined ? "null" : JSON.stringify(v);
}

function block(v: unknown, depth: number): string[] {
  const pad = "  ".repeat(depth);
  if (Array.isArray(v)) {
    return v.flatMap((item) => {
      if (!nested(item)) return [`${pad}- ${inline(item)}`];
      const [first = "", ...rest] = block(item, depth + 1);
      return [`${pad}- ${first.trimStart()}`, ...rest];
    });
  }
  if (isObj(v)) {
    return Object.entries(v).flatMap(([k, val]) => {
      const key = PLAIN_KEY.test(k) ? k : JSON.stringify(k);
      return nested(val) ? [`${pad}${key}:`, ...block(val, depth + 1)] : [`${pad}${key}: ${inline(val)}`];
    });
  }
  return [`${pad}${inline(v)}`];
}

export function toYAML(v: unknown): string {
  return (nested(v) ? block(v, 0) : [inline(v)]).join("\n") + "\n";
}
