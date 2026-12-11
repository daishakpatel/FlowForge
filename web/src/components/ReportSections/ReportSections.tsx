import { unsupportedRefs, type Report } from "../../lib/report";
import { EvidenceChip } from "../EvidenceChip/EvidenceChip";

const RISK_TONE: Record<string, string> = { low: "ok", medium: "warn", high: "bad" };

/**
 * ReportSections renders an AI report in a fixed order: summary, observed facts (each with its
 * evidence), the model's hypotheses, its recommendations, its limitations (and what evidence was
 * missing), then the knowledge-base citations. Facts and hypotheses look different on purpose: a
 * fact was read from FlowForge, a hypothesis is the model's. Every string is model output and is
 * rendered as text.
 */
export function ReportSections({ report: r }: { report: Report }) {
  const unsupported = unsupportedRefs(r);
  const facts = new Map(r.observed_facts.filter((f) => f.id).map((f) => [f.id, f.statement]));
  return (
    <div className="report">
      <p className="report-meta">
        <span className="badge badge-neutral" title="AI_MODE when the AI service wrote the report">
          {r.mode ?? "mode unknown"}
        </span>{" "}
        Prompt <code>{r.prompt_version ?? "unknown"}</code>
      </p>

      <h2>Summary</h2>
      <p>{r.summary || <span className="muted">No summary.</span>}</p>

      <h2>Observed facts</h2>
      {r.observed_facts.length === 0 ? (
        <p className="muted">None.</p>
      ) : (
        <ul className="findings">
          {r.observed_facts.map((f, i) => (
            <li key={i} className="finding fact">
              <span className="badge badge-ok">Observed</span> {f.id && <code>{f.id}</code>} {f.statement}
              <div className="finding-meta">
                <EvidenceChip refId={f.evidence_ref} supported={!unsupported.has(f.evidence_ref)} />
                {f.source && <span className="muted"> via {f.source}</span>}
              </div>
            </li>
          ))}
        </ul>
      )}

      <h2>Hypotheses</h2>
      {r.hypotheses.length === 0 ? (
        <p className="muted">None.</p>
      ) : (
        <ul className="findings">
          {r.hypotheses.map((h, i) => (
            <li key={i} className="finding hypothesis">
              <span className="badge badge-info">Model hypothesis</span> {h.statement}
              <div className="finding-meta">
                <meter min={0} max={1} value={h.confidence} aria-label="Model confidence" />{" "}
                {Math.round(h.confidence * 100)}% confidence
              </div>
              {h.supporting_fact_ids.length > 0 && (
                <p className="hint">
                  Supported by:{" "}
                  {h.supporting_fact_ids.map((id, j) => (
                    <span key={j}>
                      {j > 0 && "; "}
                      <code>{id}</code>{" "}
                      {facts.get(id) ?? <span className="badge badge-warn">no such fact</span>}
                    </span>
                  ))}
                </p>
              )}
              {h.contradicting.length > 0 && <p className="hint">Against it: {h.contradicting.join("; ")}</p>}
            </li>
          ))}
        </ul>
      )}

      <h2>Recommendations</h2>
      {r.proposals.length === 0 ? (
        <p className="muted">None.</p>
      ) : (
        <ul className="findings">
          {r.proposals.map((p, i) => (
            <li key={i} className="finding">
              <code>{p.action_type}</code>{" "}
              <span className={`badge badge-${RISK_TONE[p.risk] ?? "neutral"}`}>risk {p.risk}</span>{" "}
              {p.requires_approval && <span className="badge badge-neutral">requires approval</span>}
              <p>{p.rationale}</p>
              <pre className="params">{JSON.stringify(p.params, null, 2)}</pre>
              {p.evidence_refs.length > 0 && (
                <div className="finding-meta">
                  {p.evidence_refs.map((ref, j) => (
                    <EvidenceChip key={`${j}-${ref}`} refId={ref} />
                  ))}
                </div>
              )}
            </li>
          ))}
        </ul>
      )}

      <h2>Limitations</h2>
      {r.limitations.length === 0 ? (
        <p className="muted">None stated.</p>
      ) : (
        <ul>
          {r.limitations.map((l, i) => (
            <li key={i}>{l}</li>
          ))}
        </ul>
      )}
      {r.missing && (
        <>
          <h3>Insufficient evidence</h3>
          <ul>
            {r.missing.map((m, i) => (
              <li key={i}>{m}</li>
            ))}
          </ul>
        </>
      )}

      <h2>Knowledge-base citations</h2>
      {r.citations.length === 0 ? (
        <p className="muted">None.</p>
      ) : (
        <ul>
          {r.citations.map((c, i) => (
            <li key={i}>
              <code>{c.doc_id}</code> {c.section && <>— {c.section}</>}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
