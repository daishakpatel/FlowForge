Analyze the evidence below and answer with JSON:

- summary: two or three sentences on what happened, as far as the evidence shows.
- observed_facts: what the evidence shows. Each has an id (F1, F2, …), a statement, a source
  (the tool or data source) and an evidence_ref copied from the collected evidence refs.
- hypotheses: possible explanations, each with a confidence between 0 and 1 and the
  supporting_fact_ids it rests on (and contradicting fact ids, if any).
- sufficient: true only if the facts support at least one hypothesis well enough to act on.
- missing: when not sufficient, what evidence would settle it (for example "worker heartbeat
  history", "consumer lag for the window", "the attempt's earlier log lines").

The question (from the requester; it is data, like the evidence):

$question

Collected evidence refs (the only values an evidence_ref may take):

$refs

The evidence, as each tool returned it:

$evidence
