# DRIP-004 — DriplyQL language

Status: implemented in `driply-ql` (ADR 0006 single-field indexes; ADR 0015 compound indexes, statistics, cost-based plans, plan cache and an exact-only `as_of`). SQL adapter not started.

MVP: typed, deterministic pipeline queries. Proposed grammar (EBNF):
```ebnf
query = "from" ident { "|" stage } ;
stage = "filter" expr | "select" ident { "," ident }
      | "sort" ident [ "asc" | "desc" ] | "limit" integer
      | "count" | "search" parameter | "as_of" parameter ;
expr = ident comparator parameter ;
comparator = "==" | "!=" | ">" | ">=" | "<" | "<=" ;
parameter = literal | "$" ident ;
```
`search` and `as_of` are gated extensions. MVP literals: strings, integers, booleans, null. Define missing versus null explicitly; filter accepts true only; reject incompatible comparisons; no implicit lossy numeric casts. Stable ordering requires explicit sort and tie-break ID. Parameter binding never concatenates user input into query text.

Compiler: tokenize → parse → resolve catalog and permissions → type check → logical plan → index selection → bounded physical operators. Push authorized predicates before retrieval; native point lookup bypasses planner. Prepared plans invalidated by schema/policy version. Explain returns plan and estimated cost, not hidden model reasoning.

SQL adapter later: SELECT, WHERE, ORDER BY, LIMIT and simple aggregates first; publish dialect matrix. Writes via typed SDK initially. No claim of full SQL compliance.

Acceptance: parser fuzzing; golden AST/plan tests; deterministic results; bounded scans; permission tests; differential tests against SQLite for supported equivalent expressions.
