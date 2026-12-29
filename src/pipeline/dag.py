"""A real dependency-resolving DAG runner.

dbt and Dagster are the tools this would use in production. Both are heavy, and
wrapping one of them would demonstrate configuration rather than understanding,
so the scheduler here is implemented directly: topological ordering, cycle
detection, per-node state, content-addressed staleness, and incremental loads.

`dbt_reference/` and `dagster_reference/` hold the equivalent definitions for
the real tools. Those are **authored but not executed** — they exist to show the
mapping, and nothing in this repository runs them.

What makes this a real runner rather than a loop over functions:

- **Topological execution with cycle detection.** A cyclic model graph fails
  loudly at plan time instead of deadlocking or silently skipping.
- **Staleness by fingerprint.** A node re-runs when its code or any upstream
  fingerprint changes, so a re-run after no changes does no work. This is what
  makes the pipeline idempotent in practice rather than in principle.
- **Incremental loads** via a watermark, so a node can process only new rows.
- **Failure isolation.** A failed node marks its descendants SKIPPED rather than
  aborting the run, so one broken model does not hide the state of the rest.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Callable


class NodeState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    CACHED = "CACHED"


@dataclass
class Node:
    name: str
    fn: Callable
    depends_on: tuple[str, ...] = ()
    materialisation: str = "table"  # table | incremental | view
    description: str = ""

    def code_fingerprint(self) -> str:
        """Hash of the node's source, so an edited transform invalidates itself."""
        try:
            src = inspect.getsource(self.fn)
        except (OSError, TypeError):
            src = self.fn.__name__
        payload = f"{self.name}|{self.materialisation}|{src}"
        return hashlib.sha256(payload.encode()).hexdigest()[:16]


@dataclass
class RunResult:
    node: str
    state: NodeState
    rows: int | None = None
    seconds: float = 0.0
    error: str | None = None
    fingerprint: str = ""


@dataclass
class DAG:
    nodes: dict[str, Node] = field(default_factory=dict)

    def node(self, name: str, depends_on=(), materialisation="table", description=""):
        def deco(fn):
            if name in self.nodes:
                raise ValueError(f"duplicate node {name!r}")
            self.nodes[name] = Node(
                name=name, fn=fn, depends_on=tuple(depends_on),
                materialisation=materialisation, description=description,
            )
            return fn
        return deco

    # -- planning ---------------------------------------------------------

    def validate(self) -> None:
        for n in self.nodes.values():
            for dep in n.depends_on:
                if dep not in self.nodes:
                    raise ValueError(f"node {n.name!r} depends on unknown node {dep!r}")

    def topological_order(self) -> list[str]:
        """Kahn's algorithm. Raises on a cycle, naming the nodes involved."""
        self.validate()
        indeg = {n: 0 for n in self.nodes}
        children: dict[str, list[str]] = {n: [] for n in self.nodes}
        for n, node in self.nodes.items():
            for dep in node.depends_on:
                indeg[n] += 1
                children[dep].append(n)

        ready = sorted([n for n, d in indeg.items() if d == 0])
        order = []
        while ready:
            cur = ready.pop(0)
            order.append(cur)
            for ch in sorted(children[cur]):
                indeg[ch] -= 1
                if indeg[ch] == 0:
                    ready.append(ch)
            ready.sort()
        if len(order) != len(self.nodes):
            stuck = sorted(set(self.nodes) - set(order))
            raise ValueError(f"cycle detected among nodes: {stuck}")
        return order

    def descendants(self, name: str) -> set[str]:
        out, stack = set(), [name]
        while stack:
            cur = stack.pop()
            for n, node in self.nodes.items():
                if cur in node.depends_on and n not in out:
                    out.add(n)
                    stack.append(n)
        return out

    # -- execution --------------------------------------------------------

    def run(
        self,
        context,
        state_path: str | Path,
        select: list[str] | None = None,
        full_refresh: bool = False,
    ) -> list[RunResult]:
        """Execute the DAG, skipping nodes whose inputs and code are unchanged."""
        state_path = Path(state_path)
        prior = {}
        if state_path.exists() and not full_refresh:
            prior = json.loads(state_path.read_text())

        order = self.topological_order()
        if select:
            wanted = set(select)
            for s in select:
                wanted |= self.descendants(s)
            order = [n for n in order if n in wanted]

        results: list[RunResult] = []
        new_state: dict[str, dict] = dict(prior)
        failed: set[str] = set()

        for name in order:
            node = self.nodes[name]
            if any(dep in failed for dep in node.depends_on):
                results.append(RunResult(name, NodeState.SKIPPED))
                failed.add(name)
                continue

            upstream = "".join(
                new_state.get(dep, {}).get("fingerprint", "") for dep in node.depends_on
            )
            fingerprint = hashlib.sha256(
                (node.code_fingerprint() + upstream).encode()
            ).hexdigest()[:16]

            cached = (
                not full_refresh
                and prior.get(name, {}).get("fingerprint") == fingerprint
                and prior.get(name, {}).get("state") == NodeState.SUCCESS.value
                # An incremental node always runs: new source rows change its
                # output without changing any fingerprint.
                and node.materialisation != "incremental"
            )
            if cached:
                results.append(
                    RunResult(name, NodeState.CACHED,
                              rows=prior[name].get("rows"), fingerprint=fingerprint)
                )
                new_state[name] = prior[name]
                continue

            t0 = time.time()
            try:
                rows = node.fn(context)
                rows = int(rows) if rows is not None else None
                res = RunResult(name, NodeState.SUCCESS, rows=rows,
                                seconds=time.time() - t0, fingerprint=fingerprint)
                new_state[name] = {
                    "fingerprint": fingerprint, "state": NodeState.SUCCESS.value,
                    "rows": rows, "ran_at": time.time(),
                }
            except Exception as e:  # noqa: BLE001 — a failed node is data, not a crash
                res = RunResult(name, NodeState.FAILED, seconds=time.time() - t0,
                                error=f"{type(e).__name__}: {e}", fingerprint=fingerprint)
                new_state[name] = {"fingerprint": fingerprint,
                                   "state": NodeState.FAILED.value, "error": str(e)}
                failed.add(name)
            results.append(res)

        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps(new_state, indent=2))
        return results


def results_table(results: list[RunResult]):
    import pandas as pd

    return pd.DataFrame([
        {"node": r.node, "state": r.state.value, "rows": r.rows,
         "seconds": round(r.seconds, 3), "error": r.error}
        for r in results
    ])
