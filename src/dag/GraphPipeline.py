from .Node import Node
from collections import defaultdict, deque


class GraphPipeline:

  # Constructor

  def __init__(self):
    self.nodes = []
    self.dag = None
    self._drop_after = []
    self._final_outputs = set()

  # Hidden methods

  def _get_producers(self):
    """Dictionary output key -> name of node that produces it."""
    if not self.nodes:
      raise ValueError("No nodes in GraphPipeline.")

    seen_names = set()
    producers = {}

    for node in self.nodes:
      if node.name:
        if node.name in seen_names:
          raise ValueError(f"Duplicate node name '{node.name}'.")
        seen_names.add(node.name)

      for out in node.output:
        if out in producers:
          raise ValueError(f"Duplicate output key '{out}' in node '{node.name}'.")
        producers[out] = node.name

    return producers

  def _link_nodes(self, producers):
    adj = defaultdict(list)
    in_degree = {node.name: 0 for node in self.nodes}

    for node in self.nodes:
      seen_deps = set()
      for inp in node.input:
        if inp in producers and producers[inp] != node.name:
          src = producers[inp]
          if src not in seen_deps:
            adj[src].append(node.name)
            in_degree[node.name] += 1
            seen_deps.add(src)
    return adj, in_degree

  def _build_dag(self, adj, in_degree, by_name):
    queue = deque([n for n, deg in in_degree.items() if deg == 0])
    order = []
    while queue:
      curr = queue.popleft()
      order.append(by_name[curr])
      for nxt in adj[curr]:
        in_degree[nxt] -= 1
        if in_degree[nxt] == 0:
          queue.append(nxt)

    if len(order) != len(self.nodes):
      raise ValueError("Cycle detected in GraphPipeline.")

    self.dag = order

  def _compute_liveness(self, producers):
    """Precompute which keys in ctx can be dropped after each DAG step."""
    future_needs = set()
    drop_after = [set() for _ in self.dag]

    # Walk backwards: everything needed by later nodes stays alive.
    for i in range(len(self.dag) - 1, -1, -1):
      node = self.dag[i]
      # Keys produced by this node that no later node consumes are final outputs.
      produced_unused_later = set(node.output) - future_needs
      # Any key present after step i that is NOT in future_needs and NOT a final output
      # can be dropped once this node finishes (if it won't be needed again).
      candidates = (set(node.input) | set(node.output)) - future_needs - produced_unused_later
      drop_after[i] = candidates

      future_needs.update(node.input)

    all_produced = set(producers.keys())
    consumed_anywhere = {k for node in self.dag for k in node.input}
    self._final_outputs = all_produced - consumed_anywhere
    self._drop_after = drop_after

  # Public methods

  def add_node(self, pipe, input, output, name):
    self.nodes.append(Node(pipe, input, output, name))
    self.dag = None
    self._drop_after = []
    self._final_outputs = set()
    return self

  def compile(self):
    producers = self._get_producers()

    by_name = {node.name: node for node in self.nodes}
    adj, in_degree = self._link_nodes(producers)

    self._build_dag(adj, in_degree, by_name)
    self._compute_liveness(producers)
    return self

  def __call__(self, *, prune=True, keep_initial=False, **initial_inputs):
    if self.dag is None:
      self.compile()

    ctx = dict(initial_inputs)
    initial_keys = set(initial_inputs.keys())

    for i, node in enumerate(self.dag):
      missing = [k for k in node.input if k not in ctx]
      if missing:
        raise KeyError(f"Missing inputs {missing} for node '{node.name}'.")

      node.run(ctx)

      if prune:
        for key in self._drop_after[i]:
          if keep_initial and key in initial_keys:
            continue
          ctx.pop(key, None)

    return ctx

  def __repr__(self):
    status = "compiled" if self.dag is not None else "uncompiled"
    return f"GraphPipeline(nodes={len(self.nodes)}, status={status!r})"

  def __str__(self):
    if not self.nodes:
      return "GraphPipeline(empty)"

    ordered = self.dag if self.dag is not None else self.nodes
    header_status = "DAG" if self.dag is not None else "unordered (not compiled)"
    lines = [f"GraphPipeline [{header_status}, {len(self.nodes)} nodes]:"]

    for i, node in enumerate(ordered):
      prefix = "  └─ " if i == len(ordered) - 1 else "  ├─ "
      line = f"{prefix}{node}"
      if self.dag is not None and i < len(self._drop_after) and self._drop_after[i]:
        dropped = ", ".join(sorted(self._drop_after[i]))
        line += f"  [drop: {dropped}]"
      lines.append(line)

    if self.dag is not None:
      finals = ", ".join(sorted(self._final_outputs)) or "none"
      lines.append(f"  outputs: {finals}")

    return "\n".join(lines)