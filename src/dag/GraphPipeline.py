from .Node import Node
from collections import defaultdict, deque

class GraphPipeline:

  # Constructor

  def __init__(self):
    self.nodes = []
    self.dag = None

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
    adj = defaultdict(list)                               # for new keys, initialize to []
    in_degree = {node.name: 0 for node in self.nodes}     # input dependencies counter

    for node in self.nodes:
      seen_deps = set()
      for inp in node.input:
        if inp in producers and producers[inp] != node.name:   # if the input is the output of a node and that node is not the one currently examinated:
          src = producers[inp]                                 
          if src not in seen_deps:                             # if that node is not linked to the current one:
            adj[src].append(node.name)                         # link (from -> to)
            in_degree[node.name] += 1                          # increase the input dependency counter
            seen_deps.add(src)                                 # add the node to the set of seen nodes (to avoid double linking)
    return adj, in_degree

  def _build_dag(self, adj, in_degree, by_name):
    queue = deque([n for n, deg in in_degree.items() if deg == 0])     # initialize the queue with starting nodes names (nodes with no dependencies)
    order = []                                                         # initialize the nodes order list
    while queue:
      curr = queue.popleft()                                           # get the first element of the queue (FIFO)
      order.append(by_name[curr])                                      # add it to the dag (as a list of operations)
      for nxt in adj[curr]:
        in_degree[nxt] -= 1                                            # decrease the dependencies for the NEXT nodes in the dag
        if in_degree[nxt] == 0:                                        # if the NEXT node has no dependencies:
          queue.append(nxt)                                            # add it to the queue

    if len(order) != len(self.nodes):
      raise ValueError("Cycle detected in GraphPipeline.")

    self.dag = order

  # Public methods

  def add_node(self, pipe, input, output, name = ""):
    self.nodes.append(Node(pipe, input, output, name))
    self.dag = None
    return self

  def compile(self):
    producers = self._get_producers()

    by_name = {node.name: node for node in self.nodes}    # input dependencies names
    adj, in_degree = self._link_nodes(producers)
    
    self._build_dag(adj, in_degree, by_name)
    return self

  def __call__(self, **initial_inputs):
    if self.dag is None:
      self.compile()

    ctx = dict(initial_inputs)
    for node in self.dag:
      missing = [k for k in node.input if k not in ctx]
      if missing:
        raise KeyError(f"Missing inputs {missing} for node '{node.name}'.")
      node.run(ctx)
    return ctx