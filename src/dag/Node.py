from .Pipeline import Pipeline

class Node:

  # Constructor

  def __init__(self, pipe, input, output, name):
    if not isinstance(name, str):
      raise TypeError(f"{name!r} is not a valid name for a Node. Must be a string.")

    name = name.strip()
    
    if not name:
      raise ValueError("Node name cannot be empty or whitespace.")

    if not isinstance(pipe, Pipeline):
      raise TypeError("pipe must be a Pipeline object.")

    input_keys = self._normalize_ports(input, "input", name)
    output_keys = self._normalize_ports(output, "output", name)

    self.name = name
    self.pipe = pipe
    self.input = input_keys
    self.output = output_keys

  # Hidden methods

  @staticmethod
  def _normalize_ports(ports, field_name, node_name):
    if isinstance(ports, str):
      items = [ports]
    elif isinstance(ports, (list, tuple)):
      items = list(ports)
    else:
      raise TypeError(
          f"'{field_name}' must be a str, list[str], or tuple[str] in node"
          f" '{node_name}', got {type(ports).__name__}."
      )

    if not all(isinstance(item, str) for item in items):
      raise TypeError(
          f"All elements of '{field_name}' must be str in node '{node_name}'."
      )
    return items

  # Public methods

  def run(self, ctx):
    # ctx is the context, containing the values of the input of the specific node
    args = [ctx[k] for k in self.input]

    # Apply the pipe to input
    if len(args) == 0:
      result = self.pipe()
    else:
      result = self.pipe(tuple(args) if len(args) > 1 else args[0])

    # Save the output in the context
    if len(self.output) == 1:
      ctx[self.output[0]] = result
    else:
      if not isinstance(result, (tuple, list)) or len(result) != len(self.output):
        raise ValueError(f"Node '{self.name}' expected {len(self.output)} outputs as tuple or list; returned {result}.")
      for key, val in zip(self.output, result):
        ctx[key] = val

    return ctx

  def __repr__(self):
    return (
        f"Node(name={self.name!r}, input={self.input!r}, "
        f"output={self.output!r}, pipe={self.pipe!r})"
    )

  def __str__(self):
    inp = ", ".join(self.input) if self.input else "∅"
    out = ", ".join(self.output) if self.output else "∅"
    return f"[{self.name}] ({inp}) -> ({out}) via {self.pipe}"