# DAG Pipeline

A lightweight, modular DAG (Directed Acyclic Graph) execution framework in Python, designed to run cleanly both locally and in Google Colab.

## Features

- **`Pipeline`**: Chains callable jobs sequentially, forwarding positional and keyword arguments to the first job, supporting single-callable normalization, and providing readable/diagnostic string representations (`__str__` and `__repr__`).
- **`Node`**: Wraps a `Pipeline` with validated `input` and `output` ports, single/multi-input handling, tuple/list output unpacking, context updates, and formatted `__str__` / `__repr__` output.
- **`GraphPipeline`**: Resolves dependencies from node ports, validates unique node names and output keys, detects cycles (including prefixed/suffixed cycles) via Kahn's algorithm, executes nodes in topological order, supports explicit `compile()`, and renders DAG/unordered structure with `__str__` and `__repr__`.
- **Context pruning & liveness analysis**: Computes key liveness backwards across the DAG so intermediate keys no longer needed downstream can be pruned during execution (`prune=True`, with optional `keep_initial=True`).
- **Portable packaging**: Uses `src/` layout with relative package imports (`dag.*`) and `pyproject.toml` for local editable installs and Colab installs.

## Project Structure

```text
DAG_pipeline/
├── pyproject.toml
├── README.md
├── src/
│   └── dag/
│       ├── __init__.py
│       ├── Pipeline.py
│       ├── Node.py
│       └── GraphPipeline.py
└── tests/
    ├── test_pipeline.py
    ├── test_node.py
    └── test_graphpipeline.py
```

## Installation

### Local (Editable Install)

```bash
git clone [https://github.com/Fra3421/DAG_pipeline.git](https://github.com/Fra3421/DAG_pipeline.git)
cd DAG_pipeline
python -m venv .venv
# Windows PowerShell
.\.venv\Scripts\Activate.ps1
# macOS / Linux
source .venv/bin/activate

pip install -e .
```

### Google Colab

From GitHub:

```python
!pip install -q "git+[https://github.com/Fra3421/DAG_pipeline.git](https://github.com/Fra3421/DAG_pipeline.git)"
```

Or from Google Drive during development:

```python
from google.colab import drive

drive.mount("/content/drive")
!pip install -q -e "/content/drive/MyDrive/DAG_pipeline"
```

## Quick Start

```python
from dag.GraphPipeline import GraphPipeline
from dag.Pipeline import Pipeline


def make_pipe(fn):
    pipe = Pipeline()
    pipe.add_jobs(fn)
    return pipe


gp = GraphPipeline()
gp.add_node(make_pipe(lambda x: x + 1), input="x", output="a", name="increment")
gp.add_node(make_pipe(lambda a: a * 2), input="a", output="b", name="double")
gp.add_node(
    make_pipe(lambda pair: pair[0] + pair[1]),
    input=["a", "b"],
    output="total",
    name="sum_branches",
)

gp.compile()
print(gp)

result = gp(x=3, prune=True, keep_initial=False)
print(result)
# {'total': 12}  (with keep_initial=True: {'x': 3, 'total': 12})
```

## Running Tests

Install `pytest` if not already present in your environment, then run:

```bash
pip install pytest
python -m pytest -v
```

## Design Notes

- Adding a node to `GraphPipeline` resets the compiled DAG (`self.dag = None`), liveness metadata, and final outputs, forcing recompilation on the next `compile()` or `__call__`.
- Self-dependencies (`input` and `output` sharing a key on the same node) are ignored when building inter-node edges so they do not trigger false cycle errors.
- Initial input dictionaries passed to `GraphPipeline.__call__` are shallow-copied into a working context and are not mutated.
- Keys produced by a node that are never consumed by any downstream node are treated as final outputs and are preserved during pruning.