from pathlib import Path
import sys
import pytest

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from dag.Pipeline import Pipeline
from dag.Node import Node


def _make_pipe(fn=None):
    pipe = Pipeline()
    if fn is not None:
        pipe.add_jobs([fn])
    return pipe


def test_init_normalizes_name_and_ports():
    pipe = _make_pipe(lambda x: x + 1)
    node = Node(pipe=pipe, input="x", output=("y",), name="  step_1  ")

    assert node.name == "step_1"
    assert node.pipe is pipe
    assert node.input == ["x"]
    assert node.output == ["y"]


def test_init_converts_tuple_ports_to_list_copy():
    pipe = _make_pipe()
    src_inputs = ("a", "b")
    src_outputs = ("c",)
    node = Node(pipe, src_inputs, src_outputs, "multi")

    assert node.input == ["a", "b"]
    assert isinstance(node.input, list)
    assert node.output == ["c"]


@pytest.mark.parametrize("bad_name", [None, 123, ["a"], {}])
def test_init_rejects_non_string_name(bad_name):
    pipe = _make_pipe()
    with pytest.raises(TypeError, match="not a valid name"):
        Node(pipe, "x", "y", bad_name)


@pytest.mark.parametrize("bad_name", ["", "   ", "\t\n"])
def test_init_rejects_empty_or_whitespace_name(bad_name):
    pipe = _make_pipe()
    with pytest.raises(ValueError, match="cannot be empty"):
        Node(pipe, "x", "y", bad_name)


@pytest.mark.parametrize("bad_pipe", [lambda x: x, None, "pipe", {}])
def test_init_rejects_non_pipeline(bad_pipe):
    with pytest.raises(TypeError, match="Pipeline object"):
        Node(bad_pipe, "x", "y", "n1")


@pytest.mark.parametrize("bad_ports", [None, 123, {"a"}, ("a", 1), ["ok", None]])
def test_init_rejects_invalid_ports(bad_ports):
    pipe = _make_pipe()
    with pytest.raises(TypeError):
        Node(pipe, bad_ports, "y", "n1")
    with pytest.raises(TypeError):
        Node(pipe, "x", bad_ports, "n1")


def test_run_single_input_and_single_output():
    pipe = _make_pipe(lambda x: x * 10)
    node = Node(pipe, input="x", output="y", name="mul10")
    ctx = {"x": 3, "untouched": True}

    out = node.run(ctx)

    assert out is ctx
    assert ctx["y"] == 30
    assert ctx["untouched"] is True


def test_run_multiple_inputs_packed_as_tuple():
    pipe = _make_pipe(lambda pair: pair[0] + pair[1])
    node = Node(pipe, input=["a", "b"], output="total", name="sum_pair")
    ctx = {"a": 4, "b": 6}

    node.run(ctx)

    assert ctx["total"] == 10


def test_run_multiple_outputs_unpacks_into_context():
    pipe = _make_pipe(lambda x: (x // 2, x % 2))
    node = Node(pipe, input="n", output=["quot", "rem"], name="divmod")
    ctx = {"n": 7}

    node.run(ctx)

    assert ctx["quot"] == 3
    assert ctx["rem"] == 1


def test_run_zero_inputs_calls_empty_pipe():
    pipe = _make_pipe(lambda: "constant")
    node = Node(pipe, input=[], output="val", name="source")
    ctx = {}

    node.run(ctx)

    assert ctx["val"] == "constant"


def test_run_missing_input_key_raises_key_error():
    pipe = _make_pipe(lambda x: x)
    node = Node(pipe, input="missing", output="y", name="n1")

    with pytest.raises(KeyError):
        node.run({})


@pytest.mark.parametrize("bad_result", [42, ("only_one",), ("a", "b", "c"), None])
def test_run_mismatched_multiple_outputs_raises_value_error(bad_result):
    pipe = _make_pipe(lambda _: bad_result)
    node = Node(pipe, input="x", output=["o1", "o2"], name="split")

    with pytest.raises(ValueError, match="expected 2 outputs"):
        node.run({"x": 1})