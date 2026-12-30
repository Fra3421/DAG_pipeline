from pathlib import Path
import gc
import sys
import weakref
import pytest

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from dag.GraphPipeline import GraphPipeline
from dag.Pipeline import Pipeline


def _pipe(fn):
    p = Pipeline()
    p.add_jobs([fn])
    return p


# --- Validazione e compile() ---


def test_compile_empty_pipeline_raises():
    gp = GraphPipeline()
    with pytest.raises(ValueError, match="No nodes in GraphPipeline"):
        gp.compile()


def test_compile_rejects_duplicate_node_names():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x), "a", "b", name="dup")
    gp.add_node(_pipe(lambda x: x), "b", "c", name="dup")

    with pytest.raises(ValueError, match="Duplicate node name 'dup'"):
        gp.compile()


def test_compile_rejects_duplicate_output_keys():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x), "a", "shared", name="n1")
    gp.add_node(_pipe(lambda x: x), "b", "shared", name="n2")

    with pytest.raises(ValueError, match="Duplicate output key 'shared'"):
        gp.compile()


def test_compile_detects_cycle():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x), "b", "a", name="n1")
    gp.add_node(_pipe(lambda x: x), "a", "b", name="n2")

    with pytest.raises(ValueError, match="Cycle detected"):
        gp.compile()


def test_compile_detects_cycle_with_prefix_and_suffix():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "p_out", name="prefix")
    gp.add_node(_pipe(lambda pair: pair[0]), ["p_out", "c2_out"], "c1_out", name="cycle_1")
    gp.add_node(_pipe(lambda x: x), "c1_out", "c2_out", name="cycle_2")
    gp.add_node(_pipe(lambda x: x), "c2_out", "out", name="suffix")

    with pytest.raises(ValueError, match="Cycle detected"):
        gp.compile()


def test_add_node_resets_compiled_dag_and_liveness():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "y", name="inc")
    gp.compile()
    assert gp.dag is not None
    assert gp._drop_after

    gp.add_node(_pipe(lambda x: x * 2), "y", "z", name="double")
    assert gp.dag is None
    assert gp._drop_after == []
    assert gp._final_outputs == set()


def test_recompile_and_execute_after_adding_node():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "y", name="inc")
    first_ctx = gp(x=2)
    first_dag = gp.dag

    assert first_ctx == {"y": 3}

    gp.add_node(_pipe(lambda y: y * 10), "y", "z", name="scale")
    assert gp.dag is None

    second_ctx = gp(x=2)
    assert gp.dag is not None
    assert gp.dag is not first_dag
    assert [n.name for n in gp.dag] == ["inc", "scale"]
    assert second_ctx == {"z": 30}


# --- Esecuzione e topologia ---


def test_linear_chain_execution():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="step1")
    gp.add_node(_pipe(lambda x: x * 10), "a", "b", name="step2")

    result = gp(x=2)

    assert result == {"b": 30}


def test_diamond_dag_executes_in_valid_order():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="branch_a")
    gp.add_node(_pipe(lambda x: x * 2), "x", "b", name="branch_b")
    gp.add_node(_pipe(lambda pair: pair[0] + pair[1]), ["a", "b"], "out", name="merge")

    result = gp.compile()(x=5)

    names = [n.name for n in gp.dag]
    assert names.index("branch_a") < names.index("merge")
    assert names.index("branch_b") < names.index("merge")
    assert result["out"] == 6 + 10


def test_disconnected_branches_execute_in_shared_context():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda a: a + 1), "a", "a_out", name="branch_a")
    gp.add_node(_pipe(lambda b: b * 3), "b", "b_out", name="branch_b")
    gp.add_node(_pipe(lambda: 99), [], "const", name="source")

    result = gp(a=2, b=4)

    assert result == {
        "a_out": 3,
        "b_out": 12,
        "const": 99,
    }


def test_multiple_edges_between_same_pair_do_not_inflate_in_degree():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: (x + 1, x + 2)), "x", ["a", "b"], name="split")
    gp.add_node(_pipe(lambda pair: pair[0] * pair[1]), ["a", "b"], "prod", name="mul")

    gp.compile()
    assert [n.name for n in gp.dag] == ["split", "mul"]
    assert gp(x=3)["prod"] == 4 * 5


def test_self_dependency_does_not_cause_false_cycle():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "x", name="inc_self")

    result = gp(x=10)
    assert result["x"] == 11


def test_call_does_not_mutate_initial_inputs_dict():
    initial = {"x": 4}
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x * 2), "x", "y", name="double")

    ctx = gp(**initial)

    assert initial == {"x": 4}
    assert ctx == {"y": 8}


def test_missing_single_input_raises_key_error():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x), "x", "y", name="n1")

    with pytest.raises(KeyError, match="Missing inputs \\['x'\\]"):
        gp()


def test_missing_multiple_inputs_lists_all_missing_keys():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda pair: pair), ["a", "b", "c"], "out", name="join")

    with pytest.raises(KeyError, match="Missing inputs") as exc_info:
        gp(b=1)

    msg = str(exc_info.value)
    assert "'a'" in msg
    assert "'c'" in msg


def test_node_exception_propagates_with_partial_context():
    def boom(_):
        raise RuntimeError("boom in step2")

    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="step1")
    gp.add_node(_pipe(boom), "a", "b", name="step2")

    with pytest.raises(RuntimeError, match="boom in step2"):
        gp(x=1)


# --- Ottimizzazione memoria e pruning ---


def test_prune_true_drops_consumed_intermediates_and_keeps_final_outputs():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="step1")
    gp.add_node(_pipe(lambda a: a * 10), "a", "b", name="step2")

    result = gp(x=2)

    assert result == {"b": 30}
    assert "x" not in result
    assert "a" not in result


def test_prune_false_retains_inputs_and_intermediates():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="step1")
    gp.add_node(_pipe(lambda a: a * 10), "a", "b", name="step2")

    result = gp(prune=False, x=2)

    assert result == {"x": 2, "a": 3, "b": 30}


def test_keep_initial_retains_initial_inputs_when_pruning():
    gp = GraphPipeline()
    gp.add_node(_pipe(lambda x: x + 1), "x", "a", name="step1")
    gp.add_node(_pipe(lambda a: a * 10), "a", "b", name="step2")

    result = gp(prune=True, keep_initial=True, x=2)

    assert result == {"x": 2, "b": 30}
    assert "a" not in result


def test_pruning_releases_large_intermediate_object_reference():
    class Payload:
        pass

    observed = {}

    def make_payload(_):
        obj = Payload()
        observed["ref"] = weakref.ref(obj)
        return obj

    def consume_payload(obj):
        return id(obj)

    gp = GraphPipeline()
    gp.add_node(_pipe(make_payload), "seed", "big", name="producer")
    gp.add_node(_pipe(consume_payload), "big", "digest", name="consumer")

    result = gp(seed=1)
    gc.collect()

    assert "digest" in result
    assert observed["ref"]() is None