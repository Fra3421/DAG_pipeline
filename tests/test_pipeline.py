from pathlib import Path
import sys
import pytest

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from dag.Pipeline import Pipeline


def test_pipeline_accepts_jobs_on_init():
    pipe = Pipeline([
        lambda x: x + 1,
        lambda x: x * 2,
        lambda x: f"val={x}",
    ])

    assert pipe(3) == "val=8"


def test_pipeline_accepts_single_job_on_init():
    pipe = Pipeline(lambda x: x + 1)

    assert pipe(1) == 2


def test_pipeline_init_rejects_non_callable():
    with pytest.raises(ValueError, match="Job must be a function."):
        Pipeline([lambda x: x, "not_callable"])


def test_pipeline_runs_jobs_in_order():
    pipe = Pipeline()
    pipe.add_jobs([
        lambda x: x + 1,
        lambda x: x * 2,
        lambda x: f"val={x}",
    ])

    assert pipe(3) == "val=8"


def test_pipeline_forwards_args_and_kwargs_to_first_job():
    def combine(base, offset=0, *, scale=1):
        return (base + offset) * scale

    pipe = Pipeline()
    pipe.add_jobs([combine, lambda x: x - 5])

    assert pipe(10, offset=5, scale=2) == 25


def test_empty_pipeline_returns_input():
    pipe = Pipeline()

    assert pipe(42) == 42
    assert pipe(1, 2) == (1, 2)
    assert not pipe()


def test_add_jobs_rejects_non_callable():
    pipe = Pipeline()

    with pytest.raises(ValueError, match="Job must be a function."):
        pipe.add_jobs([lambda x: x, "not_callable"])

    assert len(pipe.pipeline) == 1


def test_add_jobs_accept_non_iterables():
    pipe = Pipeline()
    pipe.add_jobs(lambda x: x + 1)

    assert pipe(1) == 2


def test_exception_in_job_propagates():
    def boom(_):
        raise RuntimeError("step failed")

    pipe = Pipeline()
    pipe.add_jobs([lambda x: x, boom, lambda x: x + 1])

    with pytest.raises(RuntimeError, match="step failed"):
        pipe(10)