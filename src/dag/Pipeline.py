from collections.abc import Iterable

class Pipeline:

  # Constructor

  def __init__(self, jobs=None):
    self.pipeline = []
    if jobs:
      self.add_jobs(jobs)

  # Hidden methods

  def _add_job(self, job):
    if not callable(job):
      raise ValueError("Job must be a function.")
    self.pipeline.append(job)

  @staticmethod
  def _job_label(job):
    return (
        getattr(job, "__qualname__", None)
        or getattr(job, "__name__", None)
        or type(job).__name__
    )

  # Public methods

  def add_jobs(self, jobs):
    if isinstance(jobs, (str, bytes)) or not isinstance(jobs, Iterable):
        jobs = [jobs]
    for job in jobs:
      self._add_job(job)

  def __call__(self, *args, **kwargs):
    if not self.pipeline:
      return args[0] if len(args) == 1 else args

    output = self.pipeline[0](*args, **kwargs)
    for job in self.pipeline[1:]:
      output = job(output)
    return output

  def __repr__(self):
      labels = [self._job_label(j) for j in self.pipeline]
      return f"Pipeline([{', '.join(labels)}])"
  
  def __str__(self):
    if not self.pipeline:
      return "Pipeline(identity)"
    return " -> ".join(self._job_label(j) for j in self.pipeline)