# Your task

You write the final review of this Apache Flink commit. Each case below was settled by an
agent that read the code. Its verdict stands: do not reopen the question of whether a
defect is real unless two cases contradict each other, in which case read the code and
decide.

- Include every case that is confirmed and worth reporting, and every additional defect the
  agents proved, if it meets the same bar.
- Merge cases with the same root cause into one finding. Keep different root causes apart,
  even in the same method.
- Drop a case only if it is a duplicate, contradicted by another case's proof, or clearly
  not something a committer would act on. A review does not get better by being shorter:
  never drop a defect because there is a bigger one.
- Give comparable cases comparable severities.

Keep trigger, faulty code, wrong behavior and fix as precise as the agents wrote them.
