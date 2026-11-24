import pytest

from flink_reviewer.prs import parse_pr_ref


@pytest.mark.parametrize(
    "value",
    [
        "30022",
        " #30022 ",
        "apache/flink#30022",
        "https://github.com/apache/flink/pull/30022",
        "https://github.com/apache/flink/pull/30022/files",
        "github.com/Apache/Flink/pull/30022#discussion_r1",
        "http://www.github.com/apache/flink/pull/30022?tab=commits",
    ],
)
def test_accepts_numbers_and_pr_urls(value: str) -> None:
    assert parse_pr_ref(value, "apache/flink") == 30022


@pytest.mark.parametrize(
    "value",
    [
        "",
        "abc",
        "0",
        "123456789",
        "30022; rm -rf /",
        "other/repo#1",
        "https://github.com/other/repo/pull/1",
        "https://github.com.evil.example/apache/flink/pull/1",
        "https://evil.example/apache/flink/pull/1",
        "https://github.com/apache/flink/issues/1",
    ],
)
def test_rejects_everything_else(value: str) -> None:
    with pytest.raises(ValueError):
        parse_pr_ref(value, "apache/flink")
