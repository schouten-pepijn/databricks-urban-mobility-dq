"""Urban mobility data-quality package.

Databricks python_wheel_task resolves its entry point as an attribute of this
package, so `run` is defined here. The CLI module is imported only when `run`
is called, so running `python -m urban_mobility_dq.cli` does not import it twice.
"""


def run(argv: list[str] | None = None) -> None:
    from urban_mobility_dq.cli import run as run_cli

    run_cli(argv)


__all__ = ["run"]
