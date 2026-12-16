"""Apply repository code formatting and safe lint fixes."""

from scripts import CommandProcessor


def main() -> None:
    commands = {
        "black": "black .",
        "ruff": "ruff check . --fix",
    }
    CommandProcessor(commands).run()


if __name__ == "__main__":
    main()
