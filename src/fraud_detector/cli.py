"""Command line entry point: `fraud <command>`."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(prog="fraud", description="Real-time transaction monitoring on Kafka")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("topics", help="create the topics")

    p = commands.add_parser("generate", help="send fake transactions")
    p.add_argument("--count", type=int, default=10_000)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--start-ms", type=int, help="event time of the first transaction (default: now)")
    p.add_argument("--bad-rate", type=float, default=0.001, help="share of broken records to mix in")
    p.add_argument("--rate", type=float, default=0, help="messages per second, 0 = as fast as possible")

    p = commands.add_parser("detect", help="apply the fraud rules")
    p.add_argument("--instance", default="1", help="unique name for each detector running at the same time")
    p.add_argument("--idle-exit", type=float, default=0, help="stop after this many quiet seconds")

    p = commands.add_parser("sink", help="copy alerts into Postgres")
    p.add_argument("--idle-exit", type=float, default=0, help="stop after this many quiet seconds")

    commands.add_parser("replay", help="send dead letters back to the transactions topic")

    p = commands.add_parser("lag", help="show consumer lag and replica health")
    p.add_argument("--watch", type=float, default=0, metavar="SECONDS", help="refresh every N seconds")
    args = parser.parse_args()

    # Imported here so each command loads only what it needs.
    if args.command == "topics":
        from .topics import create_topics

        create_topics()
    elif args.command == "generate":
        from .generator import generate

        generate(args.count, args.seed, args.start_ms, args.bad_rate, args.rate)
    elif args.command == "detect":
        from .detector import Detector

        Detector(args.instance).run(args.idle_exit)
    elif args.command == "sink":
        from .sink import sink

        sink(args.idle_exit)
    elif args.command == "replay":
        from .replay import replay

        replay()
    elif args.command == "lag":
        from .lag import lag

        lag(args.watch)


if __name__ == "__main__":
    main()
