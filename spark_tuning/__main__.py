import argparse
import json
from pathlib import Path
from .data import generate
from .local import benchmark


def main():
    parser = argparse.ArgumentParser(description='Query tuning experiments')
    parser.add_argument('--root', type=Path, default=Path('work'))
    sub = parser.add_subparsers(dest='command', required=True)
    g = sub.add_parser('generate')
    g.add_argument('--rows', type=int, default=100_000)
    g.add_argument('--merchants', type=int, default=1000)
    g.add_argument('--seed', type=int, default=42)
    for command in ('local', 'spark'):
        b = sub.add_parser(command)
        b.add_argument('--repeats', type=int, default=5 if command == 'local' else 3)
        if command == 'spark':
            b.add_argument('--partitions', type=int, default=8)
    args = parser.parse_args()
    if args.command == 'generate':
        result = generate(args.root, args.rows, args.merchants, args.seed)
    elif args.command == 'local':
        result = benchmark(args.root, args.repeats)
    else:
        from .spark_lab import compare
        result = compare(args.root, args.repeats, args.partitions)
    if args.command != 'generate':
        (args.root / f'{args.command}-report.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
